"""Reproduce schema drift between BigQuery binding and execution."""

import unittest

import grpc

from mock_bigquery import DATASET, LocalBigQuery, pa, types


def field(name, kind="INTEGER", **options):
    return {"name": name, "type": kind, **options}


def row(*values):
    return {"f": [{"v": value} for value in values]}


class LocalSchemaResults(LocalBigQuery):
    def __init__(self, batch=None, metadata=None, rest_response=None, *, session_schema=None):
        super().__init__()
        self.batches = [] if batch is None else [batch]
        self.session_schema = session_schema
        self.metadata = iter(metadata or ())
        self.rest_response = rest_response

    def http_handler(self):
        owner = self

        class Handler(super().http_handler()):
            def respond(self, payload, status=200):
                method, path, request = owner.requests[-1]
                if method == "GET" and path.endswith("/tables/target"):
                    schema = next(owner.metadata, None)
                    if schema is not None:
                        payload["schema"] = {"fields": schema}
                if owner.rest_response:
                    owner.rest_response(method, path, request, payload)
                super().respond(payload, status)

        return Handler

    def create_session(self, request, context):
        session = super().create_session(request, context)
        schema = self.session_schema if self.session_schema is not None else self.batches[0].schema
        for name in request.read_session.read_options.selected_fields:
            if name not in schema.names:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"Unknown selected field: {name}")
        session.arrow_schema.serialized_schema = schema.serialize().to_pybytes()
        return session

    def read_rows(self, request, context):
        self.grpc_requests.append(("ReadRows", request))
        for batch in self.batches:
            output = pa.BufferOutputStream()
            with pa.ipc.new_stream(output, batch.schema) as writer:
                writer.write_batch(batch)
            yield types.ReadRowsResponse(
                row_count=batch.num_rows,
                arrow_record_batch={
                    "serialized_record_batch": output.getvalue().to_pybytes(),
                    "row_count": batch.num_rows,
                },
            )


def nested_places(shape_type):
    shape = pa.field("shape", pa.string(), metadata={b"sqlType": b"GEOGRAPHY"})
    record = pa.struct([shape, pa.field("label", pa.string())])
    values = pa.array([[{"shape": "POINT (1 2)", "label": "test"}]], type=pa.list_(record))
    batch = pa.record_batch([values], names=["places"])
    children = [field("label", "STRING"), field("shape", shape_type)]
    metadata = [[field("places", "RECORD", mode="REPEATED", fields=children)]]
    return LocalSchemaResults(batch, metadata)


class ResultSchemaTests(unittest.TestCase):
    def test_cached_string_recovers_from_geography_change(self):
        geography = pa.field("shape", pa.string(), metadata={b"ARROW:extension:name": b"google:sqlType:geography"})
        batch = pa.record_batch([["POINT (1 2)"]], schema=pa.schema([geography]))
        metadata = [[field("shape", "STRING")], [field("shape", "GEOGRAPHY")]]
        with LocalSchemaResults(batch, metadata) as service:
            table = f"guarded.{DATASET}.target"
            result = service.run_sql(
                service.attach_sql()
                + f"\n.bail off\nSELECT shape FROM {table};\n"
                + f"SELECT typeof(shape) AS kind, CAST(shape AS VARCHAR) AS shape FROM {table};"
            )
        self.assertRegex(result.stderr, r"schema mismatch.*target\.shape.*expected VARCHAR.*got GEOGRAPHY")
        self.assertIn("GEOMETRY", result.stdout)
        self.assertRegex(result.stdout, r'"shape":"POINT\s*\(1 2\)"')
        self.assertEqual([method for method, _ in service.grpc_requests], ["CreateReadSession"] * 2 + ["ReadRows"])

    def test_nested_geography_change_follows_reordered_fields(self):
        with nested_places("STRING") as service:
            result = service.run_sql(
                service.attach_sql() + f"SELECT places FROM bigquery_scan('guarded', '{DATASET}.target');"
            )
        self.assertRegex(result.stderr, r"schema mismatch.*places\[\]\.shape.*expected VARCHAR.*got GEOGRAPHY")
        self.assertEqual([method for method, _ in service.grpc_requests], ["CreateReadSession"])

    def test_nested_geography_returns_geometry(self):
        with nested_places("GEOGRAPHY") as service:
            result = service.run_sql(
                service.attach_sql()
                + "SELECT typeof(places[1].shape) AS kind, CAST(places[1].shape AS VARCHAR) AS shape, "
                + f"places[1].label AS label FROM bigquery_scan('guarded', '{DATASET}.target');"
            )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("\"kind\":\"GEOMETRY('OGC:CRS84')\"", result.stdout)
        self.assertRegex(result.stdout, r'"shape":"POINT\s*\(1 2\)"')
        self.assertIn('"label":"test"', result.stdout)

    def test_first_arrow_batch_must_match_read_session(self):
        session_schema = pa.schema([("answer", pa.int64())])
        batch = pa.record_batch([pa.array([1.0], type=pa.float64())], names=["answer"])
        with LocalSchemaResults(batch, session_schema=session_schema) as service:
            result = service.run_sql(service.attach_sql() + f"SELECT answer FROM guarded.{DATASET}.target;")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertRegex(result.stderr, r"schema mismatch.*target.*expected answer: int64.*got answer: double")
        self.assertNotIn("4607182418800017408", result.stdout)
        self.assertEqual([method for method, _ in service.grpc_requests], ["CreateReadSession", "ReadRows"])

    def test_first_arrow_batch_rejects_reordered_session_fields(self):
        session_schema = pa.schema([("cost", pa.int64()), ("units", pa.int64())])
        batch = pa.record_batch([[3], [99]], names=["units", "cost"])
        metadata = [[field("cost"), field("units")]]
        with LocalSchemaResults(batch, metadata, session_schema=session_schema) as service:
            result = service.run_sql(service.attach_sql() + f"SELECT cost, units FROM guarded.{DATASET}.target;")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertRegex(result.stderr, r"schema mismatch.*target.*expected cost: int64")
        self.assertNotIn('"cost":3', result.stdout)

    def test_only_first_arrow_batch_schema_is_checked(self):
        first = pa.record_batch([[1]], names=["answer"])
        with LocalSchemaResults(first) as service:
            # Change only the name so the second batch still has the same physical layout.
            service.batches.append(pa.record_batch([[2]], names=["renamed"]))
            result = service.run_sql(service.attach_sql() + f"SELECT answer FROM guarded.{DATASET}.target;")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('"answer":1', result.stdout)
        self.assertIn('"answer":2', result.stdout)
        self.assertEqual([method for method, _ in service.grpc_requests], ["CreateReadSession", "ReadRows"])

    def test_cached_schema_recovers_from_type_change_and_removed_column(self):
        batch = pa.record_batch([pa.array([1.0], type=pa.float64())], names=["answer"])
        current_schema = [field("answer", "FLOAT")]
        metadata = [
            [field("answer"), field("removed")],
            [*current_schema, field("removed")],
            current_schema,
            current_schema,
        ]
        with LocalSchemaResults(batch, metadata) as service:
            table = f"guarded.{DATASET}.target"
            result = service.run_sql(
                service.attach_sql()
                + f"PREPARE stale AS SELECT answer FROM {table};\n"
                + ".bail off\nEXECUTE stale;\n"
                + f"SELECT * FROM {table};\nSELECT * FROM {table};"
            )
        self.assertRegex(result.stderr, r"schema mismatch.*target\.answer.*expected BIGINT.*got DOUBLE")
        self.assertEqual(result.stderr.count("Unknown selected field: removed"), 1, result.stderr)
        self.assertIn('"answer":1.0', result.stdout)
        reads = [method for method, _ in service.grpc_requests]
        self.assertEqual(reads, ["CreateReadSession"] * 3 + ["ReadRows"])
        paths = [path for method, path, _ in service.requests if method == "GET" and "/tables" in path]
        self.assertEqual([path.rsplit("/", 1)[-1] for path in paths], ["tables"] + ["target"] * 4)

    def test_arrow_projection_uses_runtime_order_and_types(self):
        batch = pa.record_batch(
            [pa.array([1234567], type=pa.timestamp("us", tz="UTC")), pa.array(["POINT (1 2)"])],
            names=["instant", "shape"],
        )
        metadata = [[field("shape", "GEOGRAPHY"), field("unused"), field("instant", "TIMESTAMP")]]
        with LocalSchemaResults(batch, metadata) as service:
            result = service.run_sql(
                service.attach_sql()
                + "SELECT CAST(shape AS VARCHAR) AS shape, CAST(instant AS VARCHAR) AS instant "
                + f"FROM bigquery_scan('guarded', '{DATASET}.target');"
            )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertRegex(result.stdout, r'"shape":"POINT\s*\(1 2\)"')
        self.assertIn('"instant":"1970-01-01 00:00:01.234567"', result.stdout)

    def test_rest_validates_pages_and_uses_remote_names(self):
        def rest_response(method, path, request, payload):
            if method == "GET" and "/queries/" in path:
                del payload["schema"]
                payload["rows"] = [row("4", "98", row("6", "12"))]
            if method != "POST" or not path.endswith("/queries"):
                return
            query = request["query"]
            dry_run = request.get("dryRun", False)
            if "reorder" in query:
                columns = ["cost", "units"] if dry_run else ["units", "cost"]
                children = ["price", "pieces"] if dry_run else ["pieces", "price"]
                payload["schema"] = {
                    "fields": [field(name) for name in columns]
                    + [field("details", "RECORD", fields=[field(name) for name in children])]
                }
                if not dry_run:
                    payload.update(rows=[row("3", "99", row("5", "11"))], pageToken="next", totalRows="2")
            elif "decimal_change" in query:
                decimal = field("amount", "NUMERIC", precision="9", scale="2" if dry_run else "3")
                payload["schema"] = {"fields": [field("details", "RECORD", fields=[decimal])]}
                if not dry_run:
                    payload["rows"] = [row(row("1.234"))]
            elif "MIN(" in query:
                payload["schema"] = {"fields": [field("__duckdb_bq_aggr_0", "NUMERIC")]}
                payload["rows"] = [row("9007199254740993")]
            elif "__duckdb_bq_aggr_0" in query:
                avg_type = "FLOAT" if "CAST(AVG(" in query else "NUMERIC"
                payload["schema"] = {"fields": [field("__duckdb_bq_aggr_0"), field("__duckdb_bq_aggr_1", avg_type)]}
                payload["rows"] = [row("7", "8.5")]

        metadata = [[field("answer"), field("sample", "FLOAT"), field("amount", "NUMERIC")]]
        with LocalSchemaResults(metadata=metadata, rest_response=rest_response) as service:
            table = f"guarded.{DATASET}.target"
            result = service.run_sql(
                service.attach_sql()
                + "SELECT * FROM bigquery_query('guarded', 'SELECT 99 AS cost, 3 AS units, "
                + "STRUCT(11 AS price, 5 AS pieces) AS details -- reorder', "
                + "use_rest_api := true);\n"
                + ".bail off\n"
                + "SELECT * FROM bigquery_query('guarded', 'SELECT STRUCT(NUMERIC \'\'1.23\'\' AS amount) AS details "
                + "-- decimal_change', use_rest_api := true);\n"
                + "SET bq_enable_aggregate_pushdown = true;\n"
                + "SET disabled_optimizers = 'aggregate_function_rewriter';\n"
                + f"SELECT sum(answer) AS total, avg(amount) AS mean FROM {table};\n"
                + f"SELECT min(sample) FROM {table};"
            )
        self.assertRegex(result.stderr, r"schema mismatch.*details\.amount.*NUMERIC\(9, 2\).*NUMERIC\(9, 3\)")
        self.assertIn('"cost":99,"units":3,"details":{"price":11,"pieces":5}', result.stdout)
        self.assertIn('"cost":98,"units":4,"details":{"price":12,"pieces":6}', result.stdout)
        self.assertIn('"total":"7","mean":8.5', result.stdout)
        self.assertRegex(result.stderr, r"schema mismatch.*__duckdb_bq_aggr_0.*expected DOUBLE.*got DECIMAL")
        executions = service.execution_requests()
        self.assertEqual(len(executions), 4)
        self.assertIn("CAST(AVG(`amount`) AS FLOAT64)", executions[2][2]["query"])
