"""Verify that DuckDB applies outer SQL limits to BigQuery reads."""

import json
import unittest

from mock_bigquery import DATASET, STREAM, LocalBigQuery, pa, sql_string, types

ANSWERS = range(1, 129)
QUERY = sql_string("SELECT answer FROM UNNEST(GENERATE_ARRAY(1, 128)) AS answer")
STORAGE_SOURCES = (
    f"guarded.{DATASET}.target",
    f"bigquery_scan('guarded', '{DATASET}.target')",
    f"bigquery_query('guarded', {QUERY}, use_rest_api := false)",
)
REST_SOURCE = f"bigquery_query('guarded', {QUERY}, use_rest_api := true)"


class LocalLimitResults(LocalBigQuery):
    def __init__(self, *, parallel=False):
        super().__init__(query_answers=ANSWERS)
        if parallel:
            midpoint = len(ANSWERS) // 2
            self.stream_rows = {STREAM: ANSWERS[:midpoint], STREAM + "-second": ANSWERS[midpoint:]}
        else:
            self.stream_rows = {STREAM: ANSWERS}

    def create_session(self, request, context):
        session = super().create_session(request, context)
        session.streams = [types.ReadStream(name=name) for name in self.stream_rows]
        session.estimated_row_count = len(ANSWERS)
        return session

    def read_rows(self, request, context):
        self.grpc_requests.append(("ReadRows", request))
        answers = pa.array(self.stream_rows[request.read_stream], type=pa.int64())
        batch = pa.record_batch([answers], names=["answer"])
        output = pa.BufferOutputStream()
        with pa.ipc.new_stream(output, batch.schema) as writer:
            writer.write_batch(batch)
        yield types.ReadRowsResponse(
            row_count=batch.num_rows,
            arrow_record_batch={"serialized_record_batch": output.getvalue().to_pybytes(), "row_count": batch.num_rows},
        )


class LimitTests(unittest.TestCase):
    def assert_row_count(self, service, sql, expected):
        result = service.run_sql(service.attach_sql() + sql)
        self.assertEqual(result.returncode, 0, result.stderr)
        # The temporary secret produces a separate JSON result before the SELECT.
        _, setup_end = json.JSONDecoder().raw_decode(result.stdout)
        rows = json.loads(result.stdout[setup_end:])
        self.assertEqual(len(rows), expected)

    def test_limit_and_offset_on_all_read_paths(self):
        cases = (
            ("LIMIT 0", 0),
            ("LIMIT 1", 1),
            ("LIMIT 2", 2),
            ("LIMIT 100", 100),
            ("LIMIT 2 OFFSET 1", 2),
            ("LIMIT 2 OFFSET 127", 1),
        )
        with LocalLimitResults() as service:
            for source in (*STORAGE_SOURCES, REST_SOURCE):
                for clause, expected in cases:
                    with self.subTest(source=source, clause=clause):
                        self.assert_row_count(service, f"SELECT answer FROM {source} {clause};", expected)

    def test_limit_across_read_streams(self):
        settings = "SET preserve_insertion_order=false; SET threads=2; SET bq_max_read_streams=2; "
        with LocalLimitResults(parallel=True) as service:
            for source in STORAGE_SOURCES:
                with self.subTest(source=source):
                    service.grpc_requests.clear()
                    self.assert_row_count(service, f"{settings}SELECT answer FROM {source} LIMIT 100;", 100)
                    streams = {request.read_stream for method, request in service.grpc_requests if method == "ReadRows"}
                    self.assertEqual(streams, set(service.stream_rows))
