# /// script
# requires-python = ">=3.10"
# dependencies = ["google-cloud-bigquery-storage>=2,<3", "pyarrow>=20,<21"]
# ///

"""Verify cloud access guards through SQL and recorded loopback HTTP/gRPC requests.

Use run_mock_tests.py --suite access with an existing matching build. All credentials
are synthetic; metadata, OAuth and Storage Read endpoints run on loopback.
"""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mock_bigquery import DATASET, PROJECT, LocalBigQuery, sql_string


class SQLLogicTests(unittest.TestCase):
    def test_sqllogic_from_relocated_checkout(self):
        with (
            tempfile.TemporaryDirectory(prefix="bigquery relocated checkout ") as directory,
            LocalBigQuery() as service,
        ):
            root = Path(directory)
            test_file = root / "test/sql/misc/relocated.test"
            test_file.parent.mkdir(parents=True)
            test_file.write_text("query I\nSELECT 42\n----\n42\n", encoding="utf-8")
            with patch("mock_bigquery.ROOT", root):
                service.run_sqllogic("misc/relocated.test", {})

    def run_test_file(self, service, test_file):
        return service.run_sqllogic(
            test_file,
            {
                "BQ_TEST_PROJECT": PROJECT,
                "BQ_TEST_DATASET": DATASET,
                "BQ_GUARD_MOCK_API_ENDPOINT": service.endpoint,
                "BQ_GUARD_MOCK_GRPC_ENDPOINT": f"127.0.0.1:{service.grpc_port}",
            },
        )

    def test_external_access_sqllogic(self):
        with LocalBigQuery(reject_auth=True) as service:
            self.run_test_file(service, "misc/bigquery_external_access.test")
            warmup = [
                i
                for i, (_, path, payload) in enumerate(service.requests)
                if path.endswith("/queries")
                and payload.get("query") == "SELECT 42 AS answer -- external_access_setup"
                and not payload.get("dryRun")
            ]
            self.assertEqual(len(warmup), 1, service.requests)
            self.assertEqual(service.requests[warmup[0] + 1 :], [])
            self.assertEqual(service.grpc_requests, [])

    def test_read_only_sqllogic(self):
        def statement_type(query):
            query = query.strip().upper()
            if ";" in query:
                return "SCRIPT"
            if query.startswith("CREATE TABLE "):
                return "CREATE_TABLE_AS_SELECT"
            if query.startswith("DROP TABLE "):
                return "DROP_TABLE"
            return query.split()[0]

        with LocalBigQuery(statement_type=statement_type) as service:
            self.run_test_file(service, "storage/attach_read_only_query_mock.test")
            executions = service.execution_requests()
            self.assertEqual(len(executions), 6, executions)
            for _, _, payload in executions:
                query = payload["query"].strip()
                self.assertTrue(
                    query.startswith("SELECT ")
                    or query == f"DELETE FROM `{PROJECT}.{DATASET}.read_only_guard` WHERE false; SELECT 42 AS answer",
                    query,
                )
            validations = [payload for _, path, payload in service.requests if path.endswith("/jobs") and payload]
            self.assertEqual(len(validations), 18, validations)
            self.assertTrue(all(payload["configuration"].get("dryRun") for payload in validations))
            self.assertEqual([name for name, _ in service.grpc_requests].count("CreateReadSession"), 3)
            self.assertEqual([name for name, _ in service.grpc_requests].count("ReadRows"), 3)


class ExternalAccessTests(unittest.TestCase):
    def assert_denied(self, result, service):
        self.assertEqual(service.requests, [], result.stderr)
        self.assertEqual(service.grpc_requests, [], result.stderr)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("Permission Error", result.stderr)

    def test_direct_query_sends_no_requests(self):
        for rest in (True, False):
            with self.subTest(rest=rest), LocalBigQuery() as service:
                result = service.run_sql(
                    "SET enable_external_access=false;\n" + service.query_sql(rest=rest, attached=False)
                )
                self.assert_denied(result, service)

    def test_existing_attachment_sends_no_requests(self):
        operations = {
            "query_rest": lambda s: s.query_sql(),
            "query_storage": lambda s: s.query_sql(rest=False),
            "dry_run": lambda s: s.query_sql(extra=", dry_run := true"),
            "execute": lambda s: "SELECT * FROM bigquery_execute('guarded', 'SELECT 42 AS answer');",
            "execute_to_table": lambda s: (
                "SELECT * FROM bigquery_execute('guarded', 'SELECT 42 AS answer', "
                f"destination_table := '{DATASET}.target');"
            ),
            "jobs": lambda s: "SELECT * FROM bigquery_jobs('guarded');",
            "job_by_id": lambda s: "SELECT * FROM bigquery_jobs('guarded', jobId := 'mock_query');",
            "load": lambda s: (
                f"SELECT * FROM bigquery_load('guarded', '{DATASET}.target', "
                "source_uris := ['gs://synthetic-bucket/input.parquet']);"
            ),
            "extract": lambda s: (
                f"SELECT * FROM bigquery_extract('guarded', source_table := '{DATASET}.target', "
                "destination_uris := ['gs://synthetic-bucket/output.parquet'], format := 'PARQUET');"
            ),
            "catalog_scan": lambda s: f"SELECT * FROM guarded.{DATASET}.target;",
            "attach": lambda s: s.attach_sql().replace("AS guarded", "AS another"),
        }
        for name, operation in operations.items():
            with self.subTest(operation=name), LocalBigQuery() as service:
                result = service.run_sql(
                    service.attach_sql() + "SET enable_external_access=false;\n" + operation(service)
                )
                self.assert_denied(result, service)

    def test_direct_functions_send_no_requests(self):
        operations = {
            "scan": lambda s: (
                f"SELECT * FROM bigquery_scan('{PROJECT}.{DATASET}.target', "
                f"api_endpoint := '{s.endpoint}', grpc_endpoint := '127.0.0.1:{s.grpc_port}');"
            ),
            "execute": lambda s: (
                f"SELECT * FROM bigquery_execute('{PROJECT}', 'SELECT 42 AS answer', api_endpoint := '{s.endpoint}');"
            ),
            "jobs": lambda s: f"SELECT * FROM bigquery_jobs('{PROJECT}', api_endpoint := '{s.endpoint}');",
            "extract": lambda s: (
                f"SELECT * FROM bigquery_extract('{PROJECT}', source_table := '{DATASET}.target', "
                "destination_uris := ['gs://synthetic-bucket/output.parquet'], format := 'PARQUET', "
                f"api_endpoint := '{s.endpoint}');"
            ),
        }
        for name, operation in operations.items():
            with self.subTest(operation=name), LocalBigQuery() as service:
                result = service.run_sql("SET enable_external_access=false;\n" + operation(service))
                self.assert_denied(result, service)

    def test_functions_without_endpoint_options_do_not_authenticate(self):
        operations = (
            f"SELECT * FROM bigquery_attach('{PROJECT}.{DATASET}');",
            f"SELECT * FROM bigquery_load('{PROJECT}', '{DATASET}.target', "
            "source_uris := ['gs://synthetic-bucket/input.parquet']);",
        )
        for operation in operations:
            with self.subTest(operation=operation), LocalBigQuery(reject_auth=True) as service:
                result = service.run_sql("SET enable_external_access=false;\n" + operation, oauth=True)
                self.assert_denied(result, service)

    def test_no_oauth_request_when_disabled(self):
        with LocalBigQuery() as service:
            result = service.run_sql(
                "SET enable_external_access=false;\n" + service.query_sql(attached=False), oauth=True
            )
            self.assert_denied(result, service)

    def test_prepared_query_rechecks_external_access(self):
        for rest in (True, False):
            with self.subTest(rest=rest), LocalBigQuery() as service:
                result = service.run_sql(
                    service.attach_sql()
                    + "PREPARE guarded_query AS "
                    + service.query_sql(rest=rest)
                    + "SET enable_external_access=false;\nEXECUTE guarded_query;"
                )
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("Permission Error", result.stderr)
                self.assertEqual(len(service.requests), 1, service.requests)
                self.assertTrue(service.requests[0][2].get("dryRun"), service.requests)
                self.assertEqual(service.execution_requests(), [])
                self.assertEqual(service.grpc_requests, [])

    def test_cached_authentication_rechecks_external_access(self):
        with LocalBigQuery() as service:
            warmup = "SELECT 42 AS answer -- warmup"
            result = service.run_sql(
                service.attach_sql()
                + "BEGIN;\n"
                + service.query_sql(warmup)
                + "SET enable_external_access=false;\n"
                + service.query_sql()
            )
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn("Permission Error", result.stderr)
            self.assertEqual(len(service.requests), 2, service.requests)
            self.assertTrue(all(request[2].get("query") == warmup for request in service.requests))

    def test_prepared_scan_rechecks_external_access(self):
        with LocalBigQuery() as service:
            result = service.run_sql(
                f"PREPARE guarded_scan AS SELECT * FROM bigquery_scan('{PROJECT}.{DATASET}.target', "
                f"api_endpoint := '{service.endpoint}', grpc_endpoint := '127.0.0.1:{service.grpc_port}');\n"
                "SET enable_external_access=false;\nEXECUTE guarded_scan;"
            )
            self.assertEqual(len(service.requests), 1, service.requests)
            self.assertEqual(service.requests[0][0], "GET")
            self.assertEqual(service.grpc_requests, [])
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn("Permission Error", result.stderr)

    def test_enabled_access_still_authenticates_and_reads(self):
        with LocalBigQuery() as service:
            result = service.run_sql(service.query_sql(attached=False), oauth=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn('"answer":42', result.stdout)
            self.assertTrue(any(path == "/token" for _, path, _ in service.requests))
            self.assertEqual(len(service.execution_requests()), 1)

    def test_authorized_attachment_reads_under_lock_with_original_credentials(self):
        with LocalBigQuery(reject_auth=True) as service:
            replacement = service.secret_sql(oauth=True).replace("CREATE TEMPORARY", "CREATE OR REPLACE TEMPORARY")
            result = service.run_sql(
                service.attach_sql(read_only=True, allow_with_external_access_disabled=True)
                + "SET enable_external_access=false;\nSET lock_configuration=true;\n"
                + replacement
                + service.query_sql()
                + service.query_sql(rest=False)
                + f"SELECT answer FROM guarded.{DATASET}.target;"
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.count('"answer":42'), 3, result.stdout)
            self.assertFalse(any(path == "/token" for _, path, _ in service.requests), service.requests)
            self.assertEqual([name for name, _ in service.grpc_requests].count("ReadRows"), 2)

    def test_attachment_cannot_be_authorized_after_lock(self):
        with LocalBigQuery(reject_auth=True) as service:
            result = service.run_sql(
                "SET lock_configuration=true;\n" + service.attach_sql(allow_with_external_access_disabled=True),
                oauth=True,
            )
            self.assert_denied(result, service)
            self.assertIn("must be set before lock_configuration", result.stderr)

    def test_attachment_authorization_requires_a_named_secret(self):
        with LocalBigQuery(reject_auth=True) as service:
            result = service.run_sql(
                service.attach_sql(allow_with_external_access_disabled=True).replace(", SECRET guard_secret", ""),
                oauth=True,
            )
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn("requires an explicit BigQuery SECRET", result.stderr)
            self.assertEqual(service.requests, [])
            self.assertEqual(service.grpc_requests, [])

    def test_attachment_authorization_rejects_external_account_credentials(self):
        with LocalBigQuery(reject_auth=True) as service:
            credential_file = Path(service.temp) / "subject-token.txt"
            credential_file.write_text("synthetic-subject-token", encoding="utf-8")
            credential_json = json.dumps(
                {
                    "type": "external_account",
                    "audience": "synthetic-audience",
                    "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
                    "token_url": f"{service.endpoint}/token",
                    "credential_source": {"file": str(credential_file)},
                }
            )
            result = service.run_shell(
                "CREATE TEMPORARY SECRET guard_secret (TYPE bigquery, "
                f"EXTERNAL_ACCOUNT_JSON {sql_string(credential_json)});\n"
                + service.attach_sql(allow_with_external_access_disabled=True)
            )
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn("does not support external account credentials", result.stderr)
            self.assertEqual(service.requests, [])
            self.assertEqual(service.grpc_requests, [])

    def test_authorization_applies_only_to_the_attachment(self):
        with LocalBigQuery() as service:
            result = service.run_sql(
                service.attach_sql(allow_with_external_access_disabled=True)
                + "SET enable_external_access=false;\nSET lock_configuration=true;\n"
                + service.query_sql(attached=False)
            )
            self.assert_denied(result, service)

    def test_detaching_revokes_authorization_for_prepared_queries(self):
        with LocalBigQuery() as service:
            result = service.run_sql(
                service.attach_sql(allow_with_external_access_disabled=True)
                + "PREPARE guarded_query AS "
                + service.query_sql()
                + "SET enable_external_access=false;\nSET lock_configuration=true;\n"
                + "DETACH guarded;\nEXECUTE guarded_query;"
            )
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertEqual(len(service.requests), 1, service.requests)
            self.assertTrue(service.requests[0][2].get("dryRun"), service.requests)
            self.assertEqual(service.execution_requests(), [])
            self.assertEqual(service.grpc_requests, [])

    def test_authorized_read_only_attachment_still_rejects_execute(self):
        with LocalBigQuery() as service:
            result = service.run_sql(
                service.attach_sql(read_only=True, allow_with_external_access_disabled=True)
                + "SET enable_external_access=false;\nSET lock_configuration=true;\n"
                + "SELECT * FROM bigquery_execute('guarded', 'SELECT 42');"
            )
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn("read-only", result.stderr)
            self.assertEqual(service.requests, [])
            self.assertEqual(service.grpc_requests, [])

    def test_authorized_attachment_preserves_file_allowlists_and_spill(self):
        with LocalBigQuery() as service:
            allowed = Path(service.temp) / "allowed.txt"
            allowed.write_text("allowed", encoding="utf-8")
            allowed_dir = Path(service.temp) / "allowed-dir"
            allowed_dir.mkdir()
            in_directory = allowed_dir / "readable.txt"
            in_directory.write_text("allowed in directory", encoding="utf-8")
            spill = Path(service.temp) / "spill"
            result = service.run_sql(
                service.attach_sql(allow_with_external_access_disabled=True)
                + f"SET allowed_paths=[{sql_string(allowed)}];\n"
                + f"SET allowed_directories=[{sql_string(allowed_dir)}];\n"
                + f"SET temp_directory={sql_string(spill)};\n"
                + "SET threads=1;\nSET memory_limit='8MB';\n"
                + "SET enable_external_access=false;\nSET lock_configuration=true;\n"
                + service.query_sql()
                + f"SELECT content FROM read_text({sql_string(allowed)});\n"
                + f"SELECT content FROM read_text({sql_string(in_directory)});\n"
                + "CREATE TEMP TABLE spill_data AS SELECT i FROM range(10000000) AS t(i);\n"
                + "SELECT count(*) > 0 AS spilled FROM duckdb_temporary_files();"
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            for expected in (
                '"answer":42',
                '"content":"allowed"',
                '"content":"allowed in directory"',
                '"spilled":true',
            ):
                self.assertIn(expected, result.stdout)

    def test_credential_and_sql_reads_outside_allowlists_remain_blocked(self):
        with LocalBigQuery() as service:
            blocked = Path(service.temp) / "blocked.json"
            blocked.write_text("{}", encoding="utf-8")
            for sql in (
                f"SELECT content FROM read_text({sql_string(blocked)});",
                f"CREATE TEMPORARY SECRET blocked_key (TYPE bigquery, SERVICE_ACCOUNT_PATH {sql_string(blocked)});",
            ):
                with self.subTest(sql=sql):
                    result = service.run_sql(
                        service.attach_sql(allow_with_external_access_disabled=True)
                        + "SET enable_external_access=false;\nSET lock_configuration=true;\n"
                        + sql
                    )
                    self.assert_denied(result, service)
                    self.assertIn("file system operations are disabled by configuration", result.stderr)

    def test_local_utilities_remain_usable(self):
        with LocalBigQuery() as service:
            result = service.run_sql(
                service.attach_sql() + "SET enable_external_access=false;\n"
                "SELECT * FROM bigquery_clear_cache();\n"
                "SELECT bigquery_normalize_geography('POINT(1 2)'::GEOMETRY('OGC:CRS84')) IS NOT NULL AS normalized;"
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn('"normalized":true', result.stdout)
            self.assertEqual(service.requests, [])


class ReadOnlyTests(unittest.TestCase):
    def assert_read_only_denied(self, result, service):
        self.assertEqual(service.execution_requests(), [], result.stderr)
        self.assertEqual(service.grpc_requests, [], result.stderr)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("read-only", result.stderr)

    def test_script_never_executes_through_read_only(self):
        scripts = (
            f"DELETE FROM `{PROJECT}.{DATASET}.target` WHERE true; SELECT 42 AS answer",
            f"DROP TABLE `{PROJECT}.{DATASET}.target`; SELECT 42 AS answer",
            "EXECUTE IMMEDIATE 'DELETE FROM target WHERE true'; SELECT 42 AS answer",
        )
        for query in scripts:
            for rest in (True, False):
                with self.subTest(query=query, rest=rest), LocalBigQuery(statement_type="SCRIPT") as service:
                    result = service.run_sql(service.attach_sql(read_only=True) + service.query_sql(query, rest))
                    self.assert_read_only_denied(result, service)

    def test_dml_and_ddl_never_execute_through_read_only(self):
        statements = {
            "DELETE": f"DELETE FROM `{PROJECT}.{DATASET}.target` WHERE true",
            "INSERT": f"INSERT INTO `{PROJECT}.{DATASET}.target` VALUES (42)",
            "UPDATE": f"UPDATE `{PROJECT}.{DATASET}.target` SET answer=42 WHERE true",
            "MERGE": f"MERGE `{PROJECT}.{DATASET}.target` t USING (SELECT 42 AS answer) s "
            "ON false WHEN NOT MATCHED THEN INSERT (answer) VALUES (s.answer)",
            "CREATE_TABLE_AS_SELECT": f"CREATE TABLE `{PROJECT}.{DATASET}.new_table` AS SELECT 42 AS answer",
            "DROP_TABLE": f"DROP TABLE `{PROJECT}.{DATASET}.target`",
            "CALL": f"CALL `{PROJECT}.{DATASET}.mutating_procedure`()",
            "EXPORT_DATA": "EXPORT DATA OPTIONS(uri='gs://synthetic-bucket/out-*.csv', format='CSV') AS SELECT 42",
        }
        for statement_type, query in statements.items():
            for rest in (True, False):
                with self.subTest(statement=statement_type, rest=rest), LocalBigQuery(statement_type) as service:
                    result = service.run_sql(service.attach_sql(read_only=True) + service.query_sql(query, rest))
                    self.assert_read_only_denied(result, service)

    def test_unknown_statement_type_fails_closed(self):
        for statement_type in (None, "FUTURE_STATEMENT"):
            for rest in (True, False):
                with self.subTest(statement=statement_type, rest=rest), LocalBigQuery(statement_type) as service:
                    result = service.run_sql(service.attach_sql(read_only=True) + service.query_sql(rest=rest))
                    self.assert_read_only_denied(result, service)

    def test_validation_error_never_executes_query(self):
        with LocalBigQuery(validation_error=True) as service:
            result = service.run_sql(service.attach_sql(read_only=True) + service.query_sql())
            self.assertEqual(service.execution_requests(), [])
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn("synthetic validation error", result.stderr)

    def test_read_only_dry_run_does_not_execute_mutations(self):
        with LocalBigQuery(statement_type="SCRIPT") as service:
            result = service.run_sql(
                service.attach_sql(read_only=True)
                + service.query_sql("DELETE FROM target WHERE true; SELECT 42 AS answer", extra=", dry_run := true")
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(service.execution_requests(), [])
            self.assertEqual(len(service.requests), 1)
            self.assertTrue(service.requests[0][2].get("dryRun"))

    def test_other_mutating_functions_remain_blocked(self):
        operations = (
            "SELECT * FROM bigquery_execute('guarded', 'DELETE FROM target WHERE true');",
            f"SELECT * FROM bigquery_load('guarded', '{DATASET}.target', "
            "source_uris := ['gs://synthetic-bucket/input.parquet']);",
            f"SELECT * FROM bigquery_extract('guarded', source_table := '{DATASET}.target', "
            "destination_uris := ['gs://synthetic-bucket/output.parquet'], format := 'PARQUET');",
        )
        for operation in operations:
            with self.subTest(operation=operation), LocalBigQuery() as service:
                result = service.run_sql(service.attach_sql(read_only=True) + operation)
                self.assert_read_only_denied(result, service)

    def test_read_only_job_listing_remains_allowed(self):
        with LocalBigQuery() as service:
            result = service.run_sql(service.attach_sql(read_only=True) + "SELECT * FROM bigquery_jobs('guarded');")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(len(service.requests), 1)
            self.assertEqual(service.requests[0][0], "GET")
            self.assertTrue(service.requests[0][1].endswith("/jobs"))

    def test_writable_attachment_keeps_scripts(self):
        for rest in (True, False):
            with self.subTest(rest=rest), LocalBigQuery(statement_type="SCRIPT") as service:
                result = service.run_sql(
                    service.attach_sql() + service.query_sql("DELETE FROM target WHERE true; SELECT 42 AS answer", rest)
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn('"answer":42', result.stdout)
                self.assertEqual(len(service.execution_requests()), 1)

    def test_read_only_validation_preserves_parameters_and_billing(self):
        with LocalBigQuery() as service:
            attachment = service.attach_sql(read_only=True).replace(
                "dataset=", "billing_project=guard-billing dataset="
            )
            sql = service.query_sql("SELECT ? AS answer").replace("AS answer',", "AS answer', 42,")
            result = service.run_sql(attachment + sql)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn('"answer":42', result.stdout)
            validation = [payload for _, path, payload in service.requests if path.endswith("/jobs")]
            self.assertEqual(len(validation), 1)
            configuration = validation[0]["configuration"]
            self.assertTrue(configuration["dryRun"])
            self.assertEqual(configuration["query"]["query"], "SELECT ? AS answer")
            self.assertEqual(configuration["query"]["parameterMode"], "POSITIONAL")
            self.assertEqual(configuration["query"]["queryParameters"][0]["parameterValue"]["value"], "42")
            self.assertEqual(validation[0]["jobReference"]["projectId"], "guard-billing")
            self.assertTrue(any("/projects/guard-billing/jobs" in path for _, path, _ in service.requests))

    def test_read_only_select_still_succeeds(self):
        for rest in (True, False):
            with self.subTest(rest=rest), LocalBigQuery() as service:
                result = service.run_sql(service.attach_sql(read_only=True) + service.query_sql(rest=rest))
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn('"answer":42', result.stdout)
                self.assertEqual(len(service.execution_requests()), 1)
                if not rest:
                    self.assertEqual([name for name, _ in service.grpc_requests], ["CreateReadSession", "ReadRows"])
