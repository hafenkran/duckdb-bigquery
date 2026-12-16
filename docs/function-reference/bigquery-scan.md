# `bigquery_scan`

Reads one native BigQuery table through the BigQuery Storage Read API. The
function can use a BigQuery attachment for connection settings and credentials.

For a guided comparison with attached table reads, see
[Reading and Queries](../user-guide/reading-and-queries.md#bigquery-scan).

## Signature

```sql
SELECT *
  FROM bigquery_scan(
      'PROJECT.DATASET.TABLE',
      billing_project := 'BILLING_PROJECT',
      filter := 'ROW_RESTRICTION',
      api_endpoint := 'BIGQUERY_REST_ENDPOINT',
      grpc_endpoint := 'STORAGE_READ_ENDPOINT'
  );
```

The two-argument form takes a project ID or attached BigQuery catalog alias as
`project_or_catalog`, just like [`bigquery_query`](bigquery-query.md).

```sql
SELECT * FROM bigquery_scan('my-gcp-project', 'my_dataset.duck_tbl');
SELECT * FROM bigquery_scan('bq', 'my_dataset.duck_tbl');
```

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `project_or_catalog` | `VARCHAR` | none | Project ID or attached BigQuery catalog alias in the two-argument form. |
| `table` | `VARCHAR` | required | Fully qualified `project.dataset.table` identifier, or `dataset.table` when `project_or_catalog` is supplied. |
| `billing_project` | `VARCHAR` | storage project | Consumer project for billing and quota on a direct scan. |
| `filter` | `VARCHAR` | none | Explicit Storage Read row restriction. |
| `api_endpoint` | `VARCHAR` | Google default | BigQuery REST endpoint override for direct scans. |
| `grpc_endpoint` | `VARCHAR` | Google default | Storage Read gRPC endpoint override for direct scans. |

The result columns and DuckDB types are derived from the BigQuery table schema.
In the two-argument form, `project_or_catalog` resolves to a matching BigQuery
attachment or, when no catalog matches, to a project ID. A fully qualified table
name must match the resolved project. An attachment supplies the credentials,
billing project, and endpoints. The scan can target a table in a hidden dataset
by its full name. DuckDB performs aggregations over attachment-backed scans locally.

## Example

The example uses the `duck_tbl` table introduced in
[Install, Attach, and Query](../getting-started/install-attach-and-query.md).
The projection order and filter behavior mirror the scan SQLLogicTests.

```sql
-- Read and filter the table through the Storage Read API.
SELECT
      i,
      s
  FROM bigquery_scan(
      'my-gcp-project.quacking_dataset.duck_tbl'
  )
  WHERE i >= 12
  ORDER BY i;
┌───────┬────────────────┐
│   i   │       s        │
│ int64 │    varchar     │
├───────┼────────────────┤
│    12 │ quack 🦆       │
│    13 │ quack quack 🦆 │
└───────┴────────────────┘
```

## Behavior

DuckDB pushes projected columns into the Storage Read session. With
`bq_experimental_filter_pushdown=true`, eligible DuckDB filters are translated
to Storage Read row restrictions. With the setting disabled, DuckDB applies
the `WHERE` filters locally. The explicit `filter` argument always restricts
the Storage Read session and is combined with any SQL `WHERE` filters. It is
passed as trusted
[`TableReadOptions.row_restriction`](https://cloud.google.com/bigquery/docs/reference/storage/rpc/google.cloud.bigquery.storage.v1#google.cloud.bigquery.storage.v1.ReadSession.TableReadOptions)
text and is not a parameterized DuckDB expression.

`bq_max_read_streams`, `bq_arrow_compression`, and
`bq_experimental_filter_pushdown` control the read path. See
[Additional Settings](../user-guide/configuration.md#settings).

## Limitations and Errors

The function reads native BigQuery tables. It does not directly read logical
views, materialized views, or ordinary external tables. Use
[`bigquery_query`](bigquery-query.md) for those relations.

Typical errors include an invalid three-part table name, missing Storage Read
permissions, an invalid row restriction, an unusable billing project, and an
unreachable endpoint override.
Review Google's
[Storage Read API limitations](https://cloud.google.com/bigquery/docs/reference/storage#limitations)
for service-level constraints.
