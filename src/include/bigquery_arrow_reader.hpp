#pragma once

#include "duckdb.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/once_flag.hpp"
#include "duckdb/function/table/arrow.hpp"

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <arrow/ipc/writer.h>

#include "google/cloud/bigquery/storage/v1/arrow.pb.h"
#include "google/cloud/bigquery/storage/v1/bigquery_read_client.h"
#include "google/cloud/bigquery/storage/v1/bigquery_read_connection.h"
#include "google/cloud/stream_range.h"

#include "bigquery_utils.hpp"

namespace duckdb {
namespace bigquery {

struct BigqueryArrowReader;

class BigqueryReadSessionException : public BinderException {
public:
    explicit BigqueryReadSessionException(const google::cloud::Status &status)
        : BinderException("Error while creating read session: " + status.message()), status_code(status.code()) {
    }

    const google::cloud::StatusCode status_code;
};

class BigqueryStreamFactory : public ArrowScanFactory {
public:
    explicit BigqueryStreamFactory(shared_ptr<BigqueryArrowReader> reader) : reader(std::move(reader)) {
    }

    unique_ptr<ArrowArrayStreamWrapper> ProduceStream(ArrowStreamParameters &parameters) override;
    void GetSchema(ArrowSchema &schema) override;

    shared_ptr<BigqueryArrowReader> GetArrowReader() {
        return reader;
    }

private:
    shared_ptr<BigqueryArrowReader> reader;
    shared_ptr<atomic<idx_t>> next_stream = make_shared_ptr<atomic<idx_t>>(0);
};

struct BigqueryArrowReader {
public:
    BigqueryArrowReader(const BigqueryTableRef table_ref,
                        const string billing_project_id,
                        idx_t num_streams,
                        const google::cloud::Options &options,
                        const vector<string> &column_ids = std::vector<string>(),
                        const string &filter_cond = "");

    std::shared_ptr<arrow::Schema> GetSchema();
    int64_t GetEstimatedRowCount();
    idx_t GetStreamCount() const;
    BigqueryTableRef GetTableRef() const;

    shared_ptr<google::cloud::bigquery::storage::v1::ReadStream> GetStream(idx_t stream_idx);
    unique_ptr<google::cloud::bigquery_storage_v1::BigQueryReadClient> CreateReadClient() const;

    std::shared_ptr<arrow::Schema> ReadSchema(const google::cloud::bigquery::storage::v1::ArrowSchema &schema);
    arrow::Result<std::shared_ptr<arrow::RecordBatch>> ReadBatch(
        const google::cloud::bigquery::storage::v1::ArrowRecordBatch &batch);

private:
    BigqueryTableRef table_ref;
    string billing_project_id;

    idx_t num_streams;
    google::cloud::Options options;

    std::shared_ptr<google::cloud::bigquery_storage_v1::BigQueryReadConnection> read_connection;
    unique_ptr<google::cloud::bigquery_storage_v1::BigQueryReadClient> read_client;
    unique_ptr<google::cloud::bigquery::storage::v1::ReadSession> read_session;
    vector<google::cloud::bigquery::storage::v1::ReadStream> streams;
    std::shared_ptr<arrow::Schema> arrow_schema;

    bool localhost_test_env;
    OnceFlag ipc_schema_once;
    arrow::Status ipc_schema_status;
};

} // namespace bigquery
} // namespace duckdb
