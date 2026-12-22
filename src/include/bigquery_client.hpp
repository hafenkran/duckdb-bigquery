#pragma once

#include <atomic>
#include <chrono>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "bigquery_arrow_reader.hpp"
#include "bigquery_proto_writer.hpp"
#include "bigquery_settings.hpp"
#include "bigquery_utils.hpp"

#include "duckdb.hpp"
#include "duckdb/parser/column_list.hpp"
#include "duckdb/parser/constraint.hpp"

#include "google/cloud/bigquery/storage/v1/arrow.pb.h"
#include "google/cloud/bigquery/storage/v1/bigquery_read_client.h"
#include "google/cloud/bigquery/storage/v1/bigquery_write_client.h"
#include "google/cloud/bigquery/storage/v1/storage.pb.h"
#include "google/cloud/bigquery/storage/v1/stream.pb.h"

#include "google/cloud/bigquerycontrol/v2/job_client.h"
#include "google/cloud/credentials.h"


namespace duckdb {
namespace bigquery {

struct ListJobsParams {
    std::optional<std::string> job_id;
    std::optional<bool> all_users;
    std::optional<int> max_results;
    std::optional<timestamp_t> min_creation_time;
    std::optional<timestamp_t> max_creation_time;
    std::optional<std::string> projection;
    std::optional<std::string> state_filter;
    std::optional<std::string> parent_job_id;
};

enum class BigqueryDmlStatementType { DML_UPDATE, DML_DELETE };

struct BigQueryLoadOptions {
    string source_format = "PARQUET";
    string write_disposition = "WRITE_TRUNCATE";
    string create_disposition = "CREATE_IF_NEEDED";
    string location;
    std::map<string, string> labels;
    std::optional<int> timeout_ms;

    std::optional<bool> autodetect;
    vector<string> schema_update_options;
    std::optional<int> max_bad_records;
    std::optional<bool> ignore_unknown_values;

    string csv_field_delimiter;
    std::optional<int> csv_skip_leading_rows;
    std::optional<string> csv_quote;
    std::optional<bool> csv_allow_quoted_newlines;
    std::optional<bool> csv_allow_jagged_rows;
    string csv_encoding;
    std::optional<string> csv_null_marker;
    vector<string> csv_null_markers;
    std::optional<bool> csv_preserve_ascii_control_characters;

    string date_format;
    string datetime_format;
    string time_format;
    string timestamp_format;
    string time_zone;

    string json_extension;
    std::optional<bool> avro_use_logical_types;
    std::optional<bool> parquet_enable_list_inference;
    std::optional<bool> parquet_enum_as_string;
    string reference_file_schema_uri;
    vector<string> decimal_target_types;

    string hive_partitioning_mode;
    string hive_partitioning_source_uri_prefix;
};

class BigqueryClient {
public:
    explicit BigqueryClient(ClientContext &context, const BigqueryConfig &config);
    ~BigqueryClient(){};

public:
    vector<BigqueryDatasetRef> GetDatasets();
    vector<BigqueryTableRef> GetTables(const string &dataset_id);

    BigqueryDatasetRef GetDataset(const string &dataset_id);
    BigqueryTableRef GetTable(const string &dataset_id, const string &table_id);

    bool DatasetExists(const string &dataset_id);
    bool TableExists(const string &dataset_id, const string &table_id);

    void CreateDataset(const CreateSchemaInfo &info, const BigqueryDatasetRef &dataset_ref);
    void CreateTable(const CreateTableInfo &info, const BigqueryTableRef &table_ref);
    void CreateView(const CreateViewInfo &info);

    void DropDataset(const DropInfo &info);
    void DropTable(const DropInfo &info);
    void DropView(const DropInfo &info);

    void GetTableInfosFromDataset(const BigqueryDatasetRef &dataset_ref, map<string, CreateTableInfo> &table_infos);
    void GetTableInfosFromDatasets(const vector<BigqueryDatasetRef> &dataset_ref,
                                   map<string, CreateTableInfo> &table_infos);

    void GetTableInfo(const string &dataset_id,
                      const string &table_id,
                      ColumnList &res_columns,
                      vector<unique_ptr<Constraint>> &res_constraints);
    bool TryGetTableInfo(const string &dataset_id,
                         const string &table_id,
                         ColumnList &res_columns,
                         vector<unique_ptr<Constraint>> &res_constraints);
    void GetTableInfoForQuery(const string &query,
                              const vector<Value> &query_parameters,
                              ColumnList &res_columns,
                              vector<unique_ptr<Constraint>> &res_constraints,
                              const std::optional<int> &timeout_ms = std::nullopt,
                              bool require_read_only = false);

    vector<google::cloud::bigquery::v2::ListFormatJob> ListJobs(const ListJobsParams &params);
    google::cloud::bigquery::v2::Job GetJob(const string &job_id, const string &location = "");
    google::cloud::bigquery::v2::Job GetJobByReference(const google::cloud::bigquery::v2::JobReference &job_ref);
    google::cloud::bigquery::v2::Job LoadFile(const BigqueryTableRef &destination_table,
                                              const string &file_path,
                                              const BigQueryLoadOptions &options);
    google::cloud::bigquery::v2::Job LoadUris(const BigqueryTableRef &destination_table,
                                              const vector<string> &source_uris,
                                              const BigQueryLoadOptions &options);
    google::cloud::bigquery::v2::Job LoadParquetFile(const BigqueryTableRef &destination_table,
                                                     const string &file_path,
                                                     const string &write_disposition = "WRITE_TRUNCATE",
                                                     const string &create_disposition = "CREATE_IF_NEEDED",
                                                     const string &location = "",
                                                     const std::map<string, string> &labels = {},
                                                     const std::optional<int> &timeout_ms = std::nullopt);
    google::cloud::bigquery::v2::Job LoadParquetUris(const BigqueryTableRef &destination_table,
                                                     const vector<string> &source_uris,
                                                     const string &write_disposition = "WRITE_TRUNCATE",
                                                     const string &create_disposition = "CREATE_IF_NEEDED",
                                                     const string &location = "",
                                                     const std::map<string, string> &labels = {},
                                                     const std::optional<int> &timeout_ms = std::nullopt);
    google::cloud::bigquery::v2::Job LoadDuckDBTable(const string &table_name,
                                                     const BigqueryTableRef &destination_table,
                                                     const string &write_disposition = "WRITE_TRUNCATE",
                                                     const string &create_disposition = "CREATE_IF_NEEDED",
                                                     const string &location = "",
                                                     const std::map<string, string> &labels = {},
                                                     const std::optional<int> &timeout_ms = std::nullopt);
    google::cloud::bigquery::v2::Job ExtractTableToGcs(const BigqueryTableRef &source_table,
                                                       const vector<string> &destination_uris,
                                                       const string &destination_format,
                                                       const string &location = "",
                                                       const string &compression = "",
                                                       const std::optional<bool> &print_header = std::nullopt,
                                                       const string &field_delimiter = "",
                                                       const std::optional<bool> &use_avro_logical_types = std::nullopt,
                                                       const std::map<string, string> &labels = {},
                                                       const std::optional<int> &timeout_ms = std::nullopt);

    google::cloud::bigquery::v2::QueryResponse ExecuteQuery(const string &query,
                                                            const string &location = "",
                                                            const bool &dry_run = false,
                                                            const vector<Value> &query_parameters = {},
                                                            const bool &optional_job_creation = false,
                                                            const std::optional<int> &timeout_ms = std::nullopt);
    idx_t ExecuteDmlQuery(const string &query, BigqueryDmlStatementType statement_type, const string &location = "");
    //! Run a query whose result is materialised into `destination_table` (jobs.insert +
    //! JobConfigurationQuery, polled via WaitForJobCompletion). Unlike ExecuteQuery (jobs.query),
    //! this can write the result of a SELECT into a table with a write/create disposition.
    google::cloud::bigquery::v2::Job ExecuteQueryToTable(const string &query,
                                                         const BigqueryTableRef &destination_table,
                                                         const string &write_disposition = "WRITE_TRUNCATE",
                                                         const string &create_disposition = "CREATE_IF_NEEDED",
                                                         const string &location = "",
                                                         const std::map<string, string> &labels = {},
                                                         const std::optional<int> &timeout_ms = std::nullopt);
    google::cloud::bigquery::v2::GetQueryResultsResponse GetQueryResults(
        const google::cloud::bigquery::v2::JobReference &job_ref,
        const string &page_token = "");

    shared_ptr<BigqueryArrowReader> CreateArrowReader(const BigqueryTableRef &table_ref,
                                                      const idx_t num_streams,
                                                      const vector<string> &column_ids = std::vector<string>(),
                                                      const string &filter_cond = "");

    shared_ptr<BigqueryProtoWriter> CreateProtoWriter(BigqueryTableEntry *entry);

    static void InitializeAttachment(ClientContext &context, BigqueryConfig &config);

    string GetProjectID() const {
        return config.project_id;
    }

private:
    string GenerateJobId(const string &prefix = "");

    //! Check external access and return the validated attachment used during lockdown.
    const BigqueryAttachment *GetRestrictedAttachment();
    std::shared_ptr<google::cloud::Credentials> ResolveCredentials(const google::cloud::Options &options,
                                                                   bool require_valid_secret,
                                                                   bool *supports_lockdown = nullptr);
    google::cloud::bigquery::v2::TableSchema GetReadOnlyQuerySchema(const string &query,
                                                                    const vector<Value> &query_parameters,
                                                                    const std::optional<int> &timeout_ms);
    google::cloud::Options OptionsAPI();
    google::cloud::Options OptionsGRPC();

    google::cloud::StatusOr<google::cloud::bigquery::v2::Job> GetJobInternal(
        google::cloud::bigquerycontrol_v2::JobServiceClient &job_client,
        const string &job_id,
        const string &location);

    google::cloud::StatusOr<google::cloud::bigquery::v2::QueryResponse> PostQueryJobInternal(
        google::cloud::bigquerycontrol_v2::JobServiceClient &job_client,
        const string &query,
        const string &location,
        const bool &dry_run,
        const vector<Value> &query_parameters,
        const bool &optional_job_creation,
        const int timeout_ms);

    google::cloud::StatusOr<google::cloud::bigquery::v2::GetQueryResultsResponse> GetQueryResultsInternal(
        google::cloud::bigquerycontrol_v2::JobServiceClient &job_client,
        const google::cloud::bigquery::v2::JobReference &job_ref,
        const string &page_token,
        const int timeout_ms);
    google::cloud::bigquery::v2::QueryResponse WaitForQueryCompletion(
        google::cloud::bigquery::v2::QueryResponse response,
        const std::optional<std::chrono::steady_clock::time_point> &wait_until);
    google::cloud::bigquery::v2::GetQueryResultsResponse GetQueryResultsForCompletion(
        const google::cloud::bigquery::v2::JobReference &job_ref,
        const std::optional<std::chrono::steady_clock::time_point> &wait_until);
    void MergeQueryResultsResponse(google::cloud::bigquery::v2::QueryResponse &query_response,
                                   const google::cloud::bigquery::v2::GetQueryResultsResponse &results_response);
    void ThrowOnQueryJobStatusError(const google::cloud::bigquery::v2::JobStatus &status);
    google::cloud::bigquery::v2::InsertJobRequest BuildQueryJobRequest(const string &query,
                                                                       const BigqueryTableRef &destination_table,
                                                                       const string &write_disposition,
                                                                       const string &create_disposition,
                                                                       const string &location,
                                                                       const std::map<string, string> &labels);
    google::cloud::bigquery::v2::InsertJobRequest BuildLoadJobRequest(const BigqueryTableRef &destination_table,
                                                                      const BigQueryLoadOptions &options);
    google::cloud::bigquery::v2::InsertJobRequest BuildExtractJobRequest(
        const BigqueryTableRef &source_table,
        const vector<string> &destination_uris,
        const string &destination_format,
        const string &location,
        const string &compression,
        const std::optional<bool> &print_header,
        const string &field_delimiter,
        const std::optional<bool> &use_avro_logical_types,
        const std::map<string, string> &labels);
    google::cloud::StatusOr<google::cloud::bigquery::v2::Job> InsertLoadJobInternal(
        google::cloud::bigquerycontrol_v2::JobServiceClient &job_client,
        const BigqueryTableRef &destination_table,
        const string &file_path,
        const BigQueryLoadOptions &options);
    google::cloud::StatusOr<google::cloud::bigquery::v2::Job> InsertLoadJobFromUrisInternal(
        google::cloud::bigquerycontrol_v2::JobServiceClient &job_client,
        const BigqueryTableRef &destination_table,
        const vector<string> &source_uris,
        const BigQueryLoadOptions &options);
    google::cloud::StatusOr<google::cloud::bigquery::v2::Job> InsertExtractJobInternal(
        google::cloud::bigquerycontrol_v2::JobServiceClient &job_client,
        const BigqueryTableRef &source_table,
        const vector<string> &destination_uris,
        const string &destination_format,
        const string &location,
        const string &compression,
        const std::optional<bool> &print_header,
        const string &field_delimiter,
        const std::optional<bool> &use_avro_logical_types,
        const std::map<string, string> &labels);
    google::cloud::bigquery::v2::Job WaitForJobCompletion(const google::cloud::bigquery::v2::JobReference &job_ref,
                                                          const std::optional<int> &timeout_ms = std::nullopt,
                                                          const string &operation_name = "Load job");
    google::cloud::bigquery::v2::Job GetJobForCompletion(const google::cloud::bigquery::v2::JobReference &job_ref,
                                                         const std::chrono::steady_clock::time_point &wait_until,
                                                         const string &operation_name);
    void ThrowOnJobStatusError(const google::cloud::bigquery::v2::JobStatus &status, const string &operation_name);

    void MapTableSchema(const google::cloud::bigquery::v2::TableSchema &schema,
                        ColumnList &res_columns,
                        vector<unique_ptr<Constraint>> &res_constraints);

    void MapInformationSchemaRows(const std::string &project_id,
                                  const google::protobuf::RepeatedPtrField<::google::protobuf::Struct> &rows,
                                  std::map<std::string, CreateTableInfo> &table_infos);

    void CheckAuthentication(BigqueryConfig *attachment_config = nullptr);
    void ThrowOnErrorStatus(const google::cloud::Status &status);
    bool CheckSSLError(const google::cloud::Status &status, const google::cloud::Options *rest_options);
    bool CheckInvalidJsonError(const google::cloud::Status &status);

private:
    BigqueryConfig config;
    bool uses_custom_ca_bundle_path = false;
    std::atomic<bool> use_attachment_ca_bundle_path{false};
    std::atomic<bool> authentication_checked{false};
    optional_ptr<ClientContext> context;
};

} // namespace bigquery
} // namespace duckdb
