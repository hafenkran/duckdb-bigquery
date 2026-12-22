#include "bigquery_client.hpp"
#include "bigquery_arrow_reader.hpp"
#include "bigquery_proto_writer.hpp"
#include "bigquery_secrets.hpp"
#include "bigquery_settings.hpp"
#include "bigquery_sql.hpp"
#include "bigquery_utils.hpp"
#include "storage/bigquery_catalog.hpp"

#include "duckdb.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/column_list.hpp"
#include "duckdb/parser/constraint.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/parser/parsed_expression.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/qualified_name.hpp"

#include "google/cloud/bigquery/storage/v1/arrow.pb.h"
#include "google/cloud/bigquery/storage/v1/bigquery_read_client.h"
#include "google/cloud/bigquery/storage/v1/bigquery_read_options.h"
#include "google/cloud/bigquery/storage/v1/bigquery_write_options.h"
#include "google/cloud/bigquery/storage/v1/storage.pb.h"
#include "google/cloud/bigquery/storage/v1/stream.pb.h"
#include "google/cloud/bigquery/v2/job_config.pb.h"

#include "google/cloud/bigquerycontrol/v2/dataset_client.h"
#include "google/cloud/bigquerycontrol/v2/job_client.h"
#include "google/cloud/bigquerycontrol/v2/table_client.h"

#include "google/cloud/common_options.h"
#include "google/cloud/credentials.h"
#include "google/cloud/grpc_options.h"
#include "google/cloud/idempotency.h"
#include "google/cloud/internal/curl_options.h"
#include "google/cloud/internal/rest_options.h"
#include "google/cloud/internal/unified_rest_credentials.h"
#include "google/cloud/rest_options.h"

#include "arrow/api.h"
#include "arrow/io/api.h"
#include "arrow/ipc/api.h"
#include "arrow/ipc/writer.h"
#include <curl/curl.h>
#include "grpcpp/grpcpp.h"

#include <atomic>
#include <chrono>
#include <cstring>
#include <iostream>
#include <limits>
#include <optional>


namespace duckdb {
namespace bigquery {

struct BigqueryAttachment {
    //! Only providers that can reuse credentials without rediscovering a local source under lockdown.
    std::shared_ptr<google::cloud::Credentials> credentials;
    google::cloud::Options curl_options;
    string fallback_ca_bundle_path;
    mutable std::atomic<bool> revoked{false};
};

namespace {

static google::cloud::Options CurlTransportOptions() {
    auto options = google::cloud::Options{};
    auto ca_path = BigquerySettings::CurlCaBundlePath();
    if (!ca_path.empty()) {
        options.set<google::cloud::CARootsFilePathOption>(ca_path);
    }

    const auto &revocation_mode = BigquerySettings::CurlSslRevocationMode();
    if (revocation_mode == "disabled") {
        options.set<google::cloud::experimental::CurlSslOptionsOption>(static_cast<long>(CURLSSLOPT_NO_REVOKE));
    } else if (revocation_mode == "best_effort") {
        options.set<google::cloud::experimental::CurlSslOptionsOption>(
            static_cast<long>(CURLSSLOPT_REVOKE_BEST_EFFORT));
    }
    return options;
}

static google::cloud::Options BigqueryAuthOptions(google::cloud::Options options) {
    auto auth_timeout = BigquerySettings::GetAuthTimeoutSeconds();
    if (auth_timeout.count() > 0) {
        options.set<google::cloud::rest_internal::TransferStallTimeoutOption>(auth_timeout);
        options.set<google::cloud::rest_internal::TransferStallMinimumRateOption>(1);
        options.set<google::cloud::rest_internal::DownloadStallTimeoutOption>(auth_timeout);
        options.set<google::cloud::rest_internal::DownloadStallMinimumRateOption>(1);
    }

    return options;
}

static string BigqueryAuthenticationFailureMessage(const string &details) {
    string message =
        "BigQuery Authentication Failed\n"
        "\n"
        "No usable authentication credentials were found. Please configure one of the following:\n"
        "\n"
        "Authentication options:\n"
        "  1. DuckDB secret for this project:\n"
        "     - CREATE SECRET (TYPE bigquery, SCOPE 'bq://your-project', ACCESS_TOKEN 'your-token')\n"
        "  2. Application Default Credentials (ADC):\n"
        "     - Run: gcloud auth application-default login\n"
        "     - Or set GOOGLE_APPLICATION_CREDENTIALS to a service account, authorized user, or external account JSON "
        "file\n"
        "  3. Attached Google Cloud service account:\n"
        "     - On Dataproc, Compute Engine, GKE, or Cloud Run, make sure the runtime service account has BigQuery "
        "permissions\n";

    if (!details.empty()) {
        message += "\nUnderlying authentication error:\n  " + details;
    }
    return message;
}

static Value CastQueryParameterValue(const Value &value, const LogicalType &target_type, idx_t parameter_index) {
    auto casted = value;
    if (!casted.DefaultTryCastAs(target_type)) {
        throw BinderException("Unsupported conversion for BigQuery query parameter $%llu: %s -> %s",
                              parameter_index + 1,
                              value.type().ToString(),
                              target_type.ToString());
    }
    return casted;
}

static void SetScalarQueryParameter(google::cloud::bigquery::v2::QueryParameter &parameter,
                                    const string &bq_type,
                                    optional_ptr<const string> value) {
    parameter.mutable_parameter_type()->set_type(bq_type);
    auto *parameter_value = parameter.mutable_parameter_value();
    if (value) {
        parameter_value->mutable_value()->set_value(*value);
    }
}

static google::cloud::bigquery::v2::QueryParameter BuildPositionalQueryParameter(const Value &value,
                                                                                 idx_t parameter_index) {
    auto type_id = value.type().id();
    google::cloud::bigquery::v2::QueryParameter parameter;

    switch (type_id) {
    case LogicalTypeId::BOOLEAN: {
        if (value.IsNull()) {
            SetScalarQueryParameter(parameter, "BOOL", nullptr);
        } else {
            string bool_str = value.GetValue<bool>() ? "true" : "false";
            SetScalarQueryParameter(parameter, "BOOL", &bool_str);
        }
        break;
    }
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UHUGEINT: {
        auto casted = CastQueryParameterValue(value, LogicalType::BIGINT, parameter_index);
        if (casted.IsNull()) {
            SetScalarQueryParameter(parameter, "INT64", nullptr);
        } else {
            auto int_str = std::to_string(casted.GetValue<int64_t>());
            SetScalarQueryParameter(parameter, "INT64", &int_str);
        }
        break;
    }
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE: {
        auto casted = CastQueryParameterValue(value, LogicalType::DOUBLE, parameter_index);
        if (casted.IsNull()) {
            SetScalarQueryParameter(parameter, "FLOAT64", nullptr);
        } else {
            auto float_str = casted.ToString();
            SetScalarQueryParameter(parameter, "FLOAT64", &float_str);
        }
        break;
    }
    case LogicalTypeId::DECIMAL: {
        if (value.IsNull()) {
            SetScalarQueryParameter(parameter, "NUMERIC", nullptr);
        } else {
            auto numeric_str = value.ToString();
            SetScalarQueryParameter(parameter, "NUMERIC", &numeric_str);
        }
        break;
    }
    case LogicalTypeId::VARCHAR: {
        if (value.IsNull()) {
            SetScalarQueryParameter(parameter, "STRING", nullptr);
        } else {
            auto string_val = value.GetValue<string>();
            SetScalarQueryParameter(parameter, "STRING", &string_val);
        }
        break;
    }
    case LogicalTypeId::DATE: {
        if (value.IsNull()) {
            SetScalarQueryParameter(parameter, "DATE", nullptr);
        } else {
            auto date_str = Date::ToString(value.GetValue<date_t>());
            SetScalarQueryParameter(parameter, "DATE", &date_str);
        }
        break;
    }
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_NS:
    case LogicalTypeId::TIME_TZ: {
        auto casted = CastQueryParameterValue(value, LogicalType::TIME, parameter_index);
        if (casted.IsNull()) {
            SetScalarQueryParameter(parameter, "TIME", nullptr);
        } else {
            auto time_str = Time::ToString(casted.GetValue<dtime_t>());
            SetScalarQueryParameter(parameter, "TIME", &time_str);
        }
        break;
    }
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ: {
        auto casted = CastQueryParameterValue(value, LogicalType::TIMESTAMP, parameter_index);
        if (casted.IsNull()) {
            SetScalarQueryParameter(parameter, "TIMESTAMP", nullptr);
        } else {
            auto timestamp_str = Timestamp::ToString(casted.GetValue<timestamp_t>());
            SetScalarQueryParameter(parameter, "TIMESTAMP", &timestamp_str);
        }
        break;
    }
    case LogicalTypeId::SQLNULL:
        throw BinderException(
            "BigQuery query parameter $%llu has unknown NULL type. Add an explicit cast to the corresponding DuckDB "
            "argument (e.g. CAST(? AS INTEGER)).",
            parameter_index + 1);
    default:
        throw BinderException("Unsupported DuckDB type for BigQuery query parameter $%llu: %s",
                              parameter_index + 1,
                              value.type().ToString());
    }

    return parameter;
}

static const char *DmlStatementName(BigqueryDmlStatementType statement_type) {
    switch (statement_type) {
    case BigqueryDmlStatementType::DML_UPDATE:
        return "UPDATE";
    case BigqueryDmlStatementType::DML_DELETE:
        return "DELETE";
    }
    throw InternalException("Unknown BigQuery DML statement type");
}

static std::optional<int64_t> ExtractDmlStatsAffectedRows(const google::cloud::bigquery::v2::DmlStats &dml_stats,
                                                          BigqueryDmlStatementType statement_type) {
    switch (statement_type) {
    case BigqueryDmlStatementType::DML_UPDATE:
        if (dml_stats.has_updated_row_count()) {
            return dml_stats.updated_row_count().value();
        }
        return std::nullopt;
    case BigqueryDmlStatementType::DML_DELETE:
        if (dml_stats.has_deleted_row_count()) {
            return dml_stats.deleted_row_count().value();
        }
        return std::nullopt;
    }
    throw InternalException("Unknown BigQuery DML statement type");
}

static std::optional<int64_t> ExtractDmlAffectedRows(const google::cloud::bigquery::v2::QueryResponse &response,
                                                     BigqueryDmlStatementType statement_type) {
    if (response.has_dml_stats()) {
        auto affected_rows = ExtractDmlStatsAffectedRows(response.dml_stats(), statement_type);
        if (affected_rows.has_value()) {
            return affected_rows;
        }
    }
    if (response.has_num_dml_affected_rows()) {
        return response.num_dml_affected_rows().value();
    }
    return std::nullopt;
}

static std::optional<int64_t> ExtractDmlAffectedRows(
    const google::cloud::bigquery::v2::JobStatistics2 &query_statistics,
    BigqueryDmlStatementType statement_type) {
    if (query_statistics.has_dml_stats()) {
        auto affected_rows = ExtractDmlStatsAffectedRows(query_statistics.dml_stats(), statement_type);
        if (affected_rows.has_value()) {
            return affected_rows;
        }
    }
    if (query_statistics.has_num_dml_affected_rows()) {
        return query_statistics.num_dml_affected_rows().value();
    }
    return std::nullopt;
}

static idx_t CastDmlAffectedRows(int64_t affected_rows, BigqueryDmlStatementType statement_type) {
    if (affected_rows < 0) {
        throw InternalException("BigQuery %s statement returned a negative DML affected-row count",
                                DmlStatementName(statement_type));
    }
    return static_cast<idx_t>(affected_rows);
}

static int RemainingWaitTimeMs(const std::chrono::steady_clock::time_point &wait_until) {
    auto remaining = wait_until - std::chrono::steady_clock::now();
    if (remaining <= std::chrono::steady_clock::duration::zero()) {
        return 0;
    }
    auto remaining_ms = std::chrono::duration_cast<std::chrono::milliseconds>(remaining).count();
    if (remaining_ms <= 0) {
        return 1;
    }
    return static_cast<int>(std::min<int64_t>(remaining_ms, std::numeric_limits<int>::max()));
}

static constexpr int QUERY_REQUEST_WAIT_TIMEOUT_MS = 120000;

static int QueryRequestTimeoutMs(const int timeout_ms) {
    return timeout_ms > 0 ? timeout_ms : QUERY_REQUEST_WAIT_TIMEOUT_MS;
}

static string GetLoadStagingDirectory(FileSystem &fs) {
    auto temp_dir = FileSystem::GetEnvVariable("TMPDIR");
    if (temp_dir.empty()) {
        temp_dir = FileSystem::GetEnvVariable("TEMP");
    }
    if (temp_dir.empty()) {
        temp_dir = FileSystem::GetEnvVariable("TMP");
    }
    if (temp_dir.empty()) {
        temp_dir = FileSystem::GetWorkingDirectory();
    }
    return fs.ExpandPath(temp_dir);
}

static google::cloud::bigquery::v2::DecimalTargetType MapDecimalTargetType(const string &target_type) {
    if (target_type == "NUMERIC") {
        return google::cloud::bigquery::v2::NUMERIC;
    }
    if (target_type == "BIGNUMERIC") {
        return google::cloud::bigquery::v2::BIGNUMERIC;
    }
    if (target_type == "STRING") {
        return google::cloud::bigquery::v2::STRING;
    }
    throw BinderException("Invalid decimal target type: %s", target_type);
}

} // namespace

class CustomReadIdempotencyPolicy : public google::cloud::bigquery_storage_v1::BigQueryReadConnectionIdempotencyPolicy {
public:
    ~CustomReadIdempotencyPolicy() override = default;
    std::unique_ptr<google::cloud::bigquery_storage_v1::BigQueryReadConnectionIdempotencyPolicy> clone()
        const override {
        return std::make_unique<CustomReadIdempotencyPolicy>(*this);
    }

    google::cloud::Idempotency CreateReadSession(
        google::cloud::bigquery::storage::v1::CreateReadSessionRequest const &request) override {
        return google::cloud::Idempotency::kIdempotent;
    }

    google::cloud::Idempotency SplitReadStream(
        google::cloud::bigquery::storage::v1::SplitReadStreamRequest const &request) override {
        return google::cloud::Idempotency::kIdempotent;
    }
};

class CustomWriteIdempotencyPolicy
    : public google::cloud::bigquery_storage_v1::BigQueryWriteConnectionIdempotencyPolicy {
public:
    ~CustomWriteIdempotencyPolicy() override = default;
    std::unique_ptr<google::cloud::bigquery_storage_v1::BigQueryWriteConnectionIdempotencyPolicy> clone()
        const override {
        return std::make_unique<CustomWriteIdempotencyPolicy>(*this);
    }

    google::cloud::Idempotency CreateWriteStream(
        google::cloud::bigquery::storage::v1::CreateWriteStreamRequest const &request) override {
        return google::cloud::Idempotency::kIdempotent;
    }

    google::cloud::Idempotency AppendRows(google::cloud::bigquery::storage::v1::AppendRowsRequest const &request) {
        return google::cloud::Idempotency::kIdempotent;
    }

    google::cloud::Idempotency GetWriteStream(
        google::cloud::bigquery::storage::v1::GetWriteStreamRequest const &request) override {
        return google::cloud::Idempotency::kIdempotent;
    }

    google::cloud::Idempotency BatchCommitWriteStreams(
        google::cloud::bigquery::storage::v1::BatchCommitWriteStreamsRequest const &request) override {
        return google::cloud::Idempotency::kIdempotent;
    }
};

BigqueryClient::BigqueryClient(ClientContext &context, const BigqueryConfig &config)
    : config(config), context(&context) {
    GetRestrictedAttachment();
    if (config.project_id.empty()) {
        throw std::runtime_error("BigqueryClient::BigqueryClient: project_id is empty");
    }
}

const BigqueryAttachment *BigqueryClient::GetRestrictedAttachment() {
    auto attachment = config.attachment.get();
    if (attachment && attachment->revoked.load()) {
        throw PermissionException("The BigQuery catalog has been detached");
    }
    if (Settings::Get<EnableExternalAccessSetting>(*context)) {
        return nullptr;
    }
    if (!attachment) {
        throw PermissionException("BigQuery external access is disabled through configuration");
    }
    if (!attachment->credentials) {
        throw PermissionException("BigQuery external access is disabled through configuration. "
                                  "This attachment requires an access token, OAuth or service account secret "
                                  "resolved at ATTACH to work with external access disabled");
    }
    const auto &ca_path = attachment->curl_options.get<google::cloud::CARootsFilePathOption>();
    if (!ca_path.empty()) {
        // The SDK opens the CA path itself, so enforce DuckDB's file policy first.
        FileSystem::GetFileSystem(*context).OpenFile(ca_path, FileFlags::FILE_FLAGS_READ);
    }
    return attachment;
}

void BigqueryConfig::RevokeAttachment() {
    if (attachment) {
        attachment->revoked.store(true);
    }
}

std::shared_ptr<google::cloud::Credentials> BigqueryClient::ResolveCredentials(const google::cloud::Options &options,
                                                                               bool require_valid_secret,
                                                                               bool *supports_lockdown) {
    auto match = LookupBigquerySecret(*context, config.project_id, config.secret_name);
    if (match.HasMatch()) {
        const auto &secret = dynamic_cast<const BigquerySecret &>(match.GetSecret());
        auto credentials = CreateGCPCredentialsFromSecret(*context, secret, options);
        if (credentials) {
            if (supports_lockdown) {
                *supports_lockdown =
                    secret.GetExternalAccountCredsPath().empty() && secret.GetExternalAccountCredsJson().empty();
            }
            return credentials;
        }
        if (require_valid_secret) {
            throw InvalidInputException(BigqueryAuthenticationFailureMessage(
                "A matching DuckDB BigQuery secret was found, but credentials could not be created from it."));
        }
    }
    return google::cloud::MakeGoogleDefaultCredentials(options);
}

google::cloud::Options BigqueryClient::OptionsAPI() {
    auto attachment = GetRestrictedAttachment();
    auto options = attachment ? attachment->curl_options : CurlTransportOptions();
    if (attachment && use_attachment_ca_bundle_path.load()) {
        const auto &path = attachment->fallback_ca_bundle_path;
        auto &fs = FileSystem::GetFileSystem(*context);
        auto stats = fs.GetStatsIfExists(path);
        if (!stats || stats->file_type != FileType::FILE_TYPE_REGULAR) {
            throw IOException("BigQuery CA bundle path is not a regular file: %s", path);
        }
        // The SDK opens the CA file again after DuckDB checks access.
        fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
        options.set<google::cloud::CARootsFilePathOption>(path);
    }
    // Set default credentials if no secret credentials were set
    options.set<google::cloud::UnifiedCredentialsOption>(
        attachment ? attachment->credentials : ResolveCredentials(BigqueryAuthOptions(options), false));
    if (!config.api_endpoint.empty()) {
        options.set<google::cloud::EndpointOption>(config.api_endpoint);
    }
    return options;
}

google::cloud::Options BigqueryClient::OptionsGRPC() {
    auto attachment = GetRestrictedAttachment();
    auto options = google::cloud::Options{};
    if (!config.grpc_endpoint.empty()) {
        options.set<google::cloud::EndpointOption>(config.grpc_endpoint);
        if (config.IsDevEnv()) {
            options.set<google::cloud::GrpcCredentialOption>(grpc::InsecureChannelCredentials());
        }
    }

    // Set default credentials if no secret credentials were set
    options.set<google::cloud::UnifiedCredentialsOption>(
        attachment ? attachment->credentials : ResolveCredentials(BigqueryAuthOptions(CurlTransportOptions()), false));
    return options;
}

vector<BigqueryDatasetRef> BigqueryClient::GetDatasets() {
    // Check authentication before making any API calls to avoid blocking
    CheckAuthentication();

    auto request = google::cloud::bigquery::v2::ListDatasetsRequest();
    request.set_project_id(config.project_id);

    const auto rest_options = OptionsAPI();
    auto dataset_client = make_shared_ptr<google::cloud::bigquerycontrol_v2::DatasetServiceClient>(
        google::cloud::bigquerycontrol_v2::MakeDatasetServiceConnectionRest(rest_options));
    auto datasets = dataset_client->ListDatasets(request);

    vector<BigqueryDatasetRef> result;
    for (google::cloud::StatusOr<google::cloud::bigquery::v2::ListFormatDataset> const &dataset : datasets) {
        if (!dataset.ok()) {
            ThrowOnErrorStatus(dataset.status());
            if (CheckInvalidJsonError(dataset.status())) {
                return result;
            }
            if (CheckSSLError(dataset.status(), &rest_options)) {
                return GetDatasets();
            }
            throw BinderException(dataset.status().message());
        }

        google::cloud::bigquery::v2::ListFormatDataset dataset_val = dataset.value();
        const auto &dataset_ref = dataset_val.dataset_reference();

        BigqueryDatasetRef info;
        info.project_id = dataset_ref.project_id();
        info.dataset_id = dataset_ref.dataset_id();
        info.location = dataset_val.location();
        result.push_back(info);
    }
    return result;
}

vector<BigqueryTableRef> BigqueryClient::GetTables(const string &dataset_id) {
    CheckAuthentication();

    auto request = google::cloud::bigquery::v2::ListTablesRequest();
    request.set_project_id(config.project_id);
    request.set_dataset_id(dataset_id);

    const auto rest_options = OptionsAPI();
    auto table_client = make_shared_ptr<google::cloud::bigquerycontrol_v2::TableServiceClient>(
        google::cloud::bigquerycontrol_v2::MakeTableServiceConnectionRest(rest_options));
    auto tables = table_client->ListTables(request);

    vector<BigqueryTableRef> table_names;
    for (google::cloud::StatusOr<google::cloud::bigquery::v2::ListFormatTable> const &table : tables) {
        if (!table.ok()) {
            ThrowOnErrorStatus(table.status());
            if (CheckInvalidJsonError(table.status())) {
                return table_names;
            }
            if (CheckSSLError(table.status(), &rest_options)) {
                return GetTables(dataset_id);
            }
            throw InternalException(table.status().message());
        }

        google::cloud::bigquery::v2::ListFormatTable table_val = table.value();
        const auto &table_ref = table_val.table_reference();

        BigqueryTableRef info;
        info.project_id = table_ref.project_id();
        info.dataset_id = table_ref.dataset_id();
        info.table_id = table_ref.table_id();
        table_names.push_back(info);
    }
    return table_names;
}

BigqueryDatasetRef BigqueryClient::GetDataset(const string &dataset_id) {
    CheckAuthentication();

    const auto rest_options = OptionsAPI();
    auto client = make_shared_ptr<google::cloud::bigquerycontrol_v2::DatasetServiceClient>(
        google::cloud::bigquerycontrol_v2::MakeDatasetServiceConnectionRest(rest_options));

    auto request = google::cloud::bigquery::v2::GetDatasetRequest();
    request.set_project_id(config.project_id);
    request.set_dataset_id(dataset_id);

    auto response = client->GetDataset(request);
    if (!response.ok()) {
        ThrowOnErrorStatus(response.status());
        if (CheckSSLError(response.status(), &rest_options)) {
            return GetDataset(dataset_id);
        }
        throw InternalException(response.status().message());
    }

    auto dataset = response.value();
    const auto &dataset_ref = dataset.dataset_reference();

    BigqueryDatasetRef info;
    info.project_id = dataset_ref.project_id();
    info.dataset_id = dataset_ref.dataset_id();
    info.location = dataset.location();
    return info;
}

vector<google::cloud::bigquery::v2::ListFormatJob> BigqueryClient::ListJobs(const ListJobsParams &params) {
    CheckAuthentication();

    const auto rest_options = OptionsAPI();
    auto client = google::cloud::bigquerycontrol_v2::JobServiceClient(
        google::cloud::bigquerycontrol_v2::MakeJobServiceConnectionRest(rest_options));

    auto request = google::cloud::bigquery::v2::ListJobsRequest();
    request.set_project_id(config.project_id);

    // Default is 1000
    std::int32_t max_results = 1000;
    if (params.max_results.has_value()) {
        max_results = params.max_results.value();
    }
    request.mutable_max_results()->set_value(max_results);

    if (params.all_users.has_value()) {
        auto all_users = params.all_users.value();
        request.set_all_users(all_users);
    }
    if (params.min_creation_time.has_value()) {
        auto min_creation_time = params.min_creation_time.value();
        auto timestamp_ms = Timestamp::GetEpochMs(min_creation_time);
        request.set_min_creation_time(timestamp_ms);
    }
    if (params.max_creation_time.has_value()) {
        auto max_creation_time = params.max_creation_time.value();
        auto timestamp_ms = Timestamp::GetEpochMs(max_creation_time);
        request.mutable_max_creation_time()->set_value(timestamp_ms);
    }
    if (params.projection.has_value()) {
        auto projection = params.projection.value();
        if (projection == "full") {
            auto mapped = google::cloud::bigquery::v2::ListJobsRequest_Projection::ListJobsRequest_Projection_FULL;
            request.set_projection(mapped);
        } else if (projection == "minimal") {
            auto mapped = google::cloud::bigquery::v2::ListJobsRequest_Projection::ListJobsRequest_Projection_MINIMAL;
            request.set_projection(mapped);
        } else {
            throw BinderException("Invalid projection value: %s", projection);
        }
    }
    if (params.state_filter.has_value()) {
        auto state_filter = params.state_filter.value();
        std::transform(state_filter.begin(), state_filter.end(), state_filter.begin(), ::tolower);

        if (state_filter == "done") {
            request.add_state_filter(
                google::cloud::bigquery::v2::ListJobsRequest_StateFilter::ListJobsRequest_StateFilter_DONE);
        } else if (state_filter == "pending") {
            request.add_state_filter(
                google::cloud::bigquery::v2::ListJobsRequest_StateFilter::ListJobsRequest_StateFilter_PENDING);
        } else if (state_filter == "running") {
            request.add_state_filter(
                google::cloud::bigquery::v2::ListJobsRequest_StateFilter::ListJobsRequest_StateFilter_RUNNING);
        } else {
            throw BinderException("Invalid state filter value: %s", state_filter);
        }
    }
    if (params.parent_job_id.has_value()) {
        auto parent_job_id = params.parent_job_id.value();
        request.set_parent_job_id(parent_job_id);
    }

    vector<google::cloud::bigquery::v2::ListFormatJob> result;
    google::cloud::StreamRange<google::cloud::bigquery::v2::ListFormatJob> response = client.ListJobs(request);

    int num_results = 0;
    for (const auto &job : response) {
        if (!job.ok()) {
            ThrowOnErrorStatus(job.status());
            if (CheckSSLError(job.status(), &rest_options)) {
                return ListJobs(params);
            }
            throw BinderException(job.status().message());
        }
        auto job_val = job.value();
        result.push_back(job_val);

        num_results++;
        if (num_results >= max_results) {
            break;
        }
    }
    return result;
}

google::cloud::bigquery::v2::Job BigqueryClient::GetJobByReference(
    const google::cloud::bigquery::v2::JobReference &job_ref) {
    if (job_ref.job_id().empty()) {
        throw BinderException("Job ID cannot be empty");
    }

    CheckAuthentication();

    const auto rest_options = OptionsAPI();
    auto client = google::cloud::bigquerycontrol_v2::JobServiceClient(
        google::cloud::bigquerycontrol_v2::MakeJobServiceConnectionRest(rest_options));

    auto request = google::cloud::bigquery::v2::GetJobRequest();
    request.set_project_id(job_ref.project_id());
    request.set_job_id(job_ref.job_id());
    if (job_ref.has_location()) {
        request.set_location(job_ref.location().value());
    }

    auto response = client.GetJob(request);
    if (!response.ok()) {
        ThrowOnErrorStatus(response.status());
        if (CheckSSLError(response.status(), &rest_options)) {
            return GetJobByReference(job_ref);
        }
        throw BinderException(response.status().message());
    }

    auto job = response.value();
    return job;
}

google::cloud::bigquery::v2::Job BigqueryClient::GetJob(const string &job_id, const string &location) {
    if (job_id.empty()) {
        throw BinderException("Job ID cannot be empty");
    }

    CheckAuthentication();

    const auto rest_options = OptionsAPI();
    auto client = google::cloud::bigquerycontrol_v2::JobServiceClient(
        google::cloud::bigquerycontrol_v2::MakeJobServiceConnectionRest(rest_options));

    auto request = google::cloud::bigquery::v2::GetJobRequest();
    request.set_project_id(config.BillingProject());
    request.set_job_id(job_id);
    if (!location.empty()) {
        request.set_location(location);
    }

    auto response = client.GetJob(request);
    if (!response.ok()) {
        ThrowOnErrorStatus(response.status());
        if (CheckSSLError(response.status(), &rest_options)) {
            return GetJob(job_id, location);
        }
        throw BinderException(response.status().message());
    }

    auto job = response.value();
    return job;
}

google::cloud::bigquery::v2::Job BigqueryClient::LoadFile(const BigqueryTableRef &destination_table,
                                                          const string &file_path,
                                                          const BigQueryLoadOptions &options) {
    if (!Settings::Get<EnableExternalAccessSetting>(*context)) {
        throw PermissionException("BigQuery loads from local files require external access");
    }
    CheckAuthentication();

    const auto rest_options = OptionsAPI();
    auto client = google::cloud::bigquerycontrol_v2::JobServiceClient(
        google::cloud::bigquerycontrol_v2::MakeJobServiceConnectionRest(rest_options));

    auto response = InsertLoadJobInternal(client, destination_table, file_path, options);
    if (!response.ok()) {
        ThrowOnErrorStatus(response.status());

        if (CheckSSLError(response.status(), &rest_options)) {
            return LoadFile(destination_table, file_path, options);
        }

        throw BinderException("Load job submission failed: " + response.status().message());
    }

    if (!response->has_job_reference()) {
        throw BinderException("Load job submission succeeded but did not return a job reference");
    }
    if (response->has_status() && response->status().state() == "DONE") {
        ThrowOnJobStatusError(response->status(), "Load job");
        return *response;
    }
    return WaitForJobCompletion(response->job_reference(), options.timeout_ms);
}

google::cloud::bigquery::v2::Job BigqueryClient::LoadUris(const BigqueryTableRef &destination_table,
                                                          const vector<string> &source_uris,
                                                          const BigQueryLoadOptions &options) {
    if (source_uris.empty()) {
        throw BinderException("At least one source URI must be provided for a BigQuery load job");
    }
    for (const auto &source_uri : source_uris) {
        if (source_uri.empty()) {
            throw BinderException("BigQuery load source URIs cannot be empty");
        }
        if (!StringUtil::CIStartsWith(source_uri, "gs://")) {
            throw BinderException("BigQuery load source URI must use the gs:// scheme: %s", source_uri);
        }
    }

    CheckAuthentication();

    const auto rest_options = OptionsAPI();
    auto client = google::cloud::bigquerycontrol_v2::JobServiceClient(
        google::cloud::bigquerycontrol_v2::MakeJobServiceConnectionRest(rest_options));

    auto response = InsertLoadJobFromUrisInternal(client, destination_table, source_uris, options);
    if (!response.ok()) {
        ThrowOnErrorStatus(response.status());

        if (CheckSSLError(response.status(), &rest_options)) {
            return LoadUris(destination_table, source_uris, options);
        }

        throw BinderException("Load job submission failed: " + response.status().message());
    }

    if (!response->has_job_reference()) {
        throw BinderException("Load job submission succeeded but did not return a job reference");
    }
    if (response->has_status() && response->status().state() == "DONE") {
        ThrowOnJobStatusError(response->status(), "Load job");
        return *response;
    }
    return WaitForJobCompletion(response->job_reference(), options.timeout_ms);
}

google::cloud::bigquery::v2::Job BigqueryClient::LoadParquetFile(const BigqueryTableRef &destination_table,
                                                                 const string &file_path,
                                                                 const string &write_disposition,
                                                                 const string &create_disposition,
                                                                 const string &location,
                                                                 const std::map<string, string> &labels,
                                                                 const std::optional<int> &timeout_ms) {
    BigQueryLoadOptions options;
    options.source_format = "PARQUET";
    options.write_disposition = write_disposition;
    options.create_disposition = create_disposition;
    options.location = location;
    options.labels = labels;
    options.timeout_ms = timeout_ms;
    return LoadFile(destination_table, file_path, options);
}

google::cloud::bigquery::v2::Job BigqueryClient::LoadParquetUris(const BigqueryTableRef &destination_table,
                                                                 const vector<string> &source_uris,
                                                                 const string &write_disposition,
                                                                 const string &create_disposition,
                                                                 const string &location,
                                                                 const std::map<string, string> &labels,
                                                                 const std::optional<int> &timeout_ms) {
    BigQueryLoadOptions options;
    options.source_format = "PARQUET";
    options.write_disposition = write_disposition;
    options.create_disposition = create_disposition;
    options.location = location;
    options.labels = labels;
    options.timeout_ms = timeout_ms;
    return LoadUris(destination_table, source_uris, options);
}

google::cloud::bigquery::v2::Job BigqueryClient::ExecuteQueryToTable(const string &query,
                                                                     const BigqueryTableRef &destination_table,
                                                                     const string &write_disposition,
                                                                     const string &create_disposition,
                                                                     const string &location,
                                                                     const std::map<string, string> &labels,
                                                                     const std::optional<int> &timeout_ms) {
    if (query.empty()) {
        throw BinderException("ExecuteQueryToTable requires a non-empty query");
    }
    if (destination_table.dataset_id.empty() || destination_table.table_id.empty()) {
        throw BinderException("ExecuteQueryToTable requires a destination table with a dataset and table id");
    }

    CheckAuthentication();

    const auto rest_options = OptionsAPI();
    auto client = google::cloud::bigquerycontrol_v2::JobServiceClient(
        google::cloud::bigquerycontrol_v2::MakeJobServiceConnectionRest(rest_options));

    auto request =
        BuildQueryJobRequest(query, destination_table, write_disposition, create_disposition, location, labels);
    auto response = client.InsertJob(request);
    if (!response.ok()) {
        ThrowOnErrorStatus(response.status());

        if (CheckSSLError(response.status(), &rest_options)) {
            return ExecuteQueryToTable(query,
                                       destination_table,
                                       write_disposition,
                                       create_disposition,
                                       location,
                                       labels,
                                       timeout_ms);
        }

        throw BinderException("Query job submission failed: " + response.status().message());
    }

    if (!response->has_job_reference()) {
        throw BinderException("Query job submission succeeded but did not return a job reference");
    }
    if (response->has_status() && response->status().state() == "DONE") {
        ThrowOnJobStatusError(response->status(), "Query job");
        return *response;
    }
    // Mirror ExecuteQuery: when the caller didn't pass an explicit per-call timeout,
    // fall back to the session-level bq_query_timeout_ms instead of waiting forever.
    const auto effective_timeout_ms =
        timeout_ms.has_value() ? timeout_ms : std::optional<int>(BigquerySettings::QueryTimeoutMs());
    return WaitForJobCompletion(response->job_reference(), effective_timeout_ms, "Query job");
}

google::cloud::bigquery::v2::Job BigqueryClient::ExtractTableToGcs(const BigqueryTableRef &source_table,
                                                                   const vector<string> &destination_uris,
                                                                   const string &destination_format,
                                                                   const string &location,
                                                                   const string &compression,
                                                                   const std::optional<bool> &print_header,
                                                                   const string &field_delimiter,
                                                                   const std::optional<bool> &use_avro_logical_types,
                                                                   const std::map<string, string> &labels,
                                                                   const std::optional<int> &timeout_ms) {
    if (source_table.project_id.empty() || source_table.dataset_id.empty() || source_table.table_id.empty()) {
        throw BinderException("BigQuery extract source table must include project, dataset, and table IDs");
    }
    if (destination_uris.empty()) {
        throw BinderException("At least one destination URI must be provided for a BigQuery extract job");
    }
    for (const auto &destination_uri : destination_uris) {
        if (destination_uri.empty()) {
            throw BinderException("BigQuery extract destination URIs cannot be empty");
        }
        if (!StringUtil::CIStartsWith(destination_uri, "gs://")) {
            throw BinderException("BigQuery extract destination URI must use the gs:// scheme: %s", destination_uri);
        }
    }

    CheckAuthentication();

    const auto rest_options = OptionsAPI();
    auto client = google::cloud::bigquerycontrol_v2::JobServiceClient(
        google::cloud::bigquerycontrol_v2::MakeJobServiceConnectionRest(rest_options));

    auto response = InsertExtractJobInternal(client,
                                             source_table,
                                             destination_uris,
                                             destination_format,
                                             location,
                                             compression,
                                             print_header,
                                             field_delimiter,
                                             use_avro_logical_types,
                                             labels);
    if (!response.ok()) {
        ThrowOnErrorStatus(response.status());

        if (CheckSSLError(response.status(), &rest_options)) {
            return ExtractTableToGcs(source_table,
                                     destination_uris,
                                     destination_format,
                                     location,
                                     compression,
                                     print_header,
                                     field_delimiter,
                                     use_avro_logical_types,
                                     labels,
                                     timeout_ms);
        }

        throw BinderException("Extract job submission failed: " + response.status().message());
    }

    if (!response->has_job_reference()) {
        throw BinderException("Extract job submission succeeded but did not return a job reference");
    }
    if (response->has_status() && response->status().state() == "DONE") {
        ThrowOnJobStatusError(response->status(), "Extract job");
        return *response;
    }
    return WaitForJobCompletion(response->job_reference(), timeout_ms, "Extract job");
}

google::cloud::bigquery::v2::Job BigqueryClient::LoadDuckDBTable(const string &table_name,
                                                                 const BigqueryTableRef &destination_table,
                                                                 const string &write_disposition,
                                                                 const string &create_disposition,
                                                                 const string &location,
                                                                 const std::map<string, string> &labels,
                                                                 const std::optional<int> &timeout_ms) {
    if (!context) {
        throw InternalException("LoadDuckDBTable requires an active DuckDB client context");
    }

    auto &fs = FileSystem::GetFileSystem(*context);
    auto temp_dir = GetLoadStagingDirectory(fs);
    if (!fs.DirectoryExists(temp_dir)) {
        fs.CreateDirectoriesRecursive(temp_dir);
    }

    auto temp_file_name = "duckdb-bigquery-load-" + StringUtil::GenerateRandomName() + ".parquet";
    auto temp_file_path = fs.JoinPath(temp_dir, temp_file_name);
    auto escaped_temp_file_path = StringUtil::Replace(temp_file_path, "'", "''");
    auto relation_name = QualifiedName::Parse(table_name).ToString();

    ExtensionHelper::AutoLoadExtension(*context, "parquet");

    try {
        auto copy_query =
            "COPY (SELECT * FROM " + relation_name + ") TO '" + escaped_temp_file_path + "' (FORMAT PARQUET)";
        auto result = context->Query(copy_query, QueryParameters());
        result->Complete();
        if (result->HasError()) {
            result->ThrowError("Failed to materialize DuckDB source table for bigquery_load: ");
        }

        auto job = LoadParquetFile(destination_table,
                                   temp_file_path,
                                   write_disposition,
                                   create_disposition,
                                   location,
                                   labels,
                                   timeout_ms);
        fs.TryRemoveFile(temp_file_path);
        return job;
    } catch (...) {
        fs.TryRemoveFile(temp_file_path);
        throw;
    }
}

BigqueryTableRef BigqueryClient::GetTable(const string &dataset_id, const string &table_id) {
    CheckAuthentication();

    const auto rest_options = OptionsAPI();
    auto client = make_shared_ptr<google::cloud::bigquerycontrol_v2::TableServiceClient>(
        google::cloud::bigquerycontrol_v2::MakeTableServiceConnectionRest(rest_options));

    auto request = google::cloud::bigquery::v2::GetTableRequest();
    request.set_project_id(config.project_id);
    request.set_dataset_id(dataset_id);
    request.set_table_id(table_id);

    auto response = client->GetTable(request);
    if (!response.ok()) {
        ThrowOnErrorStatus(response.status());
        if (CheckSSLError(response.status(), &rest_options)) {
            return GetTable(dataset_id, table_id);
        }
        throw InternalException(response.status().message());
    }

    auto table = response.value();
    const auto &table_ref = table.table_reference();

    BigqueryTableRef info;
    info.project_id = table_ref.project_id();
    info.dataset_id = table_ref.dataset_id();
    info.table_id = table_ref.table_id();
    return info;
}

bool BigqueryClient::DatasetExists(const string &dataset_id) {
    CheckAuthentication();

    auto client = google::cloud::bigquerycontrol_v2::DatasetServiceClient(
        google::cloud::bigquerycontrol_v2::MakeDatasetServiceConnectionRest(OptionsAPI()));

    auto request = google::cloud::bigquery::v2::GetDatasetRequest();
    request.set_project_id(config.project_id);
    request.set_dataset_id(dataset_id);

    auto response = client.GetDataset(request);
    if (!response.ok()) {
        if (response.status().code() == google::cloud::StatusCode::kNotFound) {
            std::cerr << "Error: " << response.status().message() << "\n";
            return false;
        }
        ThrowOnErrorStatus(response.status());
        std::cerr << "Error: " << response.status().message() << "\n";
        return false;
    }
    return true;
}

bool BigqueryClient::TableExists(const string &dataset_id, const string &table_id) {
    CheckAuthentication();

    const auto rest_options = OptionsAPI();
    auto client = google::cloud::bigquerycontrol_v2::TableServiceClient(
        google::cloud::bigquerycontrol_v2::MakeTableServiceConnectionRest(rest_options));

    auto request = google::cloud::bigquery::v2::GetTableRequest();
    request.set_project_id(config.project_id);
    request.set_dataset_id(dataset_id);
    request.set_table_id(table_id);

    auto response = client.GetTable(request);
    if (!response.ok()) {
        if (response.status().code() == google::cloud::StatusCode::kNotFound) {
            std::cerr << "Error: " << response.status().message() << "\n";
            return false;
        }
        ThrowOnErrorStatus(response.status());
        if (CheckSSLError(response.status(), &rest_options)) {
            return TableExists(dataset_id, table_id);
        }
        std::cerr << "Error: " << response.status().message() << "\n";
        return false;
    }
    return true;
}

void BigqueryClient::CreateDataset(const CreateSchemaInfo &info, const BigqueryDatasetRef &dataset_ref) {
    auto query = BigquerySQL::CreateSchemaInfoToSQL(GetProjectID(), info);
    ExecuteQuery(query, dataset_ref.location);

    // Check if dataset exists with an exponential backoff retry
    auto op = [this, &info]() -> bool { return DatasetExists(info.GetQualifiedName().Schema().GetIdentifierName()); };
    auto success = RetryOperation(op, 10, 1000);
    if (!success) {
        throw InternalException("Failed to verify that \"%s\" has been successfully created",
                                info.GetQualifiedName().Schema().GetIdentifierName());
    }
}

void BigqueryClient::CreateTable(const CreateTableInfo &info, const BigqueryTableRef &table_ref) {
    auto query = BigquerySQL::CreateTableInfoToSQL(GetProjectID(), info);
    ExecuteQuery(query);

    // Check if the table exists with an exponential backoff retry
    auto op = [this, &info]() -> bool {
        return TableExists(info.GetQualifiedName().Schema().GetIdentifierName(),
                           info.GetQualifiedName().Name().GetIdentifierName());
    };
    auto success = RetryOperation(op, 10, 1000);
    if (!success) {
        throw InternalException("Failed to verify that \"%s\" has been successfully created",
                                info.GetQualifiedName().Name().GetIdentifierName());
    }
}

void BigqueryClient::CreateView(const CreateViewInfo &info) {
    auto query = BigquerySQL::CreateViewInfoToSQL(GetProjectID(), info);
    ExecuteQuery(query);
}

void BigqueryClient::DropTable(const DropInfo &info) {
    auto drop_query = BigquerySQL::DropInfoToSQL(GetProjectID(), info);
    ExecuteQuery(drop_query);
}

void BigqueryClient::DropView(const DropInfo &info) {
    auto drop_query = BigquerySQL::DropInfoToSQL(GetProjectID(), info);
    ExecuteQuery(drop_query);
}

void BigqueryClient::DropDataset(const DropInfo &info) {
    auto drop_query = BigquerySQL::DropInfoToSQL(GetProjectID(), info);
    ExecuteQuery(drop_query);
}


void BigqueryClient::GetTableInfosFromDataset(const BigqueryDatasetRef &dataset_ref,
                                              std::map<string, CreateTableInfo> &table_infos) {
    auto dataset_refs = vector<BigqueryDatasetRef>{dataset_ref};
    GetTableInfosFromDatasets(dataset_refs, table_infos);
}

void BigqueryClient::GetTableInfosFromDatasets(const vector<BigqueryDatasetRef> &dataset_refs,
                                               std::map<string, CreateTableInfo> &table_infos) {
    if (dataset_refs.empty()) {
        throw BinderException("No datasets provided.");
    }

    auto project_id = dataset_refs[0].project_id;
    std::map<string, vector<string>> datasets_by_location;
    for (const auto &dataset_ref : dataset_refs) {
        if (dataset_ref.project_id != project_id) {
            throw BinderException("Project ID mismatch: %s != %s", dataset_ref.project_id, project_id);
        }
        datasets_by_location[dataset_ref.location].push_back(dataset_ref.dataset_id);
    }

    for (const auto &datasets_in_loc : datasets_by_location) {
        const auto &location = datasets_in_loc.first;
        const auto &datasets = datasets_in_loc.second;

        const auto info_schema_query = BigquerySQL::ColumnsFromInformationSchemaQuery(project_id, datasets);

        auto query_response = ExecuteQuery(info_schema_query, location);
        google::protobuf::RepeatedPtrField<::google::protobuf::Struct> all_rows = query_response.rows();

        string page_token = query_response.page_token();
        auto job_ref = query_response.job_reference();
        while (!page_token.empty()) {
            auto next_page_response = GetQueryResults(job_ref, page_token);
            const auto &next_rows = next_page_response.rows();
            all_rows.MergeFrom(next_rows);
            page_token = next_page_response.page_token();
        }

        MapInformationSchemaRows(project_id, all_rows, table_infos);
    }
}

void BigqueryClient::MapTableSchema(const google::cloud::bigquery::v2::TableSchema &schema,
                                    ColumnList &res_columns,
                                    vector<unique_ptr<Constraint>> &res_constraints) {
    for (const google::cloud::bigquery::v2::TableFieldSchema &field : schema.fields()) {
        // Create the ColumnDefinition
        auto column_type = BigqueryUtils::FieldSchemaToLogicalType(field);

        ColumnDefinition column(Identifier(field.name()), std::move(column_type));
        // column.SetComment(std::move(field.description));

        const auto &default_value_expr = field.default_value_expression();
        const auto &default_value = default_value_expr.value();
        if (!default_value.empty() && default_value != "\"\"") {
            auto expressions = Parser::GetBuiltinParser().ParseExpressionList(default_value);
            if (expressions.empty()) {
                throw InternalException("Expression list is empty");
            }
            column.SetDefaultValue(std::move(expressions[0]));
        }
        res_columns.AddColumn(std::move(column));

        // The field mode. Possible values include NULLABLE, REQUIRED and REPEATED.
        // The default value is NULLABLE.
        const auto &mode = field.mode();
        if (mode == "REQUIRED") {
            auto field_name = Identifier(field.name());
            auto field_index = res_columns.GetColumnIndex(field_name);
            res_constraints.push_back(make_uniq<NotNullConstraint>(LogicalIndex(field_index)));
        }

        std::regex string_length_regex(R"(STRING\((\d+)\))");
        std::smatch match;

        if (std::regex_match(field.type(), match, string_length_regex)) {
            int max_length = std::stoi(match[1]);

            auto constraint_str = "length(" + field.name() + ") <= " + std::to_string(max_length);
            auto parsed_expressions = Parser::GetBuiltinParser().ParseExpressionList(constraint_str);

            auto check_constraint = make_uniq<CheckConstraint>(std::move(parsed_expressions[0]));
            res_constraints.push_back(std::move(check_constraint));
        }
    }
}

void BigqueryClient::GetTableInfo(const string &dataset_id,
                                  const string &table_id,
                                  ColumnList &res_columns,
                                  vector<unique_ptr<Constraint>> &res_constraints) {
    if (!TryGetTableInfo(dataset_id, table_id, res_columns, res_constraints)) {
        auto table_ref = BigqueryUtils::FormatTableString(config.project_id, dataset_id, table_id);
        throw BinderException("GetTableInfo - table \"%s\" not found", table_ref);
    }
}

bool BigqueryClient::TryGetTableInfo(const string &dataset_id,
                                     const string &table_id,
                                     ColumnList &res_columns,
                                     vector<unique_ptr<Constraint>> &res_constraints) {
    CheckAuthentication();

    const auto rest_options = OptionsAPI();
    auto client = make_shared_ptr<google::cloud::bigquerycontrol_v2::TableServiceClient>(
        google::cloud::bigquerycontrol_v2::MakeTableServiceConnectionRest(rest_options));

    auto request = google::cloud::bigquery::v2::GetTableRequest();
    request.set_project_id(config.project_id);
    request.set_dataset_id(dataset_id);
    request.set_table_id(table_id);

    auto response = client->GetTable(request);
    if (!response.ok()) {
        if (CheckSSLError(response.status(), &rest_options)) {
            return TryGetTableInfo(dataset_id, table_id, res_columns, res_constraints);
        }
        if (response.status().code() == google::cloud::StatusCode::kNotFound) {
            return false;
        }
        throw InternalException(response.status().message());
    }

    auto table = response.value();
    MapTableSchema(table.schema(), res_columns, res_constraints);
    return true;
}

void BigqueryClient::GetTableInfoForQuery(const string &query,
                                          const vector<Value> &query_parameters,
                                          ColumnList &res_columns,
                                          vector<unique_ptr<Constraint>> &res_constraints,
                                          const std::optional<int> &timeout_ms,
                                          bool require_read_only) {
    if (require_read_only) {
        auto schema = GetReadOnlyQuerySchema(query, query_parameters, timeout_ms);
        MapTableSchema(schema, res_columns, res_constraints);
        return;
    }
    auto query_response = ExecuteQuery(query, "", true, query_parameters, false, timeout_ms);
    if (!query_response.has_schema()) {
        throw BinderException("Query response does not contain a result schema.");
    }
    auto schema = query_response.schema();
    MapTableSchema(schema, res_columns, res_constraints);
}

google::cloud::bigquery::v2::TableSchema BigqueryClient::GetReadOnlyQuerySchema(const string &query,
                                                                                const vector<Value> &query_parameters,
                                                                                const std::optional<int> &timeout_ms) {
    CheckAuthentication();

    google::cloud::bigquery::v2::InsertJobRequest request;
    request.set_project_id(config.BillingProject());
    auto *job = request.mutable_job();
    auto *job_reference = job->mutable_job_reference();
    job_reference->set_project_id(config.BillingProject());
    job_reference->set_job_id(GenerateJobId("dry_run"));
    auto *configuration = job->mutable_configuration();
    configuration->mutable_dry_run()->set_value(true);
    auto effective_timeout_ms = timeout_ms.value_or(BigquerySettings::QueryTimeoutMs());
    if (effective_timeout_ms > 0) {
        configuration->mutable_job_timeout_ms()->set_value(effective_timeout_ms);
    }
    auto *query_config = configuration->mutable_query();
    query_config->set_query(query);
    query_config->mutable_use_legacy_sql()->set_value(false);
    query_config->mutable_default_dataset()->set_project_id(config.project_id);
    query_config->mutable_default_dataset()->set_dataset_id("UNKNOWN");
    if (!query_parameters.empty()) {
        query_config->set_parameter_mode("POSITIONAL");
        for (idx_t i = 0; i < query_parameters.size(); i++) {
            *query_config->add_query_parameters() = BuildPositionalQueryParameter(query_parameters[i], i);
        }
    }

    while (true) {
        if (context->IsInterrupted()) {
            throw InterruptException();
        }
        const auto rest_options = OptionsAPI();
        auto client = google::cloud::bigquerycontrol_v2::JobServiceClient(
            google::cloud::bigquerycontrol_v2::MakeJobServiceConnectionRest(rest_options));
        auto response = client.InsertJob(request);
        if (!response.ok()) {
            ThrowOnErrorStatus(response.status());
            if (CheckSSLError(response.status(), &rest_options)) {
                continue;
            }
            throw BinderException("BigQuery read-only query validation failed: %s", response.status().message());
        }
        ThrowOnJobStatusError(response->status(), "Read-only query validation");

        const auto &statistics = response->statistics().query();
        // jobs.query only exposes the result schema, which cannot identify a script ending in SELECT.
        // A dry-run job exposes the type of the entire statement without executing it.
        if (statistics.statement_type() != "SELECT") {
            throw BinderException("Only SELECT queries are allowed through a read-only BigQuery catalog; "
                                  "BigQuery reported statement type '%s'",
                                  statistics.statement_type().empty() ? "UNKNOWN" : statistics.statement_type());
        }
        if (!statistics.has_schema()) {
            throw BinderException("BigQuery read-only query validation did not return a result schema");
        }
        return statistics.schema();
    }
}

shared_ptr<BigqueryArrowReader> BigqueryClient::CreateArrowReader(const BigqueryTableRef &table_ref,
                                                                  const idx_t num_streams,
                                                                  const vector<string> &column_ids,
                                                                  const string &filter_cond) {
    CheckAuthentication();

    auto options =
        OptionsGRPC()
            .set<google::cloud::bigquery_storage_v1::BigQueryReadConnectionIdempotencyPolicyOption>(
                CustomReadIdempotencyPolicy().clone())
            .set<google::cloud::bigquery_storage_v1::BigQueryReadRetryPolicyOption>(
                google::cloud::bigquery_storage_v1::BigQueryReadLimitedTimeRetryPolicy(std::chrono::minutes(10))
                    .clone())
            .set<google::cloud::bigquery_storage_v1::BigQueryReadBackoffPolicyOption>(
                google::cloud::ExponentialBackoffPolicy(
                    /*initial_delay=*/std::chrono::milliseconds(200),
                    /*maximum_delay=*/std::chrono::seconds(60),
                    /*scaling=*/2.0)
                    .clone());

    return make_shared_ptr<BigqueryArrowReader>(table_ref,
                                                config.BillingProject(),
                                                num_streams,
                                                options,
                                                column_ids,
                                                filter_cond);
}

shared_ptr<BigqueryProtoWriter> BigqueryClient::CreateProtoWriter(BigqueryTableEntry *entry) {
    CheckAuthentication();

    if (entry == nullptr) {
        throw InternalException("Error while initializing proto writer: entry is null");
    }
    auto &bq_catalog = dynamic_cast<BigqueryCatalog &>(entry->catalog);
    if (bq_catalog.GetProjectID() != config.project_id) {
        throw InternalException("Error while initializing proto writer: project_id mismatch");
    }

    // Check if dataset exists with an exponential backoff retry
    auto op = [this, &entry]() -> bool {
        return TableExists(entry->schema.name.GetIdentifierName(), entry->name.GetIdentifierName());
    };
    auto success = RetryOperation(op, 10, 1000);
    if (!success) {
        throw InternalException("Failed to verify that \"%s.%s\" exists.", entry->schema.name, entry->name);
    }

    auto options = OptionsGRPC()
                       .set<google::cloud::bigquery_storage_v1::BigQueryWriteConnectionIdempotencyPolicyOption>(
                           CustomWriteIdempotencyPolicy().clone())
                       .set<google::cloud::bigquery_storage_v1::BigQueryWriteRetryPolicyOption>(
                           google::cloud::bigquery_storage_v1::BigQueryWriteLimitedErrorCountRetryPolicy(5).clone())
                       .set<google::cloud::bigquery_storage_v1::BigQueryWriteBackoffPolicyOption>(
                           google::cloud::ExponentialBackoffPolicy(
                               /*initial_delay=*/std::chrono::milliseconds(200),
                               /*maximum_delay=*/std::chrono::seconds(45),
                               /*scaling=*/2.0)
                               .clone());

    return make_shared_ptr<BigqueryProtoWriter>(entry, options);
}

google::cloud::bigquery::v2::QueryResponse BigqueryClient::ExecuteQuery(const string &query,
                                                                        const string &location,
                                                                        const bool &dry_run,
                                                                        const vector<Value> &query_parameters,
                                                                        const bool &optional_job_creation,
                                                                        const std::optional<int> &timeout_override_ms) {
    CheckAuthentication();

    const auto timeout_ms = timeout_override_ms.value_or(BigquerySettings::QueryTimeoutMs());
    std::optional<std::chrono::steady_clock::time_point> wait_until;
    if (timeout_ms > 0) {
        wait_until = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    }
    auto request_timeout_ms = QueryRequestTimeoutMs(timeout_ms);

    while (true) {
        if (context && context->IsInterrupted()) {
            throw InterruptException();
        }

        const auto rest_options = OptionsAPI();
        auto client = google::cloud::bigquerycontrol_v2::JobServiceClient(
            google::cloud::bigquerycontrol_v2::MakeJobServiceConnectionRest(rest_options));
        auto response = PostQueryJobInternal(client,
                                             query,
                                             location,
                                             dry_run,
                                             query_parameters,
                                             optional_job_creation,
                                             request_timeout_ms);
        if (!response.ok()) {
            ThrowOnErrorStatus(response.status());

            if (CheckSSLError(response.status(), &rest_options)) {
                if (wait_until.has_value()) {
                    request_timeout_ms = RemainingWaitTimeMs(wait_until.value());
                    if (request_timeout_ms == 0) {
                        throw BinderException("Query execution exceeded the timeout.");
                    }
                }
                continue;
            }

            const auto &message = response.status().message();
            if (message.find("Array cannot have a null element") != string::npos) {
                throw BinderException("Query execution failed: BigQuery does not allow query results with ARRAY "
                                      "values that contain NULL elements. Original error: " +
                                      message);
            }

            throw BinderException("Query execution failed: " + message);
        }

        auto query_response = *response;
        if (!query_response.has_job_complete() || !query_response.job_complete().value()) {
            return WaitForQueryCompletion(std::move(query_response), wait_until);
        }

        return query_response;
    }
}

idx_t BigqueryClient::ExecuteDmlQuery(const string &query,
                                      BigqueryDmlStatementType statement_type,
                                      const string &location) {
    auto result = ExecuteQuery(query, location);
    auto affected_rows = ExtractDmlAffectedRows(result, statement_type);

    if (!affected_rows.has_value() && result.has_job_reference()) {
        auto job = GetJobByReference(result.job_reference());
        if (job.has_statistics() && job.statistics().has_query()) {
            affected_rows = ExtractDmlAffectedRows(job.statistics().query(), statement_type);
        }
    }

    if (!affected_rows.has_value()) {
        throw InternalException("BigQuery %s statement did not return a DML affected-row count",
                                DmlStatementName(statement_type));
    }
    return CastDmlAffectedRows(affected_rows.value(), statement_type);
}

google::cloud::bigquery::v2::GetQueryResultsResponse BigqueryClient::GetQueryResults(
    const google::cloud::bigquery::v2::JobReference &job_ref,
    const string &page_token) {
    CheckAuthentication();

    const auto rest_options = OptionsAPI();
    auto client = google::cloud::bigquerycontrol_v2::JobServiceClient(
        google::cloud::bigquerycontrol_v2::MakeJobServiceConnectionRest(rest_options));

    auto response =
        GetQueryResultsInternal(client, job_ref, page_token, QueryRequestTimeoutMs(BigquerySettings::QueryTimeoutMs()));
    if (!response) {
        ThrowOnErrorStatus(response.status());
        if (CheckSSLError(response.status(), &rest_options)) {
            return GetQueryResults(job_ref, page_token);
        }
        throw BinderException("GetQueryResults failed: " + response.status().message());
    }
    return *response;
}

google::cloud::bigquery::v2::QueryResponse BigqueryClient::WaitForQueryCompletion(
    google::cloud::bigquery::v2::QueryResponse response,
    const std::optional<std::chrono::steady_clock::time_point> &wait_until) {
    if (!response.has_job_reference() || response.job_reference().job_id().empty()) {
        throw BinderException("BigQuery query did not complete and did not return a valid job reference.");
    }

    const auto job_ref = response.job_reference();
    while (true) {
        if (context && context->IsInterrupted()) {
            throw InterruptException();
        }

        auto results_response = GetQueryResultsForCompletion(job_ref, wait_until);
        if (results_response.has_job_complete() && results_response.job_complete().value()) {
            MergeQueryResultsResponse(response, results_response);
            auto job = GetJobByReference(job_ref);
            if (job.has_status()) {
                ThrowOnQueryJobStatusError(job.status());
            }
            return response;
        }

        if (wait_until.has_value()) {
            auto remaining_ms = RemainingWaitTimeMs(wait_until.value());
            if (remaining_ms == 0) {
                throw BinderException("Query execution exceeded the timeout. Job ID: " + job_ref.job_id());
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(std::min(remaining_ms, 250)));
        } else {
            std::this_thread::sleep_for(std::chrono::milliseconds(250));
        }
    }
}

google::cloud::bigquery::v2::GetQueryResultsResponse BigqueryClient::GetQueryResultsForCompletion(
    const google::cloud::bigquery::v2::JobReference &job_ref,
    const std::optional<std::chrono::steady_clock::time_point> &wait_until) {
    while (true) {
        if (context && context->IsInterrupted()) {
            throw InterruptException();
        }

        auto timeout_ms = QUERY_REQUEST_WAIT_TIMEOUT_MS;
        if (wait_until.has_value()) {
            timeout_ms = RemainingWaitTimeMs(wait_until.value());
            if (timeout_ms == 0) {
                throw BinderException("Query execution exceeded the timeout. Job ID: " + job_ref.job_id());
            }
        }

        const auto rest_options = OptionsAPI();
        auto client = google::cloud::bigquerycontrol_v2::JobServiceClient(
            google::cloud::bigquerycontrol_v2::MakeJobServiceConnectionRest(rest_options));
        auto response = GetQueryResultsInternal(client, job_ref, "", timeout_ms);
        if (response.ok()) {
            return *response;
        }

        ThrowOnErrorStatus(response.status());
        if (!CheckSSLError(response.status(), &rest_options)) {
            throw BinderException("GetQueryResults failed: " + response.status().message());
        }
    }
}

void BigqueryClient::MergeQueryResultsResponse(
    google::cloud::bigquery::v2::QueryResponse &query_response,
    const google::cloud::bigquery::v2::GetQueryResultsResponse &results_response) {
    if (results_response.has_schema()) {
        *query_response.mutable_schema() = results_response.schema();
    } else {
        query_response.clear_schema();
    }
    if (results_response.has_job_reference()) {
        *query_response.mutable_job_reference() = results_response.job_reference();
    }
    query_response.clear_rows();
    query_response.mutable_rows()->CopyFrom(results_response.rows());
    query_response.set_page_token(results_response.page_token());
    if (results_response.has_total_rows()) {
        *query_response.mutable_total_rows() = results_response.total_rows();
    } else {
        query_response.clear_total_rows();
    }
    if (results_response.has_total_bytes_processed()) {
        *query_response.mutable_total_bytes_processed() = results_response.total_bytes_processed();
    } else {
        query_response.clear_total_bytes_processed();
    }
    if (results_response.has_job_complete()) {
        *query_response.mutable_job_complete() = results_response.job_complete();
    } else {
        query_response.clear_job_complete();
    }
    if (results_response.has_cache_hit()) {
        *query_response.mutable_cache_hit() = results_response.cache_hit();
    } else {
        query_response.clear_cache_hit();
    }
    if (results_response.has_num_dml_affected_rows()) {
        *query_response.mutable_num_dml_affected_rows() = results_response.num_dml_affected_rows();
    } else {
        query_response.clear_num_dml_affected_rows();
    }
    query_response.clear_errors();
    query_response.mutable_errors()->CopyFrom(results_response.errors());
}

void BigqueryClient::ThrowOnQueryJobStatusError(const google::cloud::bigquery::v2::JobStatus &status) {
    if (!status.has_error_result()) {
        return;
    }

    const auto &error = status.error_result();
    if (error.reason() == "accessDenied") {
        throw PermissionException(
            "BigQuery query permission denied.\n"
            "\n"
            "The query job was created, but BigQuery rejected access while executing it.\n"
            "\n"
            "Check query-job permission on the project (`bigquery.jobs.create`) and read access on the "
            "referenced tables or views (`bigquery.tables.getData`).\n"
            "\n"
            "Error details: %s",
            error.message());
    }
    if (error.message().find("Array cannot have a null element") != string::npos) {
        throw BinderException("Query execution failed: BigQuery does not allow query results with ARRAY values "
                              "that contain NULL elements. Original error: " +
                              error.message());
    }
    ThrowOnJobStatusError(status, "Query execution");
}

google::cloud::StatusOr<google::cloud::bigquery::v2::Job> BigqueryClient::GetJobInternal(
    google::cloud::bigquerycontrol_v2::JobServiceClient &job_client,
    const string &job_id,
    const string &location) {
    if (config.project_id.empty()) {
        throw BinderException("project_id config parameter is empty.");
    } else if (job_id.empty()) {
        throw BinderException("job_id config parameter is empty.");
    }

    CheckAuthentication();

    auto request = google::cloud::bigquery::v2::GetJobRequest();
    request.set_project_id(config.BillingProject());
    request.set_job_id(job_id);
    if (!location.empty()) {
        request.set_location(location);
    }

    auto response = job_client.GetJob(request);
    if (!response.ok()) {
        ThrowOnErrorStatus(response.status());
        throw BinderException(response.status().message());
    }

    auto job = response.value();
    return job;
}

google::cloud::StatusOr<google::cloud::bigquery::v2::QueryResponse> BigqueryClient::PostQueryJobInternal(
    google::cloud::bigquerycontrol_v2::JobServiceClient &job_client,
    const string &query,
    const string &location,
    const bool &dry_run,
    const vector<Value> &query_parameters,
    const bool &optional_job_creation,
    const int timeout_ms) {

    if (!dry_run && BigquerySettings::DebugQueryPrint()) {
        std::cout << "query: " << query << std::endl;
    }

    google::cloud::bigquery::v2::DatasetReference dataset_ref;
    dataset_ref.set_project_id(config.project_id);
    dataset_ref.set_dataset_id("UNKNOWN");

    auto query_request = google::cloud::bigquery::v2::QueryRequest();
    *query_request.mutable_query() = query;
    *query_request.mutable_request_id() = GenerateJobId();
    *query_request.mutable_default_dataset() = dataset_ref;
    query_request.mutable_use_legacy_sql()->set_value(false);
    query_request.mutable_format_options()->set_use_int64_timestamp(true);
    // query_request.mutable_max_results()->set_value(3);
    query_request.set_dry_run(dry_run);

    // Use optional job creation mode: BigQuery will return results inline
    // for short-running queries, avoiding the overhead of job + Storage API.
    // When the caller needs a job reference (e.g. for Storage API reads),
    // they should pass optional_job_creation=false.
    if (!dry_run && optional_job_creation) {
        query_request.set_job_creation_mode(google::cloud::bigquery::v2::QueryRequest::JOB_CREATION_OPTIONAL);
    }

    query_request.mutable_timeout_ms()->set_value(timeout_ms);

    if (!location.empty()) {
        *query_request.mutable_location() = location;
    }
    if (!query_parameters.empty()) {
        query_request.set_parameter_mode("POSITIONAL");
        for (idx_t i = 0; i < query_parameters.size(); i++) {
            auto *query_parameter = query_request.add_query_parameters();
            *query_parameter = BuildPositionalQueryParameter(query_parameters[i], i);
        }
    }

    auto request = google::cloud::bigquery::v2::PostQueryRequest();
    request.set_project_id(config.BillingProject());
    *request.mutable_query_request() = query_request;

    return job_client.Query(request);
}

google::cloud::bigquery::v2::InsertJobRequest BigqueryClient::BuildLoadJobRequest(
    const BigqueryTableRef &destination_table,
    const BigQueryLoadOptions &options) {
    google::cloud::bigquery::v2::Job job;
    auto *job_reference = job.mutable_job_reference();
    job_reference->set_project_id(config.BillingProject());
    job_reference->set_job_id(GenerateJobId("load"));
    if (!options.location.empty()) {
        job_reference->mutable_location()->set_value(options.location);
    }

    auto *job_config = job.mutable_configuration();
    if (!options.labels.empty()) {
        auto *job_labels = job_config->mutable_labels();
        for (const auto &label : options.labels) {
            (*job_labels)[label.first] = label.second;
        }
    }

    auto *load_config = job_config->mutable_load();
    load_config->set_source_format(options.source_format);
    load_config->set_create_disposition(options.create_disposition);
    load_config->set_write_disposition(options.write_disposition);
    auto *destination = load_config->mutable_destination_table();
    destination->set_project_id(destination_table.project_id);
    destination->set_dataset_id(destination_table.dataset_id);
    destination->set_table_id(destination_table.table_id);

    if (options.autodetect.has_value()) {
        load_config->mutable_autodetect()->set_value(options.autodetect.value());
    }
    for (const auto &schema_update_option : options.schema_update_options) {
        load_config->add_schema_update_options(schema_update_option);
    }
    if (options.max_bad_records.has_value()) {
        load_config->mutable_max_bad_records()->set_value(options.max_bad_records.value());
    }
    if (options.ignore_unknown_values.has_value()) {
        load_config->mutable_ignore_unknown_values()->set_value(options.ignore_unknown_values.value());
    }

    if (!options.csv_field_delimiter.empty()) {
        load_config->set_field_delimiter(options.csv_field_delimiter);
    }
    if (options.csv_skip_leading_rows.has_value()) {
        load_config->mutable_skip_leading_rows()->set_value(options.csv_skip_leading_rows.value());
    }
    if (options.csv_quote.has_value()) {
        load_config->mutable_quote()->set_value(options.csv_quote.value());
    }
    if (options.csv_allow_quoted_newlines.has_value()) {
        load_config->mutable_allow_quoted_newlines()->set_value(options.csv_allow_quoted_newlines.value());
    }
    if (options.csv_allow_jagged_rows.has_value()) {
        load_config->mutable_allow_jagged_rows()->set_value(options.csv_allow_jagged_rows.value());
    }
    if (!options.csv_encoding.empty()) {
        load_config->set_encoding(options.csv_encoding);
    }
    if (options.csv_null_marker.has_value()) {
        load_config->mutable_null_marker()->set_value(options.csv_null_marker.value());
    }
    for (const auto &null_marker : options.csv_null_markers) {
        load_config->add_null_markers(null_marker);
    }
    if (options.csv_preserve_ascii_control_characters.has_value()) {
        load_config->mutable_preserve_ascii_control_characters()->set_value(
            options.csv_preserve_ascii_control_characters.value());
    }

    if (!options.date_format.empty()) {
        load_config->set_date_format(options.date_format);
    }
    if (!options.datetime_format.empty()) {
        load_config->set_datetime_format(options.datetime_format);
    }
    if (!options.time_format.empty()) {
        load_config->set_time_format(options.time_format);
    }
    if (!options.timestamp_format.empty()) {
        load_config->set_timestamp_format(options.timestamp_format);
    }
    if (!options.time_zone.empty()) {
        load_config->mutable_time_zone()->set_value(options.time_zone);
    }

    if (!options.json_extension.empty()) {
        if (options.json_extension == "GEOJSON") {
            load_config->set_json_extension(google::cloud::bigquery::v2::GEOJSON);
        } else {
            throw BinderException("Invalid JSON extension: %s", options.json_extension);
        }
    }
    if (options.avro_use_logical_types.has_value()) {
        load_config->mutable_use_avro_logical_types()->set_value(options.avro_use_logical_types.value());
    }
    if (!options.reference_file_schema_uri.empty()) {
        load_config->mutable_reference_file_schema_uri()->set_value(options.reference_file_schema_uri);
    }
    for (const auto &target_type : options.decimal_target_types) {
        load_config->add_decimal_target_types(MapDecimalTargetType(target_type));
    }

    if (options.parquet_enable_list_inference.has_value() || options.parquet_enum_as_string.has_value()) {
        auto *parquet_options = load_config->mutable_parquet_options();
        if (options.parquet_enable_list_inference.has_value()) {
            parquet_options->mutable_enable_list_inference()->set_value(options.parquet_enable_list_inference.value());
        }
        if (options.parquet_enum_as_string.has_value()) {
            parquet_options->mutable_enum_as_string()->set_value(options.parquet_enum_as_string.value());
        }
    }

    if (!options.hive_partitioning_mode.empty() || !options.hive_partitioning_source_uri_prefix.empty()) {
        auto *hive_options = load_config->mutable_hive_partitioning_options();
        if (!options.hive_partitioning_mode.empty()) {
            hive_options->set_mode(options.hive_partitioning_mode);
        }
        if (!options.hive_partitioning_source_uri_prefix.empty()) {
            hive_options->set_source_uri_prefix(options.hive_partitioning_source_uri_prefix);
        }
    }

    google::cloud::bigquery::v2::InsertJobRequest request;
    request.set_project_id(config.BillingProject());
    *request.mutable_job() = job;
    return request;
}

google::cloud::bigquery::v2::InsertJobRequest BigqueryClient::BuildQueryJobRequest(
    const string &query,
    const BigqueryTableRef &destination_table,
    const string &write_disposition,
    const string &create_disposition,
    const string &location,
    const std::map<string, string> &labels) {
    google::cloud::bigquery::v2::Job job;
    auto *job_reference = job.mutable_job_reference();
    job_reference->set_project_id(config.BillingProject());
    job_reference->set_job_id(GenerateJobId("query"));
    if (!location.empty()) {
        job_reference->mutable_location()->set_value(location);
    }

    auto *job_config = job.mutable_configuration();
    if (!labels.empty()) {
        auto *job_labels = job_config->mutable_labels();
        for (const auto &label : labels) {
            (*job_labels)[label.first] = label.second;
        }
    }

    auto *query_config = job_config->mutable_query();
    query_config->set_query(query);
    query_config->mutable_use_legacy_sql()->set_value(false);
    query_config->set_create_disposition(create_disposition);
    query_config->set_write_disposition(write_disposition);
    auto *destination = query_config->mutable_destination_table();
    destination->set_project_id(destination_table.project_id);
    destination->set_dataset_id(destination_table.dataset_id);
    destination->set_table_id(destination_table.table_id);

    google::cloud::bigquery::v2::InsertJobRequest request;
    request.set_project_id(config.BillingProject());
    *request.mutable_job() = job;
    return request;
}

google::cloud::bigquery::v2::InsertJobRequest BigqueryClient::BuildExtractJobRequest(
    const BigqueryTableRef &source_table,
    const vector<string> &destination_uris,
    const string &destination_format,
    const string &location,
    const string &compression,
    const std::optional<bool> &print_header,
    const string &field_delimiter,
    const std::optional<bool> &use_avro_logical_types,
    const std::map<string, string> &labels) {
    google::cloud::bigquery::v2::Job job;
    auto *job_reference = job.mutable_job_reference();
    job_reference->set_project_id(config.BillingProject());
    job_reference->set_job_id(GenerateJobId("extract"));
    if (!location.empty()) {
        job_reference->mutable_location()->set_value(location);
    }

    auto *job_config = job.mutable_configuration();
    if (!labels.empty()) {
        auto *job_labels = job_config->mutable_labels();
        for (const auto &label : labels) {
            (*job_labels)[label.first] = label.second;
        }
    }

    auto *extract_config = job_config->mutable_extract();
    auto *source = extract_config->mutable_source_table();
    source->set_project_id(source_table.project_id);
    source->set_dataset_id(source_table.dataset_id);
    source->set_table_id(source_table.table_id);

    extract_config->set_destination_format(destination_format);
    for (const auto &destination_uri : destination_uris) {
        extract_config->add_destination_uris(destination_uri);
    }
    if (!compression.empty()) {
        extract_config->set_compression(compression);
    }
    if (print_header.has_value()) {
        extract_config->mutable_print_header()->set_value(print_header.value());
    }
    if (!field_delimiter.empty()) {
        extract_config->set_field_delimiter(field_delimiter);
    }
    if (use_avro_logical_types.has_value()) {
        extract_config->mutable_use_avro_logical_types()->set_value(use_avro_logical_types.value());
    }

    google::cloud::bigquery::v2::InsertJobRequest request;
    request.set_project_id(config.BillingProject());
    *request.mutable_job() = job;
    return request;
}

google::cloud::StatusOr<google::cloud::bigquery::v2::Job> BigqueryClient::InsertLoadJobInternal(
    google::cloud::bigquerycontrol_v2::JobServiceClient &job_client,
    const BigqueryTableRef &destination_table,
    const string &file_path,
    const BigQueryLoadOptions &options) {
    if (!context) {
        throw InternalException("InsertLoadJobInternal requires an active DuckDB client context");
    }

    auto &fs = FileSystem::GetFileSystem(*context);
    auto absolute_file_path = fs.ExpandPath(file_path);
    if (!fs.FileExists(absolute_file_path)) {
        throw IOException("BigQuery load source file not found: %s", absolute_file_path);
    }

    auto request = BuildLoadJobRequest(destination_table, options);

    return job_client.InsertJobUpload(request, absolute_file_path);
}

google::cloud::StatusOr<google::cloud::bigquery::v2::Job> BigqueryClient::InsertLoadJobFromUrisInternal(
    google::cloud::bigquerycontrol_v2::JobServiceClient &job_client,
    const BigqueryTableRef &destination_table,
    const vector<string> &source_uris,
    const BigQueryLoadOptions &options) {
    auto request = BuildLoadJobRequest(destination_table, options);
    auto *load_config = request.mutable_job()->mutable_configuration()->mutable_load();
    for (const auto &source_uri : source_uris) {
        load_config->add_source_uris(source_uri);
    }

    return job_client.InsertJob(request);
}

google::cloud::StatusOr<google::cloud::bigquery::v2::Job> BigqueryClient::InsertExtractJobInternal(
    google::cloud::bigquerycontrol_v2::JobServiceClient &job_client,
    const BigqueryTableRef &source_table,
    const vector<string> &destination_uris,
    const string &destination_format,
    const string &location,
    const string &compression,
    const std::optional<bool> &print_header,
    const string &field_delimiter,
    const std::optional<bool> &use_avro_logical_types,
    const std::map<string, string> &labels) {
    auto request = BuildExtractJobRequest(source_table,
                                          destination_uris,
                                          destination_format,
                                          location,
                                          compression,
                                          print_header,
                                          field_delimiter,
                                          use_avro_logical_types,
                                          labels);
    return job_client.InsertJob(request);
}

google::cloud::StatusOr<google::cloud::bigquery::v2::GetQueryResultsResponse> BigqueryClient::GetQueryResultsInternal(
    google::cloud::bigquerycontrol_v2::JobServiceClient &job_client,
    const google::cloud::bigquery::v2::JobReference &job_ref,
    const string &page_token,
    const int timeout_ms) {

    auto get_results_request = google::cloud::bigquery::v2::GetQueryResultsRequest();
    get_results_request.set_project_id(job_ref.project_id());
    get_results_request.set_job_id(job_ref.job_id());
    get_results_request.mutable_timeout_ms()->set_value(timeout_ms);
    get_results_request.mutable_format_options()->set_use_int64_timestamp(true);
    // get_results_request.mutable_max_results()->set_value(3);

    if (job_ref.has_location()) {
        const string &location_value = job_ref.location().value();
        get_results_request.set_location(location_value);
    }
    if (!page_token.empty()) {
        get_results_request.set_page_token(page_token);
    }

    return job_client.GetQueryResults(get_results_request);
}

google::cloud::bigquery::v2::Job BigqueryClient::WaitForJobCompletion(
    const google::cloud::bigquery::v2::JobReference &job_ref,
    const std::optional<int> &timeout_ms,
    const string &operation_name) {
    if (job_ref.job_id().empty()) {
        throw BinderException(operation_name + " reference did not contain a job ID");
    }

    if (timeout_ms.has_value() && timeout_ms.value() > 0) {
        const auto wait_until = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms.value());
        while (true) {
            if (context && context->IsInterrupted()) {
                throw InterruptException();
            }
            if (RemainingWaitTimeMs(wait_until) == 0) {
                throw BinderException(operation_name + " execution exceeded the timeout. Job ID: " + job_ref.job_id());
            }

            auto job = GetJobForCompletion(job_ref, wait_until, operation_name);
            if (!job.has_status() || job.status().state() == "DONE") {
                if (job.has_status()) {
                    ThrowOnJobStatusError(job.status(), operation_name);
                }
                return job;
            }

            auto remaining_ms = RemainingWaitTimeMs(wait_until);
            if (remaining_ms == 0) {
                throw BinderException(operation_name + " execution exceeded the timeout. Job ID: " + job_ref.job_id());
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(std::min(remaining_ms, 250)));
        }
    }

    while (true) {
        if (context && context->IsInterrupted()) {
            throw InterruptException();
        }
        auto job = GetJobByReference(job_ref);
        if (!job.has_status() || job.status().state() == "DONE") {
            if (job.has_status()) {
                ThrowOnJobStatusError(job.status(), operation_name);
            }
            return job;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(250));
    }
}

google::cloud::bigquery::v2::Job BigqueryClient::GetJobForCompletion(
    const google::cloud::bigquery::v2::JobReference &job_ref,
    const std::chrono::steady_clock::time_point &wait_until,
    const string &operation_name) {
    while (true) {
        if (context && context->IsInterrupted()) {
            throw InterruptException();
        }
        if (RemainingWaitTimeMs(wait_until) == 0) {
            throw BinderException(operation_name + " execution exceeded the timeout. Job ID: " + job_ref.job_id());
        }

        CheckAuthentication();
        const auto rest_options = OptionsAPI();
        auto client = google::cloud::bigquerycontrol_v2::JobServiceClient(
            google::cloud::bigquerycontrol_v2::MakeJobServiceConnectionRest(rest_options));
        auto request = google::cloud::bigquery::v2::GetJobRequest();
        request.set_project_id(job_ref.project_id());
        request.set_job_id(job_ref.job_id());
        if (job_ref.has_location()) {
            request.set_location(job_ref.location().value());
        }

        auto response = client.GetJob(request);
        if (response.ok()) {
            return *response;
        }

        ThrowOnErrorStatus(response.status());
        if (!CheckSSLError(response.status(), &rest_options)) {
            throw BinderException(response.status().message());
        }
    }
}

string BigqueryClient::GenerateJobId(const string &prefix) {
    constexpr char kDefaultJobPrefix[] = "job_duckdb";
    auto rng = google::cloud::internal::MakeDefaultPRNG();
    string id = google::cloud::internal::Sample(rng, 12, "abcdefghijklmnopqrstuvwxyz");
    return kDefaultJobPrefix + (prefix.empty() ? "" : "_" + prefix) + "_" + id;
}

void BigqueryClient::MapInformationSchemaRows(
    const std::string &project_id,
    const ::google::protobuf::RepeatedPtrField<::google::protobuf::Struct> &rows,
    std::map<std::string, CreateTableInfo> &table_infos) {
    vector<string> tables_with_errornous_columns;

    for (auto &row : rows) {
        const auto &fields = row.fields();
        const auto &field_list = fields.at("f").list_value().values();

        if (field_list.size() < 6) {
            throw BinderException("Unexpected number of fields in the row.");
        }

        string dataset_name = field_list[0].struct_value().fields().at("v").string_value();
        string table_name = field_list[1].struct_value().fields().at("v").string_value();
        string column_name = field_list[2].struct_value().fields().at("v").string_value();
        string data_type = field_list[3].struct_value().fields().at("v").string_value();
        string is_nullable = field_list[4].struct_value().fields().at("v").string_value();
        string column_default = field_list[5].struct_value().fields().at("v").string_value();

        auto table_string = BigqueryUtils::FormatTableStringSimple(project_id, dataset_name, table_name);

        LogicalType column_type;
        try {
            column_type = BigqueryUtils::BigquerySQLToLogicalType(data_type);
        } catch (BinderException &ex) {
            ErrorData error(ex);
            if (BigquerySettings::DebugQueryPrint()) {
                std::ostringstream oss;
                oss << "Skipping table " << table_string << " due to unsupported column type: " << error.RawMessage();
                std::cout << oss.str() << std::endl;
            }
            continue;
        }

        ColumnDefinition column(Identifier(column_name), std::move(column_type));

        if (!column_default.empty() && column_default != "\"\"" && column_default != "NULL") {
            auto expressions = Parser::GetBuiltinParser().ParseExpressionList(column_default);
            if (expressions.empty()) {
                throw InternalException("Expression list is empty");
            }
            column.SetDefaultValue(std::move(expressions[0]));
        }

        if (table_infos.find(table_string) == table_infos.end()) {
            table_infos[table_string] = CreateTableInfo(
                QualifiedName(Identifier(project_id), Identifier(dataset_name), Identifier(table_name)));
        }

        table_infos[table_string].columns.AddColumn(std::move(column));

        if (is_nullable == "NO") {
            Identifier lookup_name(column_name);
            auto field_index = table_infos[table_string].columns.GetColumnIndex(lookup_name);
            table_infos[table_string].constraints.push_back(make_uniq<NotNullConstraint>(LogicalIndex(field_index)));
        }

        if (data_type.find("STRING(") != std::string::npos) {
            std::regex string_length_regex(R"(STRING\((\d+)\))");
            std::smatch match;

            if (std::regex_match(data_type, match, string_length_regex)) {
                int max_length = std::stoi(match[1]);

                auto constraint_str = "length(" + column_name + ") <= " + std::to_string(max_length);
                auto parsed_expressions = Parser::GetBuiltinParser().ParseExpressionList(constraint_str);

                auto check_constraint = make_uniq<CheckConstraint>(std::move(parsed_expressions[0]));
                table_infos[table_name].constraints.push_back(std::move(check_constraint));
            }
        }
    }

    // remove tables with errornous columns
    for (const auto &table_name : tables_with_errornous_columns) {
        table_infos.erase(table_name);
    }
}

void BigqueryClient::InitializeAttachment(ClientContext &context, BigqueryConfig &config) {
    BigqueryClient client(context, config);
    client.CheckAuthentication(&config);
}

void BigqueryClient::CheckAuthentication(BigqueryConfig *attachment_config) {
    auto attachment = GetRestrictedAttachment();
    if (authentication_checked.load()) {
        return;
    }

    for (idx_t attempt = 0; attempt < 2; attempt++) {
        auto curl_options = attachment ? attachment->curl_options : CurlTransportOptions();
        bool supports_lockdown = false;
        auto credentials = attachment ? attachment->credentials
                                      : ResolveCredentials(BigqueryAuthOptions(curl_options), true, &supports_lockdown);
        auto oauth2_credentials = google::cloud::rest_internal::MapCredentials(*credentials);
        auto access_token = oauth2_credentials->GetToken(std::chrono::system_clock::now());
        if (access_token) {
            authentication_checked.store(true);
            if (attachment_config) {
                auto initialized_attachment = make_shared_ptr<BigqueryAttachment>();
                if (supports_lockdown) {
                    initialized_attachment->credentials = std::move(credentials);
                    if (curl_options.get<google::cloud::CARootsFilePathOption>().empty()) {
                        auto path = DetectCAPath();
                        if (!path.empty() && !FileSystem::IsRemoteFile(path)) {
                            initialized_attachment->fallback_ca_bundle_path = std::move(path);
                        }
                    }
                    initialized_attachment->curl_options = std::move(curl_options);
                }
                attachment_config->attachment = std::move(initialized_attachment);
            }
            return;
        }
        if (attempt == 0 && CheckSSLError(access_token.status(), nullptr)) {
            continue;
        }
        throw InvalidInputException(BigqueryAuthenticationFailureMessage(access_token.status().message()));
    }
}

void BigqueryClient::ThrowOnJobStatusError(const google::cloud::bigquery::v2::JobStatus &status,
                                           const string &operation_name) {
    if (!status.has_error_result()) {
        return;
    }

    auto message = status.error_result().message();
    if (message.empty()) {
        message = operation_name + " failed";
    }

    if (!status.errors().empty()) {
        vector<string> additional_errors;
        additional_errors.reserve(status.errors_size());
        for (const auto &error : status.errors()) {
            if (!error.message().empty() && error.message() != message) {
                additional_errors.push_back(error.message());
            }
        }
        if (!additional_errors.empty()) {
            message += " | Details: " + StringUtil::Join(additional_errors, " | ");
        }
    }

    throw BinderException("%s failed: %s", operation_name, message);
}

void BigqueryClient::ThrowOnErrorStatus(const google::cloud::Status &status) {
    if (status.code() == google::cloud::StatusCode::kUnauthenticated) {
        throw IOException( //
            "BigQuery Authentication Failed\n"
            "\n"
            "The provided credentials are invalid or have expired.\n"
            "\n"
            "Possible solutions:\n"
            "  1. Verify you are using the correct credentials for this project\n"
            "  2. Refresh your credentials:\n"
            "     • For user credentials: gcloud auth application-default login\n"
            "     • For service accounts: Update your service account key\n"
            "     • For DuckDB secrets: Update with CREATE OR REPLACE SECRET\n"
            "  3. Check if your access token has expired\n"
            "\n"
            "Error details from BigQuery API:\n"
            "  %s",
            status.message().c_str());
    }

    if (status.code() == google::cloud::StatusCode::kPermissionDenied) {
        throw PermissionException( //
            "BigQuery Permission Denied\n"
            "\n"
            "Your credentials are valid, but they do not have enough IAM permissions for this operation.\n"
            "\n"
            "Required actions:\n"
            "  1. Verify you are using the correct credentials for this project.\n"
            "  2. Verify your credentials have the required BigQuery roles for this path:\n"
            "     • BigQuery Data Viewer (roles/bigquery.dataViewer) - read access to tables and views\n"
            "     • BigQuery Data Editor (roles/bigquery.dataEditor) - write access to destination tables\n"
            "     • BigQuery Job User (roles/bigquery.jobUser) - query and job execution\n"
            "     • BigQuery Read Session User (roles/bigquery.readSessionUser) - Storage Read API access\n"
            "  3. Check both project-level and dataset/table/view-level permissions.\n"
            "\n"
            "Error details from BigQuery API:\n"
            "  %s",
            status.message().c_str());
    }
}

bool BigqueryClient::CheckSSLError(const google::cloud::Status &status, const google::cloud::Options *rest_options) {
    if (status.code() != google::cloud::StatusCode::kUnknown ||
        status.message().find("CURL error [77]=") == string::npos) {
        return false;
    }
    if (auto attachment = GetRestrictedAttachment()) {
        // Another request may have selected the fallback while this one was in flight.
        if (!rest_options || !rest_options->get<google::cloud::CARootsFilePathOption>().empty() ||
            attachment->fallback_ca_bundle_path.empty()) {
            return false;
        }
        use_attachment_ca_bundle_path.store(true);
        return true;
    }
    if (uses_custom_ca_bundle_path || !BigquerySettings::CurlCaBundlePath().empty()) {
        return false;
    }
    uses_custom_ca_bundle_path = true;
    BigquerySettings::TryDetectCurlCaBundlePath();
    return true;
}

bool BigqueryClient::CheckInvalidJsonError(const google::cloud::Status &status) {
    if (status.message().find("Not a valid Json") != std::string::npos) {
        return true;
    }
    return false;
}


} // namespace bigquery
} // namespace duckdb
