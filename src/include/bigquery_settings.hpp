#pragma once

#include "duckdb.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/settings.hpp"

#include "google/cloud/bigquery/storage/v1/arrow.pb.h"

#include <chrono>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <limits>

namespace duckdb {
namespace bigquery {

inline std::string DetectCAPath() {
    string ca_path;

#if defined(_WIN32) || defined(_WIN64)
    return ca_path;
#elif defined(__linux__) || defined(__unix__)
    if (const char *ca_path_env = std::getenv("SSL_CERT_FILE"); ca_path_env != nullptr) {
        return std::string(ca_path_env);
    }
    const char *ca_paths[] = {
        "/etc/ssl/certs/ca-certificates.crt",
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/etc/ssl/ca-bundle.pem",
        "/etc/ssl/cert.pem",
        "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
        "/etc/openssl/certs/ca-certificates.crt",
        "/var/lib/ca-certificates/ca-bundle.pem",
        "/usr/local/share/certs/ca-root-nss.crt",
        "/usr/local/etc/openssl/cert.pem" //
    };
    auto fs = FileSystem::CreateLocal();
    for (const char *path : ca_paths) {
        if (fs->FileExists(path) && std::ifstream(path).good()) {
            return std::string(path);
        }
    }
#elif defined(__APPLE__)
    if (const char *ca_path_env = std::getenv("SSL_CERT_FILE"); ca_path_env != nullptr) {
        return std::string(ca_path_env);
    }
    const char *mac_ca_paths[] = {
        "/etc/ssl/cert.pem",
        "/usr/local/etc/openssl/cert.pem",
        "/usr/local/etc/openssl@1.1/cert.pem",
        "/opt/homebrew/etc/openssl/cert.pem",
        "/opt/homebrew/etc/openssl@1.1/cert.pem" //
    };
    auto fs = FileSystem::CreateLocal();
    for (const char *path : mac_ca_paths) {
        if (fs->FileExists(path) && std::ifstream(path).good()) {
            return std::string(path);
        }
    }
#endif
    return ca_path;
}


struct BigquerySettings {
public:
    static string &DefaultLocation() {
        static string BIGQUERY_DEFAULT_LOCATION = "US";
        return BIGQUERY_DEFAULT_LOCATION;
    }

    static void SetDefaultLocation(ClientContext &context, SetScope scope, Value &parameter) {
        DefaultLocation() = StringValue::Get(parameter);
    }

    static bool &DebugQueryPrint() {
        static bool BIGQUERY_DEBUG_QUERY_PRINT = false;
        return BIGQUERY_DEBUG_QUERY_PRINT;
    }

    static void SetDebugQueryPrint(ClientContext &context, SetScope scope, Value &parameter) {
        DebugQueryPrint() = BooleanValue::Get(parameter);
    }

    static bool &ExperimentalFilterPushdown() {
        static bool BIGQUERY_EXPERIMENTAL_FILTER_PUSHDOWN = true;
        return BIGQUERY_EXPERIMENTAL_FILTER_PUSHDOWN;
    }

    static void SetExperimentalFilterPushdown(ClientContext &context, SetScope scope, Value &parameter) {
        ExperimentalFilterPushdown() = BooleanValue::Get(parameter);
    }

    static bool &EnableAggregatePushdown() {
        static bool BIGQUERY_ENABLE_AGGREGATE_PUSHDOWN = false;
        return BIGQUERY_ENABLE_AGGREGATE_PUSHDOWN;
    }

    static void SetEnableAggregatePushdown(ClientContext &context, SetScope scope, Value &parameter) {
        EnableAggregatePushdown() = BooleanValue::Get(parameter);
    }

    static string &CurlCaBundlePath() {
        static string CURL_CA_BUNDLE_PATH = "";
        return CURL_CA_BUNDLE_PATH;
    }

    static void SetCurlCaBundlePath(ClientContext &context, SetScope scope, Value &parameter) {
        string path = StringValue::Get(parameter);
        if (path.empty()) {
            throw InvalidInputException("Failed to detect Curl CA bundle path");
        }
        if (FileSystem::IsRemoteFile(path)) {
            throw InvalidInputException("Curl CA bundle path must be a local file");
        }
        auto &fs = FileSystem::GetFileSystem(context);
        auto file = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS);
        if (!file || file->GetType() != FileType::FILE_TYPE_REGULAR) {
            throw InvalidInputException("Curl CA bundle path is not readable");
        }
        CurlCaBundlePath() = path;
    }

    static string &CurlSslRevocationMode() {
        static string CURL_SSL_REVOCATION_MODE = "default";
        return CURL_SSL_REVOCATION_MODE;
    }

    static void SetCurlSslRevocationMode(ClientContext &context, SetScope scope, Value &parameter) {
        if (parameter.IsNull()) {
            throw InvalidInputException("bq_curl_ssl_revocation_mode cannot be NULL");
        }
        auto mode = StringValue::Get(parameter);
        StringUtil::Trim(mode);
        mode = StringUtil::Lower(mode);
        if (mode != "default" && mode != "best_effort" && mode != "disabled") {
            throw InvalidInputException("bq_curl_ssl_revocation_mode must be one of: default, best_effort, disabled");
        }
        CurlSslRevocationMode() = mode;
        parameter = Value(mode);
    }

    static void TryDetectCurlCaBundlePath() {
        string path = DetectCAPath();
        if (path.empty()) {
            throw InvalidInputException("Failed to detect Curl CA bundle path");
        }
        if (!std::ifstream(path).good()) {
            throw InvalidInputException("Curl CA bundle path is not readable");
        }
        CurlCaBundlePath() = path;
    }

    static bool &ExperimentalFetchCatalogFromInformationSchema() {
        static bool BIGQUERY_EXPERIMENTAL_FETCH_CATALOG_FROM_INFORMATION_SCHEMA = true;
        return BIGQUERY_EXPERIMENTAL_FETCH_CATALOG_FROM_INFORMATION_SCHEMA;
    }

    static void SetExperimentalFetchCatalogFromInformationSchema(ClientContext &context,
                                                                 SetScope scope,
                                                                 Value &parameter) {
        ExperimentalFetchCatalogFromInformationSchema() = BooleanValue::Get(parameter);
    }

    static bool &ExperimentalEnableSqlParser() {
        static bool BIGQUERY_EXPERIMENTAL_ENABLE_SQL_PARSER = false;
        return BIGQUERY_EXPERIMENTAL_ENABLE_SQL_PARSER;
    }

    static void SetExperimentalEnableSqlParser(ClientContext &context, SetScope scope, Value &parameter) {
        ExperimentalEnableSqlParser() = BooleanValue::Get(parameter);
    }

    static int &QueryTimeoutMs() {
        static int BIGQUERY_QUERY_TIMEOUT_MS = 0;
        return BIGQUERY_QUERY_TIMEOUT_MS;
    }

    static int GetIntSettingValue(const string &setting, Value &parameter) {
        auto value = parameter.GetValue<int64_t>();
        if (value < std::numeric_limits<int>::min() || value > std::numeric_limits<int>::max()) {
            throw InvalidInputException(setting + " must fit in a 32-bit integer");
        }
        return static_cast<int>(value);
    }

    static void SetQueryTimeoutMs(ClientContext &context, SetScope scope, Value &parameter) {
        int timeout = GetIntSettingValue("Query timeout", parameter);
        if (timeout < 0) {
            throw InvalidInputException("Query timeout must be non-negative");
        }
        QueryTimeoutMs() = timeout;
    }

    static int &AuthTimeoutSeconds() {
        static int BIGQUERY_AUTH_TIMEOUT_SECONDS = 10;
        return BIGQUERY_AUTH_TIMEOUT_SECONDS;
    }

    static void SetAuthTimeoutSeconds(ClientContext &context, SetScope scope, Value &parameter) {
        int timeout = GetIntSettingValue("Auth timeout", parameter);
        if (timeout < 0) {
            throw InvalidInputException("Auth timeout must be non-negative");
        }
        AuthTimeoutSeconds() = timeout;
    }

    static std::chrono::seconds GetAuthTimeoutSeconds() {
        return std::chrono::seconds(AuthTimeoutSeconds());
    }

    static bool &BignumericAsVarchar() {
        static bool BIGQUERY_BIGNUMERIC_AS_VARCHAR = true;
        return BIGQUERY_BIGNUMERIC_AS_VARCHAR;
    }

    static void SetBignumericAsVarchar(ClientContext &context, SetScope scope, Value &parameter) {
        BignumericAsVarchar() = BooleanValue::Get(parameter);
    }

    static int &MaxReadStreams() {
        static int BIGQUERY_MAX_READ_STREAMS = 0; // 0 means default DuckDB thread count
        return BIGQUERY_MAX_READ_STREAMS;
    }

    static void SetMaxReadStreams(ClientContext &context, SetScope scope, Value &parameter) {
        int max_streams = GetIntSettingValue("Max read streams", parameter);
        if (max_streams < 0) {
            throw InvalidInputException("Max read streams must be non-negative (0 or greater). Use 0 to automatically "
                                        "match the number of DuckDB threads.");
        }
        const bool preserve_insertion_order = Settings::Get<PreserveInsertionOrderSetting>(context);
        if (preserve_insertion_order && max_streams > 1) {
            std::cout << "Warning: preserve_insertion_order is set to true, but max_read_streams is set to "
                      << max_streams << ". This will effectively limit execution to a single stream." << std::endl;
        }
        MaxReadStreams() = max_streams;
    }

    static int GetMaxReadStreams(ClientContext &context) {
        const bool preserve_insertion_order = Settings::Get<PreserveInsertionOrderSetting>(context);
        if (preserve_insertion_order) {
            // when preserve_insertion_order is true, we can only use 1 stream
            return 1;
        }
        const int max_read_streams = MaxReadStreams();
        if (max_read_streams == 0) {
            // if max_read_streams is 0, we use the maximum threads from the DuckDB config
            const auto &config = DBConfig::GetConfig(context);
            return static_cast<int>(config.options.maximum_threads);
        }
        return max_read_streams;
    }

    static bool &EnableInflightRequestWindowing() {
        static bool BIGQUERY_ENABLE_INFLIGHT_REQUEST_WINDOWING = true;
        return BIGQUERY_ENABLE_INFLIGHT_REQUEST_WINDOWING;
    }

    static void SetEnableInflightRequestWindowing(ClientContext &context, SetScope scope, Value &parameter) {
        EnableInflightRequestWindowing() = BooleanValue::Get(parameter);
    }

    static string &ArrowCompression() {
        static string BIGQUERY_COMPRESSION = "ZSTD";
        return BIGQUERY_COMPRESSION;
    }

    static void SetArrowCompression(ClientContext &context, SetScope scope, Value &parameter) {
        string compression = StringValue::Get(parameter);
        if (compression != "UNSPECIFIED" && compression != "LZ4_FRAME" && compression != "ZSTD") {
            throw InvalidInputException("Compression must be one of: UNSPECIFIED, LZ4_FRAME, ZSTD");
        }
        ArrowCompression() = compression;
    }

    static google::cloud::bigquery::storage::v1::ArrowSerializationOptions::CompressionCodec
    GetArrowCompressionCodec() {
        const string &compression = ArrowCompression();
        if (compression == "UNSPECIFIED") {
            return google::cloud::bigquery::storage::v1::ArrowSerializationOptions::COMPRESSION_UNSPECIFIED;
        } else if (compression == "LZ4_FRAME") {
            return google::cloud::bigquery::storage::v1::ArrowSerializationOptions::LZ4_FRAME;
        } else if (compression == "ZSTD") {
            return google::cloud::bigquery::storage::v1::ArrowSerializationOptions::ZSTD;
        } else {
            // Default fallback
            return google::cloud::bigquery::storage::v1::ArrowSerializationOptions::LZ4_FRAME;
        }
    }
};


} // namespace bigquery
} // namespace duckdb
