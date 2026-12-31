#pragma once

#include "duckdb.hpp"

#include "bigquery_client.hpp"
#include "bigquery_utils.hpp"

#include <optional>

namespace duckdb {
namespace bigquery {

struct BigqueryQueryDryRunBindData : public TableFunctionData {
    BigqueryConfig config;
    shared_ptr<BigqueryClient> bq_client;
    string query;
    vector<Value> query_parameters;
    std::optional<int> timeout_ms;
};

//! Bind data for REST-only query path (opt-in via use_rest_api=true)
struct BigqueryQueryRestBindData : public TableFunctionData {
    BigqueryConfig config;
    shared_ptr<BigqueryClient> bq_client;
    string query;
    vector<Value> query_parameters;
    std::optional<int> timeout_ms;

    vector<string> names;
    vector<LogicalType> types;
    std::optional<google::cloud::bigquery::v2::TableSchema> result_schema;
    idx_t estimated_row_count = 1;
};

class BigqueryQueryFunction : public TableFunction {
public:
    BigqueryQueryFunction();
};

} // namespace bigquery
} // namespace duckdb
