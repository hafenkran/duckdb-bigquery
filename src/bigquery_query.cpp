#include "bigquery_query.hpp"
#include "bigquery_client.hpp"
#include "bigquery_scan.hpp"
#include "bigquery_settings.hpp"
#include "bigquery_utils.hpp"
#include "storage/bigquery_catalog.hpp"
#include "storage/bigquery_transaction.hpp"

#include "duckdb.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"

namespace duckdb {
namespace bigquery {

static unique_ptr<FunctionData> BigqueryQueryBind(ClientContext &context,
                                                  TableFunctionBindInput &input,
                                                  vector<LogicalType> &return_types,
                                                  vector<Identifier> &names) {
    auto dbname_or_project_id = input.inputs[0].GetValue<string>();
    auto query_string = input.inputs[1].GetValue<string>();
    vector<Value> query_parameters;
    for (idx_t i = 2; i < input.inputs.size(); i++) {
        query_parameters.emplace_back(input.inputs[i]);
    }

    auto &database_manager = DatabaseManager::Get(context);
    auto database = database_manager.GetDatabase(context, Identifier(dbname_or_project_id));

    auto params = BigQueryCommonParameters::ParseFromNamedParameters(input.named_parameters);
    bool require_read_only = false;
    input.table_function.projection_pushdown = !params.use_rest_api && !params.dry_run;
    input.table_function.filter_pushdown =
        BigquerySettings::ExperimentalFilterPushdown() && !params.use_rest_api && !params.dry_run;

    // Handle dry_run case separately
    if (params.dry_run) {
        return_types.emplace_back(LogicalTypeId::BIGINT);
        names.emplace_back("total_bytes_processed");
        return_types.emplace_back(LogicalTypeId::BOOLEAN);
        names.emplace_back("cache_hit");
        return_types.emplace_back(LogicalTypeId::VARCHAR);
        names.emplace_back("location");

        auto result = make_uniq<BigqueryQueryDryRunBindData>();
        result->query = query_string;
        result->query_parameters = query_parameters;
        result->timeout_ms = params.timeout_ms;

        if (database) {
            auto &catalog = database->GetCatalog();
            if (catalog.GetCatalogType() != "bigquery") {
                throw BinderException("Database " + dbname_or_project_id + " is not a BigQuery database");
            }
            if (!params.billing_project.empty() || !params.api_endpoint.empty() || !params.grpc_endpoint.empty()) {
                throw BinderException("Named parameters are not supported for attached databases");
            }

            auto &bigquery_catalog = catalog.Cast<BigqueryCatalog>();
            auto &transaction = BigqueryTransaction::Get(context, bigquery_catalog);

            result->config = bigquery_catalog.config;
            result->bq_client = transaction.GetBigqueryClient();
        } else {
            auto bq_config = BigqueryConfig(dbname_or_project_id)
                                 .SetBillingProjectId(params.billing_project)
                                 .SetApiEndpoint(params.api_endpoint)
                                 .SetGrpcEndpoint(params.grpc_endpoint);
            auto bq_client = make_shared_ptr<BigqueryClient>(context, bq_config);

            result->config = bq_config;
            result->bq_client = bq_client;
        }
        return result;
    }

    // REST-only path (opt-in, fast, no Storage API overhead)
    if (params.use_rest_api) {
        auto bind_data = make_uniq<BigqueryQueryRestBindData>();
        bind_data->query = query_string;
        bind_data->query_parameters = query_parameters;
        bind_data->timeout_ms = params.timeout_ms;

        if (database) {
            auto &catalog = database->GetCatalog();
            if (catalog.GetCatalogType() != "bigquery") {
                throw BinderException("Database " + dbname_or_project_id + " is not a BigQuery database");
            }
            if (!params.billing_project.empty() || !params.api_endpoint.empty() || !params.grpc_endpoint.empty()) {
                throw BinderException("Named parameters are not supported for attached databases");
            }

            auto &bigquery_catalog = catalog.Cast<BigqueryCatalog>();
            auto &transaction = BigqueryTransaction::Get(context, bigquery_catalog);

            bind_data->config = bigquery_catalog.config;
            bind_data->bq_client = transaction.GetBigqueryClient();
            require_read_only = transaction.GetAccessMode() == AccessMode::READ_ONLY;
        } else {
            auto bq_config = BigqueryConfig(dbname_or_project_id)
                                 .SetBillingProjectId(params.billing_project)
                                 .SetApiEndpoint(params.api_endpoint)
                                 .SetGrpcEndpoint(params.grpc_endpoint);
            auto bq_client = make_shared_ptr<BigqueryClient>(context, bq_config);

            bind_data->config = bq_config;
            bind_data->bq_client = bq_client;
        }

        ColumnList columns;
        vector<unique_ptr<Constraint>> constraints;
        bind_data->result_schema = bind_data->bq_client->GetTableInfoForQuery(query_string,
                                                                              bind_data->query_parameters,
                                                                              columns,
                                                                              constraints,
                                                                              bind_data->timeout_ms,
                                                                              require_read_only);

        for (auto &column : columns.Logical()) {
            names.push_back(column.GetName());
            return_types.push_back(column.GetType());
        }
        if (names.empty()) {
            throw BinderException("BigQuery query has no columns: " + query_string);
        }

        bind_data->names = BigqueryUtils::ToStrings(names);
        bind_data->types = return_types;
        return std::move(bind_data);
    }

    auto bind_data = make_uniq<BigqueryScanBindData>();
    bind_data->query = query_string;
    bind_data->query_parameters = query_parameters;
    bind_data->query_timeout_ms = params.timeout_ms;
    bind_data->estimated_row_count = 1;

    if (database) {
        auto &catalog = database->GetCatalog();
        if (catalog.GetCatalogType() != "bigquery") {
            throw BinderException("Database " + dbname_or_project_id + " is not a BigQuery database");
        }
        if (!params.billing_project.empty() || !params.api_endpoint.empty() || !params.grpc_endpoint.empty()) {
            throw BinderException("Named parameters are not supported for attached databases");
        }

        auto &bigquery_catalog = catalog.Cast<BigqueryCatalog>();
        auto &transaction = BigqueryTransaction::Get(context, bigquery_catalog);

        bind_data->bq_config = bigquery_catalog.config;
        bind_data->bq_client = transaction.GetBigqueryClient();
        require_read_only = transaction.GetAccessMode() == AccessMode::READ_ONLY;
    } else {
        auto bq_config = BigqueryConfig(dbname_or_project_id)
                             .SetBillingProjectId(params.billing_project)
                             .SetApiEndpoint(params.api_endpoint)
                             .SetGrpcEndpoint(params.grpc_endpoint);
        auto bq_client = make_shared_ptr<BigqueryClient>(context, bq_config);

        bind_data->bq_config = bq_config;
        bind_data->bq_client = bq_client;
    }

    ColumnList columns;
    vector<unique_ptr<Constraint>> constraints;
    bind_data->bq_client->GetTableInfoForQuery(query_string,
                                               bind_data->query_parameters,
                                               columns,
                                               constraints,
                                               bind_data->query_timeout_ms,
                                               require_read_only);

    BigqueryUtils::GetArrowResultColumns(context, columns, names, return_types);
    bind_data->names = BigqueryUtils::ToStrings(names);
    bind_data->all_types = return_types;

    return std::move(bind_data);
}

struct BigqueryQueryDryRunGlobalState : public GlobalTableFunctionState {
    bool finished = false;
};

using RestField = google::cloud::bigquery::v2::TableFieldSchema;
using RestFields = google::protobuf::RepeatedPtrField<RestField>;

struct RestResultLayout {
    vector<idx_t> positions;
    vector<LogicalType> types;
};

struct RestResultPage {
    google::protobuf::RepeatedPtrField<google::protobuf::Struct> rows;
    RestResultLayout layout;
};

//! Global state for REST inline results (optional job creation fast path)
struct BigqueryQueryInlineGlobalState : public GlobalTableFunctionState {
    vector<RestResultPage> pages;
    vector<LogicalType> types;

    mutable mutex lock;
    idx_t page_index = 0;
    idx_t page_row = 0;
    idx_t rows_read = 0;
    idx_t total_rows = 0;
};

static string RestFieldType(const RestField &field) {
    auto kind = field.type();
    if (kind == "INT64") {
        kind = "INTEGER";
    } else if (kind == "FLOAT64") {
        kind = "FLOAT";
    } else if (kind == "BOOL") {
        kind = "BOOLEAN";
    } else if (kind == "STRUCT") {
        kind = "RECORD";
    }
    if (kind == "NUMERIC" || kind == "BIGNUMERIC") {
        auto precision = field.precision();
        auto scale = field.scale();
        if (precision == 0 && scale == 0) {
            auto defaults = BigqueryUtils::ParseNumericPrecisionAndScale(kind);
            precision = defaults.first;
            scale = defaults.second;
        }
        kind += "(" + to_string(precision) + ", " + to_string(scale) + ")";
    }
    return field.mode() == "REPEATED" ? kind + "[]" : kind;
}

static case_insensitive_map_t<idx_t> IndexRestFields(const RestFields &fields, const string &path) {
    case_insensitive_map_t<idx_t> positions;
    for (int i = 0; i < fields.size(); i++) {
        const auto &name = fields.Get(i).name();
        if (name.empty() || !positions.emplace(name, i).second) {
            throw InvalidInputException("BigQuery REST schema mismatch for %s: ambiguous field '%s'", path, name);
        }
    }
    return positions;
}

static idx_t FindRestField(case_insensitive_map_t<idx_t> &positions,
                           const string &name,
                           const string &path,
                           const string &expected_type) {
    auto found = positions.find(name);
    if (found == positions.end()) {
        throw InvalidInputException("BigQuery REST schema mismatch for %s: expected %s, got no matching field",
                                    path,
                                    expected_type);
    }
    auto index = found->second;
    positions.erase(found);
    return index;
}

static void CheckRestField(const RestField &expected, const RestField &actual, const string &path) {
    auto expected_type = RestFieldType(expected);
    auto actual_type = RestFieldType(actual);
    if (expected_type != actual_type) {
        throw InvalidInputException("BigQuery REST schema mismatch for %s: expected %s, got %s",
                                    path,
                                    expected_type,
                                    actual_type);
    }
    if (expected.fields().empty() && actual.fields().empty()) {
        return;
    }
    auto positions = IndexRestFields(actual.fields(), path);
    for (const auto &child : expected.fields()) {
        auto child_path = path + "." + child.name();
        auto index = FindRestField(positions, child.name(), child_path, RestFieldType(child));
        CheckRestField(child, actual.fields(static_cast<int>(index)), child_path);
    }
    if (!positions.empty()) {
        throw InvalidInputException("BigQuery REST schema mismatch for %s: unexpected nested fields", path);
    }
}

static bool IsAggregateResultCompatible(const LogicalType &expected, const LogicalType &actual) {
    if (expected == actual) {
        return true;
    }
    switch (actual.id()) {
    case LogicalTypeId::BIGINT:
        return expected.IsIntegral();
    case LogicalTypeId::DOUBLE:
        return expected.id() == LogicalTypeId::FLOAT;
    case LogicalTypeId::DECIMAL:
        return expected.id() == LogicalTypeId::DECIMAL;
    case LogicalTypeId::TIMESTAMP:
        return expected.id() == LogicalTypeId::TIMESTAMP_TZ || expected.id() == LogicalTypeId::TIMESTAMP_SEC ||
               expected.id() == LogicalTypeId::TIMESTAMP_MS;
    default:
        return false;
    }
}

static RestResultLayout BindRestLayout(const BigqueryQueryRestBindData &bind_data, const RestFields &fields) {
    auto positions = IndexRestFields(fields, "query result");
    RestResultLayout layout;
    layout.positions.reserve(bind_data.names.size());
    layout.types.resize(static_cast<idx_t>(fields.size()));
    for (idx_t i = 0; i < bind_data.names.size(); i++) {
        const auto &name = bind_data.names[i];
        const auto &expected = bind_data.types[i];
        auto index = FindRestField(positions, name, name, expected.ToString());
        const auto &field = fields.Get(static_cast<int>(index));
        if (bind_data.result_schema) {
            CheckRestField(bind_data.result_schema->fields(static_cast<int>(i)), field, name);
        }
        auto actual = BigqueryUtils::FieldSchemaToLogicalType(field);
        if (!bind_data.result_schema && !IsAggregateResultCompatible(expected, actual)) {
            throw InvalidInputException("BigQuery REST schema mismatch for %s: expected %s, got %s",
                                        name,
                                        expected.ToString(),
                                        actual.ToString());
        }
        layout.types[index] = std::move(actual);
        layout.positions.push_back(index);
    }
    if (!positions.empty()) {
        throw InvalidInputException("BigQuery REST schema mismatch: unexpected result column '%s'",
                                    positions.begin()->first);
    }
    return layout;
}

static unique_ptr<GlobalTableFunctionState> BigqueryQueryInitGlobal(ClientContext &context,
                                                                    TableFunctionInitInput &input) {
    // Dry run
    if (dynamic_cast<const BigqueryQueryDryRunBindData *>(input.bind_data.get())) {
        return make_uniq<BigqueryQueryDryRunGlobalState>();
    }
    // REST-only path (opt-in via use_rest_api=true)
    if (dynamic_cast<const BigqueryQueryRestBindData *>(input.bind_data.get())) {
        auto &bind_data = input.bind_data->CastNoConst<BigqueryQueryRestBindData>();

        // Execute the query (with JOB_CREATION_OPTIONAL)
        auto query_response = bind_data.bq_client->ExecuteQuery(bind_data.query,
                                                                "",
                                                                false,
                                                                bind_data.query_parameters,
                                                                /*optional_job_creation=*/true,
                                                                bind_data.timeout_ms);

        if (!query_response.has_job_complete() || !query_response.job_complete().value()) {
            throw InternalException(
                "BigQuery query execution returned an incomplete response after completion polling.");
        }

        auto gstate = make_uniq<BigqueryQueryInlineGlobalState>();
        gstate->types = bind_data.types;
        RestResultLayout layout;
        auto add_page = [&](auto &response) {
            if (response.has_schema()) {
                layout = BindRestLayout(bind_data, response.schema().fields());
            }
            if (response.rows().empty()) {
                return;
            }
            if (layout.positions.empty()) {
                throw InvalidInputException("BigQuery REST result rows were returned without a result schema");
            }
            gstate->total_rows += response.rows_size();
            gstate->pages.push_back({std::move(*response.mutable_rows()), layout});
        };
        add_page(query_response);

        // Paginate if there are more results
        string page_token = query_response.page_token();
        if (!page_token.empty()) {
            if (!query_response.has_job_reference()) {
                throw InvalidInputException("BigQuery REST result has a page token without a job reference");
            }
            const auto &job_ref = query_response.job_reference();
            while (!page_token.empty()) {
                auto next_page = bind_data.bq_client->GetQueryResults(job_ref, page_token);
                add_page(next_page);
                page_token = next_page.page_token();
            }
        }

        return std::move(gstate);
    }
    auto &bind_data = input.bind_data->CastNoConst<BigqueryScanBindData>();

    auto query_response = bind_data.bq_client->ExecuteQuery(bind_data.query,
                                                            "",
                                                            false,
                                                            bind_data.query_parameters,
                                                            /*optional_job_creation=*/false,
                                                            bind_data.query_timeout_ms);
    auto job = bind_data.bq_client->GetJobByReference(query_response.job_reference());

    if (job.status().has_error_result()) {
        const auto &error = job.status().error_result();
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
        throw BinderException(error.message());
    }

    auto destination_table = job.configuration().query().destination_table();
    auto table_ref =
        BigqueryTableRef(destination_table.project_id(), destination_table.dataset_id(), destination_table.table_id());
    bind_data.table_ref = table_ref;
    return BigqueryScanFunction::BigqueryScanInitGlobalState(context, input);
}

static unique_ptr<LocalTableFunctionState> BigqueryQueryInitLocal(ExecutionContext &context,
                                                                  TableFunctionInitInput &input,
                                                                  GlobalTableFunctionState *global_state) {
    // Dry run
    if (dynamic_cast<const BigqueryQueryDryRunBindData *>(input.bind_data.get())) {
        return make_uniq<LocalTableFunctionState>();
    }
    // Inline results (fast path)
    if (dynamic_cast<BigqueryQueryInlineGlobalState *>(global_state)) {
        return make_uniq<LocalTableFunctionState>();
    }
    return BigqueryScanFunction::BigqueryScanInitLocalState(context, input, global_state);
}

static void BigqueryQueryExecute(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
    D_ASSERT(data.bind_data);
    const auto *base = data.bind_data.get();

    // Dry run
    if (const auto *bind_data = dynamic_cast<const BigqueryQueryDryRunBindData *>(base)) {
        auto &state = data.global_state->Cast<BigqueryQueryDryRunGlobalState>();
        if (state.finished) {
            return;
        }

        auto response = bind_data->bq_client->ExecuteQuery(bind_data->query,
                                                           "",
                                                           true,
                                                           bind_data->query_parameters,
                                                           false,
                                                           bind_data->timeout_ms);
        state.finished = true;

        output.SetChildCardinality(1);
        output.data[0].SetValue(0, Value::BIGINT(response.total_bytes_processed().value()));
        output.data[1].SetValue(0, Value::BOOLEAN(response.cache_hit().value()));
        output.data[2].SetValue(0, response.job_reference().location().value());
        output.CheckCardinality(1);
        return;
    }

    // Inline results (fast path - optional job creation)
    if (auto *gstate = dynamic_cast<BigqueryQueryInlineGlobalState *>(data.global_state.get())) {
        lock_guard<mutex> glock(gstate->lock);
        if (gstate->page_index == gstate->pages.size()) {
            return;
        }

        const auto &page = gstate->pages[gstate->page_index];
        output.Reset();
        BigqueryUtils::FillChunkFromRestRows(page.rows,
                                             gstate->page_row,
                                             STANDARD_VECTOR_SIZE,
                                             gstate->types,
                                             output,
                                             page.layout.positions,
                                             page.layout.types);
        gstate->page_row += output.size();
        gstate->rows_read += output.size();
        if (gstate->page_row == static_cast<idx_t>(page.rows.size())) {
            gstate->page_index++;
            gstate->page_row = 0;
        }
        return;
    }

    BigqueryScanFunction::BigqueryScanExecute(context, data, output);
}

static BindInfo BigqueryQueryGetBindInfo(TableFunctionGetBindInfoInput &input) {
    const auto bind_data_p = input.bind_data;
    D_ASSERT(bind_data_p);
    const auto *base = bind_data_p.get();
    BindInfo info(ScanType::EXTERNAL);

    // Dry Run
    if (dynamic_cast<const BigqueryQueryDryRunBindData *>(base)) {
        return info;
    }

    // REST path
    if (dynamic_cast<const BigqueryQueryRestBindData *>(base)) {
        return info;
    }

    const auto &bind_data = base->Cast<BigqueryScanBindData>();
    if (bind_data.bq_table_entry) {
        info.InsertOption("table", Value(bind_data.TableString()));
    }
    return info;
}

static InsertionOrderPreservingMap<string> BigqueryQueryToString(TableFunctionToStringInput &input) {
    D_ASSERT(input.bind_data);

    InsertionOrderPreservingMap<string> result;
    const auto *base = input.bind_data.get();

    // Dry Run
    if (const auto *dry_run_bind_data = dynamic_cast<const BigqueryQueryDryRunBindData *>(base)) {
        result["Query"] = dry_run_bind_data->query;
        result["Type"] = "Dry Run";
        return result;
    }

    // REST path
    if (const auto *rest_bind_data = dynamic_cast<const BigqueryQueryRestBindData *>(base)) {
        result["Query"] = rest_bind_data->query;
        result["Type"] = "REST";
        return result;
    }

    const auto &bind_data = input.bind_data->Cast<BigqueryScanBindData>();
    result["Query"] = bind_data.query;
    result["Table"] = bind_data.TableString();
    return result;
}

static unique_ptr<NodeStatistics> BigqueryQueryCardinality(ClientContext &context, const FunctionData *bind_data_p) {
    D_ASSERT(bind_data_p);
    const auto *base = bind_data_p;

    // Dry run
    if (dynamic_cast<const BigqueryQueryDryRunBindData *>(base)) {
        return make_uniq<NodeStatistics>(1, 1);
    }

    // REST path
    if (const auto *rest = dynamic_cast<const BigqueryQueryRestBindData *>(base)) {
        const idx_t n = rest->estimated_row_count;
        return make_uniq<NodeStatistics>(n, n);
    }

    const auto &bind_data = base->Cast<BigqueryScanBindData>();
    const idx_t n = bind_data.estimated_row_count;
    return make_uniq<NodeStatistics>(n, n);
}

static double BigqueryQueryProgress(ClientContext &context,
                                    const FunctionData *bind_data_p,
                                    const GlobalTableFunctionState *global_state) {
    D_ASSERT(bind_data_p);
    D_ASSERT(global_state);

    // Dry run
    if (dynamic_cast<const BigqueryQueryDryRunBindData *>(bind_data_p)) {
        return 100.0;
    }

    // Inline results
    if (const auto *inline_gs = dynamic_cast<const BigqueryQueryInlineGlobalState *>(global_state)) {
        lock_guard<mutex> glock(inline_gs->lock);
        if (inline_gs->total_rows == 0) {
            return 100.0;
        }
        return 100.0 * double(inline_gs->rows_read) / double(inline_gs->total_rows);
    }

    return global_state->Cast<BigqueryScanGlobalState>().Progress();
}

BigqueryQueryFunction::BigqueryQueryFunction()
    : TableFunction("bigquery_query",
                    {LogicalType::VARCHAR, LogicalType::VARCHAR},
                    BigqueryQueryExecute,
                    BigqueryQueryBind,
                    BigqueryQueryInitGlobal,
                    BigqueryQueryInitLocal) {
    to_string = BigqueryQueryToString;
    cardinality = BigqueryQueryCardinality;
    table_scan_progress = BigqueryQueryProgress;
    get_bind_info = BigqueryQueryGetBindInfo;

    projection_pushdown = true;
    filter_pushdown = true;
    filter_prune = true;

    GetSignature().AddArgs("args", LogicalType::ANY);
    TypedKwargs options;
    options.Add("billing_project", LogicalType::VARCHAR);
    options.Add("api_endpoint", LogicalType::VARCHAR);
    options.Add("grpc_endpoint", LogicalType::VARCHAR);
    options.Add("use_rest_api", LogicalType::BOOLEAN);
    options.Add("dry_run", LogicalType::BOOLEAN);
    options.Add("timeout_ms", LogicalType::BIGINT);
    GetSignature().AddTypedKwargs("options", std::move(options));
}

} // namespace bigquery
} // namespace duckdb
