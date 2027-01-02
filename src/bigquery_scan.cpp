#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb.hpp"
#include "duckdb/common/arrow/arrow.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"

#include "bigquery_arrow_reader.hpp"
#include "bigquery_client.hpp"
#include "bigquery_scan.hpp"
#include "bigquery_settings.hpp"
#include "bigquery_sql.hpp"
#include "bigquery_utils.hpp"
#include "storage/bigquery_table_entry.hpp"
#include "storage/bigquery_transaction.hpp"

namespace duckdb {

namespace bigquery {

static optional_ptr<BigqueryCatalog> ResolveScanProject(ClientContext &context,
                                                        const Value &project_value,
                                                        BigqueryTableRef &table_ref) {
    auto project_or_catalog = project_value.IsNull() ? string() : project_value.GetValue<string>();
    if (project_or_catalog.empty()) {
        throw BinderException("bigquery_scan: project_or_catalog must not be empty or NULL");
    }

    optional_ptr<BigqueryCatalog> catalog;
    auto database = DatabaseManager::Get(context).GetDatabase(context, Identifier(project_or_catalog));
    if (database) {
        auto &attached_catalog = database->GetCatalog();
        if (attached_catalog.GetCatalogType() != "bigquery") {
            throw BinderException("bigquery_scan: '%s' is not an attached BigQuery database", project_or_catalog);
        }
        catalog = &attached_catalog.Cast<BigqueryCatalog>();
    }
    auto project = catalog ? catalog->GetProjectID() : project_or_catalog;
    if (!table_ref.project_id.empty() && table_ref.project_id != project) {
        throw BinderException("bigquery_scan: table project '%s' does not match project '%s' resolved from '%s'",
                              table_ref.project_id,
                              project,
                              project_or_catalog);
    }
    table_ref.project_id = std::move(project);
    return catalog;
}

unique_ptr<FunctionData> BigqueryScanFunction::BigqueryScanBind(ClientContext &context,
                                                                TableFunctionBindInput &input,
                                                                vector<LogicalType> &return_types,
                                                                vector<Identifier> &names) {
    if (input.inputs.empty() || input.inputs.back().IsNull()) {
        throw BinderException("bigquery_scan: table name must be provided");
    }

    auto table_string = input.inputs.back().GetValue<string>();
    auto table_ref = BigqueryUtils::ParseTableString(table_string);
    optional_ptr<BigqueryCatalog> catalog;
    if (input.inputs.size() == 2) {
        if (table_ref.HasDatasetId() && !table_ref.HasTableId() && table_string.find_first_of(":/") == string::npos) {
            table_ref = BigqueryUtils::ParseDatasetTableString(table_string);
        }
        catalog = ResolveScanProject(context, input.inputs.front(), table_ref);
    }
    if (!table_ref.HasDatasetId() || !table_ref.HasTableId()) {
        throw BinderException("Invalid table string: %s", table_string);
    }

    if (catalog &&
        (input.named_parameters.contains("billing_project") || input.named_parameters.contains("api_endpoint") ||
         input.named_parameters.contains("grpc_endpoint"))) {
        throw BinderException("bigquery_scan: billing_project, api_endpoint and grpc_endpoint are only supported "
                              "when scanning a BigQuery project directly");
    }

    Value filter_pushdown;
    if (context.TryGetCurrentSetting("bq_experimental_filter_pushdown", filter_pushdown)) {
        input.table_function.filter_pushdown = BooleanValue::Get(filter_pushdown);
    }

    auto bind_data = make_uniq<BigqueryScanBindData>();
    bind_data->table_ref = table_ref;
    auto params = BigQueryCommonParameters::ParseFromNamedParameters(input.named_parameters);
    bind_data->filter_condition = params.filter;
    if (catalog) {
        bind_data->bq_config = catalog->config;
        bind_data->bq_client = BigqueryTransaction::Get(context, *catalog).GetBigqueryClient();
        bind_data->scan_through_attachment = true;
    } else {
        bind_data->bq_config = BigqueryConfig(table_ref.project_id)
                                   .SetDatasetId(table_ref.dataset_id)
                                   .SetBillingProjectId(params.billing_project)
                                   .SetApiEndpoint(params.api_endpoint)
                                   .SetGrpcEndpoint(params.grpc_endpoint);
        bind_data->bq_client = make_shared_ptr<BigqueryClient>(context, bind_data->bq_config);
    }

    ColumnList columns;
    vector<unique_ptr<Constraint>> constraints;
    bind_data->bq_client->GetTableInfo(table_ref.dataset_id, table_ref.table_id, columns, constraints);

    BigqueryUtils::GetArrowResultColumns(context, columns, names, return_types);
    bind_data->names = BigqueryUtils::ToStrings(names);
    bind_data->all_types = return_types;

    return std::move(bind_data);
}

static void CheckArrowGeographyMetadata(const LogicalType &expected, const arrow::Field &field, const string &path) {
    const auto &metadata = field.metadata();
    if (!metadata) {
        return;
    }
    const auto extension = metadata->Get("ARROW:extension:name").ValueOr("");
    const auto sql_type = metadata->Get("sqlType").ValueOr("");
    // Untagged UTF-8 is also used for WKT by endpoints that omit type annotations.
    if (sql_type.empty() && !StringUtil::StartsWith(extension, "google:sqlType:")) {
        return;
    }
    const bool geography = extension == "google:sqlType:geography" || sql_type == "GEOGRAPHY";
    const bool expected_geography = BigqueryUtils::IsGeographyType(expected);
    if (geography != expected_geography) {
        throw InvalidInputException("BigQuery schema mismatch for %s: expected %s, got %s",
                                    path,
                                    expected_geography ? "GEOGRAPHY" : "VARCHAR",
                                    geography ? "GEOGRAPHY" : "VARCHAR");
    }
}

static void CheckArrowType(const LogicalType &expected,
                           const LogicalType &actual,
                           const arrow::Field &field,
                           const string &path) {
    if (expected.id() != actual.id()) {
        throw InvalidInputException("BigQuery schema mismatch for %s: expected %s, got %s",
                                    path,
                                    expected.ToString(),
                                    actual.ToString());
    }
    switch (expected.id()) {
    case LogicalTypeId::VARCHAR:
        CheckArrowGeographyMetadata(expected, field, path);
        break;
    case LogicalTypeId::DECIMAL:
        if (DecimalType::GetWidth(expected) != DecimalType::GetWidth(actual) ||
            DecimalType::GetScale(expected) != DecimalType::GetScale(actual)) {
            throw InvalidInputException("BigQuery schema mismatch for %s: expected %s, got %s",
                                        path,
                                        expected.ToString(),
                                        actual.ToString());
        }
        break;
    case LogicalTypeId::LIST:
        if (field.type()->num_fields() != 1) {
            throw InvalidInputException("BigQuery schema mismatch for %s: invalid Arrow list layout", path);
        }
        CheckArrowType(ListType::GetChildType(expected),
                       ListType::GetChildType(actual),
                       *field.type()->field(0),
                       path + "[]");
        break;
    case LogicalTypeId::STRUCT: {
        const auto &expected_fields = StructType::GetChildTypes(expected);
        const auto &actual_fields = StructType::GetChildTypes(actual);
        if (NumericCast<idx_t>(field.type()->num_fields()) != actual_fields.size()) {
            throw InvalidInputException("BigQuery schema mismatch for %s: invalid Arrow struct layout", path);
        }
        identifier_map_t<idx_t> actual_positions;
        for (idx_t i = 0; i < actual_fields.size(); i++) {
            if (!actual_positions.emplace(actual_fields[i].first, i).second) {
                throw InvalidInputException("BigQuery schema mismatch for %s.%s: ambiguous Arrow field",
                                            path,
                                            actual_fields[i].first.GetIdentifierName());
            }
        }
        for (const auto &child : expected_fields) {
            auto match = actual_positions.find(child.first);
            auto child_path = path + "." + child.first.GetIdentifierName();
            if (match == actual_positions.end()) {
                throw InvalidInputException("BigQuery schema mismatch for %s: expected %s, got no matching field",
                                            child_path,
                                            child.second.ToString());
            }
            const auto index = match->second;
            CheckArrowType(child.second,
                           actual_fields[index].second,
                           *field.type()->field(NumericCast<int>(index)),
                           child_path);
            actual_positions.erase(match);
        }
        if (!actual_positions.empty()) {
            throw InvalidInputException("BigQuery schema mismatch for %s: expected %s, got %s",
                                        path,
                                        expected.ToString(),
                                        actual.ToString());
        }
        break;
    }
    default:
        break;
    }
}

static void BindArrowOutput(ClientContext &context,
                            const TableFunctionInitInput &input,
                            const BigqueryScanBindData &bind_data,
                            const arrow::Schema &session_schema,
                            BigqueryScanGlobalState &state) {
    ArrowSchemaWrapper schema;
    state.factory->GetSchema(schema.arrow_schema);
    case_insensitive_map_t<idx_t> field_positions;
    for (idx_t index = 0; index < static_cast<idx_t>(schema.arrow_schema.n_children); index++) {
        const auto &field = *schema.arrow_schema.children[index];
        auto inserted = field_positions.emplace(field.name, index);
        if (!inserted.second) {
            inserted.first->second = DConstants::INVALID_INDEX;
        }
    }

    vector<column_t> physical_columns;
    physical_columns.reserve(input.column_ids.size());
    for (column_t column : input.column_ids) {
        if (column == COLUMN_IDENTIFIER_ROW_ID || column == COLUMN_IDENTIFIER_EMPTY) {
            physical_columns.push_back(COLUMN_IDENTIFIER_ROW_ID);
            continue;
        }
        const auto &name = bind_data.names[column];
        // Map logical DuckDB types to their physical BigQuery Arrow representation.
        // For GEOMETRY this produces VARCHAR alias GEOGRAPHY, so read-time cast can
        // convert WKT payloads back to native GEOMETRY.
        const auto expected = BigqueryUtils::CastToBigqueryType(bind_data.all_types[column]);
        auto path = bind_data.TableString() + "." + name;
        auto found = field_positions.find(name);
        if (found == field_positions.end()) {
            throw InvalidInputException("BigQuery schema mismatch for %s: expected %s, got no matching field",
                                        path,
                                        expected.ToString());
        }
        auto physical_index = found->second;
        if (physical_index == DConstants::INVALID_INDEX) {
            throw InvalidInputException("BigQuery schema mismatch for %s: expected %s, got ambiguous Arrow fields",
                                        path,
                                        expected.ToString());
        }
        if (!state.arrow_table.GetColumns().count(physical_index)) {
            auto &field = *schema.arrow_schema.children[physical_index];
            shared_ptr<ArrowType> arrow_type;
            try {
                arrow_type = ArrowType::GetArrowLogicalType(context, field);
                arrow_type->ThrowIfInvalid();
            } catch (const Exception &) {
                throw InvalidInputException(
                    "BigQuery schema mismatch for %s: expected %s, got unsupported Arrow format %s",
                    path,
                    expected.ToString(),
                    field.format);
            }
            state.arrow_table.AddColumn(physical_index, std::move(arrow_type), name);
        }
        CheckArrowType(expected,
                       state.arrow_table.GetTypes()[physical_index],
                       *session_schema.field(NumericCast<int>(physical_index)),
                       path);
        physical_columns.push_back(physical_index);
    }

    const auto output_count = input.projection_ids.empty() ? physical_columns.size() : input.projection_ids.size();
    state.output_columns.reserve(output_count);
    state.scanned_types.reserve(output_count);
    for (idx_t i = 0; i < output_count; i++) {
        const auto projected = input.projection_ids.empty() ? i : input.projection_ids[i];
        const auto physical_index = physical_columns[projected];
        state.output_columns.push_back(physical_index);
        if (physical_index == COLUMN_IDENTIFIER_ROW_ID) {
            state.scanned_types.push_back(LogicalType::BIGINT);
            continue;
        }
        const auto &actual = state.arrow_table.GetTypes()[physical_index];
        state.scanned_types.push_back(actual);
        state.requires_cast |= actual != bind_data.all_types[input.column_ids[projected]];
    }
}

static void CheckCatalogSchemaAfterReadSessionError(const BigqueryScanBindData &bind_data) {
    auto &table = bind_data.bq_table_entry->Cast<BigqueryTableEntry>();
    try {
        ColumnList current_columns(true);
        vector<unique_ptr<Constraint>> constraints;
        const auto &cached_columns = table.GetColumns();
        if (!bind_data.bq_client->TryGetTableInfo(bind_data.table_ref.dataset_id,
                                                  bind_data.table_ref.table_id,
                                                  current_columns,
                                                  constraints) ||
            current_columns.GetColumnNames() != cached_columns.GetColumnNames() ||
            current_columns.GetColumnTypes() != cached_columns.GetColumnTypes()) {
            table.MarkSchemaStale();
        }
    } catch (const InterruptException &) {
        throw;
    } catch (const Exception &) {
        // Preserve the ReadSession error if the metadata check also fails.
    }
}

unique_ptr<GlobalTableFunctionState> BigqueryScanFunction::BigqueryScanInitGlobalState(ClientContext &context,
                                                                                       TableFunctionInitInput &input) {
    const auto &bind_data = input.bind_data->Cast<BigqueryScanBindData>();

    vector<string> selected_fields;
    selected_fields.reserve(input.column_ids.size());
    for (auto col_id : input.column_ids) {
        if (col_id == COLUMN_IDENTIFIER_ROW_ID || col_id == COLUMN_IDENTIFIER_EMPTY) {
            continue;
        }
        selected_fields.emplace_back(bind_data.names[col_id]);
    }

    string filter_string = bind_data.filter_condition;
    if (input.filters && input.filters->HasFilters()) {
        auto pushed_filters = BigquerySQL::TransformFilters(*input.filters, [&](idx_t filter_idx) -> string {
            if (filter_idx >= input.column_ids.size()) {
                throw InternalException("BigQuery filter column index out of range");
            }
            column_t logical_col = input.column_ids[filter_idx];
            if (logical_col == COLUMN_IDENTIFIER_ROW_ID || logical_col == COLUMN_IDENTIFIER_EMPTY) {
                throw InvalidInputException("ROWID cannot be referenced in a WHERE clause for BigQuery tables");
            }
            if (static_cast<idx_t>(logical_col) >= bind_data.names.size()) {
                throw InternalException("BigQuery logical filter column index out of range");
            }
            return bind_data.names[logical_col];
        });
        if (!pushed_filters.empty()) {
            filter_string = filter_string.empty() ? std::move(pushed_filters)
                                                  : "(" + filter_string + ") AND (" + pushed_filters + ")";
        }
    }

    idx_t max_read_streams = BigquerySettings::GetMaxReadStreams(context);
    shared_ptr<BigqueryArrowReader> bq_arrow_reader;
    try {
        bq_arrow_reader = bind_data.bq_client->CreateArrowReader(bind_data.table_ref,
                                                                 max_read_streams,
                                                                 selected_fields,
                                                                 filter_string);
    } catch (const BigqueryReadSessionException &error) {
        if (bind_data.bq_table_entry && (error.status_code == google::cloud::StatusCode::kInvalidArgument ||
                                         error.status_code == google::cloud::StatusCode::kNotFound)) {
            CheckCatalogSchemaAfterReadSessionError(bind_data);
        }
        throw;
    }

    auto gstate = make_uniq<BigqueryScanGlobalState>();
    gstate->factory = make_shared_ptr<BigqueryStreamFactory>(bq_arrow_reader);
    const idx_t requested_read_streams = MaxValue<idx_t>(1, max_read_streams);
    const idx_t actual_read_streams = MaxValue<idx_t>(1, bq_arrow_reader->GetStreamCount());
    gstate->max_threads = MinValue<idx_t>(requested_read_streams, actual_read_streams);
    gstate->estimated_row_count = MaxValue<int64_t>(0, bq_arrow_reader->GetEstimatedRowCount());

    try {
        BindArrowOutput(context, input, bind_data, *bq_arrow_reader->GetSchema(), *gstate);
    } catch (const InvalidInputException &) {
        if (bind_data.bq_table_entry) {
            bind_data.bq_table_entry->Cast<BigqueryTableEntry>().MarkSchemaStale();
        }
        throw;
    }

    return std::move(gstate);
}

static bool BigqueryScanNextChunk(BigqueryScanLocalState &state, BigqueryScanGlobalState &global_state) {
    if (!state.stream) {
        return false;
    }
    state.Reset();

    auto current_chunk = state.stream->GetNextChunk();
    while (current_chunk->arrow_array.length == 0 && current_chunk->arrow_array.release) {
        current_chunk = state.stream->GetNextChunk();
    }
    state.chunk = std::move(current_chunk);

    if (!state.chunk->arrow_array.release) {
        return false;
    }
    state.batch_index = global_state.next_batch_index.fetch_add(1) + 1;
    return true;
}

unique_ptr<LocalTableFunctionState> BigqueryScanFunction::BigqueryScanInitLocalState(
    ExecutionContext &context,
    TableFunctionInitInput &input,
    GlobalTableFunctionState *global_state_p) {
    auto &client_context = context.client;
    auto &global_state = global_state_p->Cast<BigqueryScanGlobalState>();

    auto current_chunk = make_uniq<ArrowArrayWrapper>();
    auto result = make_uniq<BigqueryScanLocalState>(std::move(current_chunk), client_context);
    result->column_ids = global_state.output_columns;
    if (global_state.requires_cast) {
        result->all_columns.Initialize(client_context, global_state.scanned_types);
    }
    ArrowStreamParameters parameters{};
    result->stream = global_state.factory->ProduceStream(parameters);
    if (!BigqueryScanNextChunk(*result, global_state)) {
        return nullptr;
    }

    return std::move(result);
}

void BigqueryScanFunction::BigqueryScanExecute(ClientContext &ctx, TableFunctionInput &data_p, DataChunk &output) {
    if (!data_p.local_state) {
        return;
    }

    auto &state = data_p.local_state->Cast<BigqueryScanLocalState>();
    auto &gstate = data_p.global_state->Cast<BigqueryScanGlobalState>();
    if (state.chunk_offset >= static_cast<idx_t>(state.chunk->arrow_array.length) &&
        !BigqueryScanNextChunk(state, gstate)) {
        return;
    }

    auto output_size =
        MinValue<idx_t>(STANDARD_VECTOR_SIZE, NumericCast<idx_t>(state.chunk->arrow_array.length) - state.chunk_offset);
    auto &decoded = gstate.requires_cast ? state.all_columns : output;
    if (gstate.requires_cast) {
        decoded.Reset();
    }
    decoded.SetChildCardinality(output_size);
    ArrowTableFunction::ArrowToDuckDB(state, gstate.arrow_table.GetColumns(), decoded, false, COLUMN_IDENTIFIER_ROW_ID);

    auto row_start = gstate.position.fetch_add(output_size);
    if (gstate.requires_cast) {
        output.SetChildCardinality(output_size);
    }
    for (idx_t i = 0; i < output.ColumnCount(); i++) {
        auto &target = output.data[i];
        if (state.column_ids[i] == COLUMN_IDENTIFIER_ROW_ID) {
            if (target.GetType().id() == LogicalTypeId::BIGINT) {
                target.Sequence(NumericCast<int64_t>(row_start), 1, output_size);
            } else {
                target.Reference(Value(target.GetType()), count_t(output_size));
            }
        } else if (gstate.requires_cast) {
            auto &source = decoded.data[i];
            if (source.GetType() == target.GetType()) {
                target.Reference(source);
            } else {
                VectorOperations::Cast(ctx, source, target, output_size);
            }
        }
    }
    output.CheckCardinality(output_size);
    output.Verify();
    state.chunk_offset += output_size;
}

static InsertionOrderPreservingMap<string> BigqueryScanToString(TableFunctionToStringInput &input) {
    D_ASSERT(input.bind_data);

    InsertionOrderPreservingMap<string> result;
    auto &bind_data = input.bind_data->Cast<BigqueryScanBindData>();
    result["Table"] = bind_data.TableString();
    return result;
}

static BindInfo BigqueryScanGetBindInfo(TableFunctionGetBindInfoInput &input) {
    const auto bind_data_p = input.bind_data;
    auto &bind_data = bind_data_p->Cast<BigqueryScanBindData>();
    BindInfo info(ScanType::EXTERNAL);
    if (bind_data.bq_table_entry) {
        info.InsertOption("table", Value(bind_data.TableString()));
    }
    return info;
}

static optional_ptr<TableCatalogEntry> BigqueryScanGetTableEntry(optional_ptr<const FunctionData> bind_data_p) {
    const auto &bind_data = bind_data_p->Cast<BigqueryScanBindData>();
    return bind_data.bq_table_entry ? &bind_data.bq_table_entry->Cast<BigqueryTableEntry>() : nullptr;
}

static unique_ptr<NodeStatistics> BigqueryScanCardinality(ClientContext &, const FunctionData *bind_data_p) {
    auto &bind_data = bind_data_p->Cast<BigqueryScanBindData>();
    return make_uniq<NodeStatistics>(bind_data.estimated_row_count);
}

static OperatorPartitionData BigqueryScanGetPartitionData(ClientContext &, TableFunctionGetPartitionInput &input) {
    if (input.partition_info.RequiresPartitionColumns()) {
        throw InternalException("BigqueryScanFunction::GetPartitionData: partition columns not supported");
    }
    auto &state = input.local_state->Cast<BigqueryScanLocalState>();
    return OperatorPartitionData(state.batch_index);
}

double BigqueryScanGlobalState::Progress() const {
    if (estimated_row_count == 0) {
        return 0.0;
    }
    return MinValue<double>(100.0, 100.0 * double(position) / double(estimated_row_count));
}

static double BigqueryScanProgress(ClientContext &,
                                   const FunctionData *,
                                   const GlobalTableFunctionState *global_state) {
    return global_state->Cast<BigqueryScanGlobalState>().Progress();
}

BigqueryScanFunction::BigqueryScanFunction(bool with_project_or_catalog)
    : TableFunction("bigquery_scan",
                    with_project_or_catalog ? vector<LogicalType>{LogicalType::VARCHAR, LogicalType::VARCHAR}
                                            : vector<LogicalType>{LogicalType::VARCHAR},
                    BigqueryScanFunction::BigqueryScanExecute,
                    BigqueryScanFunction::BigqueryScanBind,
                    BigqueryScanFunction::BigqueryScanInitGlobalState,
                    BigqueryScanFunction::BigqueryScanInitLocalState) {
    projection_pushdown = true;
    filter_pushdown = true;
    filter_prune = true;

    to_string = BigqueryScanToString;
    cardinality = BigqueryScanCardinality;
    table_scan_progress = BigqueryScanProgress;
    get_partition_data = BigqueryScanGetPartitionData;
    get_bind_info = BigqueryScanGetBindInfo;
    get_table_entry = BigqueryScanGetTableEntry;

    TypedKwargs options;
    options.Add("billing_project", LogicalType::VARCHAR);
    options.Add("api_endpoint", LogicalType::VARCHAR);
    options.Add("grpc_endpoint", LogicalType::VARCHAR);
    options.Add("filter", LogicalType::VARCHAR);
    GetSignature().AddTypedKwargs("options", std::move(options));
}

} // namespace bigquery
} // namespace duckdb
