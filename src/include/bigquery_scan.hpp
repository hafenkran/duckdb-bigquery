#pragma once

#include "duckdb.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/function/table/arrow.hpp"

#include "bigquery_client.hpp"
#include "bigquery_utils.hpp"
#include "storage/bigquery_catalog.hpp"

#include <atomic>
#include <memory>
#include <optional>

namespace duckdb {
namespace bigquery {

struct BigqueryScanBindData : public ArrowScanFunctionData {
    BigqueryScanBindData() : ArrowScanFunctionData(nullptr) {
    }

    BigqueryScanBindData(const BigqueryScanBindData &) = delete;
    BigqueryScanBindData &operator=(const BigqueryScanBindData &) = delete;

    BigqueryTableRef table_ref;
    string query;
    vector<Value> query_parameters;
    std::optional<int> query_timeout_ms;
    string filter_condition;

    BigqueryConfig bq_config;
    shared_ptr<BigqueryClient> bq_client;
    optional_ptr<BigqueryCatalog> bq_catalog;
    optional_ptr<BigqueryTableEntry> bq_table_entry;
    bool scan_through_attachment = false;

    vector<string> names;
    vector<LogicalType> mapped_bq_types;

    idx_t estimated_row_count = 1;
    bool requires_cast = false;

    bool RequiresQueryExec() const {
        return !query.empty();
    }

    string ParentString() const {
        return BigqueryUtils::FormatParentString(table_ref.project_id);
    }

    string TableString() const {
        return BigqueryUtils::FormatTableStringSimple(table_ref.project_id, table_ref.dataset_id, table_ref.table_id);
    }
};

struct BigqueryScanGlobalState : public ArrowScanGlobalState {
    mutable mutex lock;
    atomic<idx_t> position = 0;
    atomic<idx_t> next_batch_index = 0;
};

struct BigqueryScanLocalState : public ArrowScanLocalState {
    BigqueryScanLocalState(unique_ptr<ArrowArrayWrapper> current_chunk, ClientContext &context)
        : ArrowScanLocalState(std::move(current_chunk), context) {
    }

    unique_ptr<ArrowArrayStreamWrapper> stream;
    DataChunk tmp_bq_chunk;
};

struct BigqueryScanFunction : public TableFunction {
    explicit BigqueryScanFunction(bool with_project_or_catalog = false);

    static unique_ptr<FunctionData> BigqueryScanBind(ClientContext &context,
                                                     TableFunctionBindInput &input,
                                                     vector<LogicalType> &return_types,
                                                     vector<Identifier> &names);
    static unique_ptr<GlobalTableFunctionState> BigqueryScanInitGlobalState(ClientContext &context,
                                                                            TableFunctionInitInput &input);
    static unique_ptr<LocalTableFunctionState> BigqueryScanInitLocalState(ExecutionContext &context,
                                                                          TableFunctionInitInput &input,
                                                                          GlobalTableFunctionState *global_state_p);
    static void BigqueryScanExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output);
};

} // namespace bigquery
} // namespace duckdb
