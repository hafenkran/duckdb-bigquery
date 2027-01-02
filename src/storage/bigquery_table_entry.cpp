#include "duckdb.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/table_storage_info.hpp"

#include "bigquery_scan.hpp"
#include "storage/bigquery_catalog.hpp"
#include "storage/bigquery_schema_entry.hpp"
#include "storage/bigquery_table_entry.hpp"
#include "storage/bigquery_transaction.hpp"

namespace duckdb {
namespace bigquery {

BigqueryTableEntry::BigqueryTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTableInfo &info)
    : TableCatalogEntry(catalog, schema, info), columns(info.columns.Copy()) {
}

BigqueryTableEntry::BigqueryTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, BigqueryTableInfo &info)
    : TableCatalogEntry(catalog, schema, *info.create_info), columns(info.create_info->columns.Copy()) {
}

unique_ptr<BaseStatistics> BigqueryTableEntry::GetStatistics(ClientContext &context, column_t column_id) {
    return nullptr;
}

TableFunction BigqueryTableEntry::GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data) {
    auto &bigquery_catalog = catalog.Cast<BigqueryCatalog>();
    auto &bigquery_transaction = BigqueryTransaction::Get(context, bigquery_catalog);

    auto result = make_uniq<BigqueryScanBindData>();
    result->table_ref =
        BigqueryTableRef(bigquery_catalog.GetProjectID(), schema.name.GetIdentifierName(), name.GetIdentifierName());
    result->bq_client = bigquery_transaction.GetBigqueryClient();
    result->bq_table_entry = bigquery_transaction.GetEntryReference(*this);
    result->bq_config = bigquery_catalog.config;

    if (columns.empty()) {
        throw BinderException("BigQuery table has no columns");
    }
    result->names = columns.GetColumnNames();
    result->all_types = columns.GetColumnTypes();
    bind_data = std::move(result);

    auto function = BigqueryScanFunction();
    Value filter_pushdown;
    if (context.TryGetCurrentSetting("bq_experimental_filter_pushdown", filter_pushdown)) {
        function.filter_pushdown = BooleanValue::Get(filter_pushdown);
    }
    return function;
}

TableStorageInfo BigqueryTableEntry::GetStorageInfo(ClientContext &context) {
    TableStorageInfo result;
    result.cardinality = 100000; // TODO
    result.index_info = vector<IndexInfo>();
    return result;
}

void BigqueryTableEntry::BindUpdateConstraints(Binder &binder,
                                               LogicalGet &get,
                                               LogicalProjection &proj,
                                               LogicalUpdate &update,
                                               ClientContext &context) {
    // nothing todo
}

} // namespace bigquery
} // namespace duckdb
