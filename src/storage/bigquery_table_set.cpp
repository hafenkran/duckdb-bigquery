#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"

#include "bigquery_client.hpp"
#include "bigquery_settings.hpp"
#include "bigquery_sql.hpp"
#include "bigquery_utils.hpp"
#include "storage/bigquery_schema_entry.hpp"
#include "storage/bigquery_table_set.hpp"
#include "storage/bigquery_transaction.hpp"


namespace duckdb {
namespace bigquery {

BigqueryTableSet::BigqueryTableSet(BigquerySchemaEntry &schema) : BigqueryInSchemaSet(schema) {
}

optional_ptr<CatalogEntry> BigqueryTableSet::CreateTable(ClientContext &context, BoundCreateTableInfo &info) {
    BigqueryTransaction::CheckReadWrite(context, catalog, "create tables");
    auto &transaction = BigqueryTransaction::Get(context, catalog);
    auto &bq_catalog = dynamic_cast<BigqueryCatalog &>(catalog);
    auto bqclient = transaction.GetBigqueryClient();
    auto &create_table_info = info.Base();

    BigqueryTableRef table_ref;
    table_ref.project_id = bq_catalog.GetProjectID();
    table_ref.dataset_id = schema.name.GetIdentifierName();
    table_ref.table_id = create_table_info.GetQualifiedName().Name().GetIdentifierName();

    bqclient->CreateTable(create_table_info, table_ref);
    return RefreshTable(context, table_ref.table_id);
}

optional_ptr<CatalogEntry> BigqueryTableSet::RefreshTable(ClientContext &context, const string &table_name) {
    auto &transaction = BigqueryTransaction::Get(context, catalog);
    auto table_info = GetTableInfo(context, schema, table_name);
    auto table_entry = make_shared_ptr<BigqueryTableEntry>(catalog, schema, *table_info);
    return CreateEntry(transaction, std::move(table_entry));
}

unique_ptr<BigqueryTableInfo> BigqueryTableSet::GetTableInfo(ClientContext &context,
                                                             BigquerySchemaEntry &schema,
                                                             const string &table_name) {
    auto &catalog = schema.ParentCatalog();
    auto &transaction = BigqueryTransaction::Get(context, catalog);
    auto bqclient = transaction.GetBigqueryClient();

    auto project_id = dynamic_cast<BigqueryCatalog &>(catalog).GetProjectID();
    auto dataset_id = schema.name.GetIdentifierName();

    auto info = make_uniq<BigqueryTableInfo>(project_id, schema.name.GetIdentifierName(), table_name);
    bqclient->GetTableInfo(dataset_id, table_name, info->create_info->columns, info->create_info->constraints);
    return info;
}

void BigqueryTableSet::AlterTable(ClientContext &context, AlterTableInfo &info) {
    BigqueryTransaction::CheckReadWrite(context, catalog, "alter tables");
    auto &transaction = BigqueryTransaction::Get(context, catalog);
    auto &bq_catalog = dynamic_cast<BigqueryCatalog &>(catalog);
    auto bqclient = transaction.GetBigqueryClient();

    auto query = BigquerySQL::AlterTableInfoToSQL(bq_catalog.GetProjectID(), info);
    bqclient->ExecuteQuery(query);
    ClearEntries();
}

void BigqueryTableSet::LoadEntries(ClientContext &, BigqueryTransaction &transaction) {
    auto bqclient = transaction.GetBigqueryClient();

    if (BigquerySettings::ExperimentalFetchCatalogFromInformationSchema()) {
        auto &prefetched_table_infos = schema.GetTableInfos();
        if (prefetched_table_infos.has_value()) {
            for (auto &table_info : prefetched_table_infos.value()) {
                auto table_entry = make_shared_ptr<BigqueryTableEntry>(catalog, schema, table_info);
                CreateEntry(transaction, std::move(table_entry));
            }
        } else {
            std::map<string, CreateTableInfo> table_infos;
            bqclient->GetTableInfosFromDataset(schema.GetBigqueryDatasetRef(), table_infos);

            for (auto &table_info : table_infos) {
                auto table_entry = make_shared_ptr<BigqueryTableEntry>(catalog, schema, table_info.second);
                CreateEntry(transaction, std::move(table_entry));
            }
        }
    } else {
        unique_ptr<BigqueryTableInfo> info;
        vector<unique_ptr<BigqueryTableInfo>> table_infos;

        vector<BigqueryTableRef> table_refs = bqclient->GetTables(schema.name.GetIdentifierName());
        for (auto &table_ref : table_refs) {
            info = make_uniq<BigqueryTableInfo>(table_ref);
            bqclient->GetTableInfo(table_ref.dataset_id,
                                   table_ref.table_id,
                                   info->create_info->columns,
                                   info->create_info->constraints);
            auto table_entry = make_shared_ptr<BigqueryTableEntry>(catalog, schema, *info);
            CreateEntry(transaction, std::move(table_entry));
        }
    }
}

bool BigqueryTableSet::NeedsReload(const CatalogEntry &entry) const {
    return entry.Cast<BigqueryTableEntry>().SchemaIsStale();
}

optional_ptr<CatalogEntry> BigqueryTableSet::ReloadEntry(ClientContext &,
                                                         BigqueryTransaction &transaction,
                                                         const string &table_name) {
    auto bqclient = transaction.GetBigqueryClient();
    auto project_id = dynamic_cast<BigqueryCatalog &>(catalog).GetProjectID();
    auto table_info = make_uniq<BigqueryTableInfo>(project_id, schema.name.GetIdentifierName(), table_name);
    if (!bqclient->TryGetTableInfo(schema.name.GetIdentifierName(),
                                   table_name,
                                   table_info->create_info->columns,
                                   table_info->create_info->constraints)) {
        EraseEntryInternal(table_name, /*stale_only=*/true);
        return nullptr;
    }
    auto table_entry = make_shared_ptr<BigqueryTableEntry>(catalog, schema, *table_info);
    return CreateEntry(transaction, std::move(table_entry));
}

void BigqueryTableSet::ClearEntries() {
    schema.GetTableInfos().reset();
    BigqueryCatalogSet::ClearEntries();
}

} // namespace bigquery
} // namespace duckdb
