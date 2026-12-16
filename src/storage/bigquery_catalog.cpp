#include "duckdb.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/storage/database_size.hpp"

#include "storage/bigquery_catalog.hpp"
#include "storage/bigquery_options.hpp"
#include "storage/bigquery_schema_entry.hpp"
#include "storage/bigquery_schema_set.hpp"
#include "storage/bigquery_transaction.hpp"

namespace duckdb {
namespace bigquery {

BigqueryCatalog::BigqueryCatalog(AttachedDatabase &db_p, const BigqueryConfig &config, BigqueryOptions options_p)
    : Catalog(db_p), config(config), options(options_p), schemas(*this) {
}

BigqueryCatalog::BigqueryCatalog(AttachedDatabase &db_p, const string &dsn, BigqueryOptions options_p)
    : BigqueryCatalog(db_p, BigqueryConfig::FromDSN(dsn), options_p) {
    if (!config.HasProjectId()) {
        throw BinderException("Invalid connection string: %s", dsn);
    }
}

BigqueryCatalog::~BigqueryCatalog() {
    config.RevokeAttachment();
}

void BigqueryCatalog::Initialize(bool load_builtin) {
    // // Set the default dataset/schema
    // if (!con_details.dataset_id.empty()) {
    //     CreateSchemaInfo info;
    //     info.catalog = con_details.project_id;
    //     info.schema = con_details.dataset_id;
    //     BigqueryDatasetRef dataset_ref;
    //     dataset_ref.project_id = con_details.project_id;
    //     dataset_ref.dataset_id = con_details.dataset_id;
    //     // dataset_ref.location = BigqueryClient::DefaultBigqueryLocation();

    //     default_dataset = make_uniq<BigquerySchemaEntry>(*this, info, dataset_ref);
    // }
}

void BigqueryCatalog::OnDetach(ClientContext &) {
    config.RevokeAttachment();
}

void BigqueryCatalog::ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) {
    if (!config.dataset_id.empty()) {
        lock_guard<mutex> lock(default_dataset_lock);
        if (!default_dataset) {
            auto bq_transaction = dynamic_cast<BigqueryTransaction *>(GetCatalogTransaction(context).transaction.get());
            auto bq_client = bq_transaction->GetBigqueryClient();

            BigqueryDatasetRef dataset_ref;
            vector<CreateTableInfo> table_infos_vec;
            std::map<string, CreateTableInfo> table_infos;

            dataset_ref = bq_client->GetDataset(config.dataset_id);
            bq_client->GetTableInfosFromDataset(dataset_ref, table_infos);

            for (auto &table_info : table_infos) {
                table_infos_vec.push_back(std::move(table_info.second));
            }

            CreateSchemaInfo info;
            info.SetCatalog(Identifier(config.project_id));
            info.SetSchema(Identifier(config.dataset_id));
            default_dataset = make_uniq<BigquerySchemaEntry>(*this, info, dataset_ref, table_infos_vec);
        }
        callback(*default_dataset);
        return;
    }

    schemas.Scan(context, [&](CatalogEntry &schema) { //
        callback(schema.Cast<BigquerySchemaEntry>());
    });
}

optional_ptr<CatalogEntry> BigqueryCatalog::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
    BigqueryTransaction::CheckReadWrite(transaction.GetContext(), *this, "create schemas");
    if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
        throw BinderException("BigQuery does not support REPLACE ON CONFLICT");
    }
    return schemas.CreateSchema(transaction.GetContext(), info);
}

optional_ptr<SchemaCatalogEntry> BigqueryCatalog::LookupSchema(CatalogTransaction transaction,
                                                               const EntryLookupInfo &schema_lookup,
                                                               OnEntryNotFound if_not_found) {
    const auto &schema_name = schema_lookup.GetEntryName();
    if (schema_name == DEFAULT_SCHEMA) {
        return GetSchema(transaction, Identifier(GetDefaultDatasetID()), if_not_found);
    }

    if (IsInvalidSchema(schema_name)) {
        // return first dataset as the default
        auto first_entry = schemas.GetFirstEntry(transaction.GetContext());
        if (!first_entry) {
            if (if_not_found != OnEntryNotFound::RETURN_NULL) {
                throw BinderException("No schema found in catalog");
            }
            return nullptr;
        }
        return reinterpret_cast<SchemaCatalogEntry *>(first_entry.get());
    }

    auto schema_entry = schemas.GetEntry(transaction.GetContext(), schema_name);
    if (!schema_entry && if_not_found != OnEntryNotFound::RETURN_NULL) {
        throw BinderException("Schema with name \"%s\" not found", schema_name);
    }
    return reinterpret_cast<SchemaCatalogEntry *>(schema_entry.get());
}

void BigqueryCatalog::DropSchema(ClientContext &context, DropInfo &info) {
    BigqueryTransaction::CheckReadWrite(context, *this, "drop schemas");
    return schemas.DropEntry(context, info);
}


unique_ptr<LogicalOperator> BigqueryCatalog::BindCreateIndex(Binder &binder,
                                                             CreateStatement &stmt,
                                                             TableCatalogEntry &table,
                                                             unique_ptr<LogicalOperator> plan) {
    throw BinderException("BigQuery does not support creating indexes");
}

DatabaseSize BigqueryCatalog::GetDatabaseSize(ClientContext &context) {
    // Use the tables.list API method to list all tables in the dataset
    // for each table, get the "numBytes" property
    // Sum these up to get the total size of the dataset
    DatabaseSize size;
    size.free_blocks = 0;
    size.total_blocks = 0;
    size.used_blocks = 0;
    size.wal_size = 0;
    size.block_size = 0;
    size.bytes = 0;
    // return size;
    throw BinderException("BigQuery does not support getting database size");
}

vector<MetadataBlockInfo> BigqueryCatalog::GetMetadataInfo(ClientContext &context) {
    throw BinderException("BigQuery does not support getting metadata info");
};


bool BigqueryCatalog::InMemory() {
    return false;
};

string BigqueryCatalog::GetDBPath() {
    return config.project_id;
};

optional<Identifier> BigqueryCatalog::GetDefaultSchema() const {
    if (config.HasDatasetId()) {
        return Identifier(config.dataset_id);
    }
    return Catalog::GetDefaultSchema();
}

void BigqueryCatalog::ClearCache() {
    schemas.ClearEntries();
    {
        lock_guard<mutex> lock(default_dataset_lock);
        default_dataset.reset();
    }
}

} // namespace bigquery
} // namespace duckdb
