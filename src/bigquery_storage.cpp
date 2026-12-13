#include "duckdb/main/attached_database.hpp"
#include "duckdb.hpp"

#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/transaction/transaction_manager.hpp"

#include "bigquery_client.hpp"
#include "bigquery_storage.hpp"
#include "storage/bigquery_catalog.hpp"
#include "storage/bigquery_options.hpp"
#include "storage/bigquery_transaction.hpp"

#include <iostream>

namespace duckdb {
namespace bigquery {


static unique_ptr<Catalog> BigqueryAttach(optional_ptr<StorageExtensionInfo> storage_info,
                                          ClientContext &context,
                                          AttachedDatabase &db,
                                          const string &name,
                                          AttachInfo &info,
                                          AttachOptions &attach_options) {
    if (!Settings::Get<EnableExternalAccessSetting>(context)) {
        throw PermissionException("Attaching BigQuery databases is disabled through configuration");
    }

    auto allow_option = attach_options.options.find("allow_with_external_access_disabled");
    bool allow_with_external_access_disabled = false;
    if (allow_option != attach_options.options.end()) {
        if (allow_option->second.IsNull()) {
            throw BinderException("ALLOW_WITH_EXTERNAL_ACCESS_DISABLED requires a Boolean value");
        }
        allow_with_external_access_disabled =
            BooleanValue::Get(allow_option->second.DefaultCastAs(LogicalType::BOOLEAN));
    }
    if (allow_with_external_access_disabled && Settings::Get<LockConfigurationSetting>(context)) {
        throw PermissionException("ALLOW_WITH_EXTERNAL_ACCESS_DISABLED must be set before lock_configuration");
    }

    BigqueryOptions options;
    options.access_mode = attach_options.access_mode;
    auto catalog = duckdb::make_uniq<BigqueryCatalog>(db, info.path, options);
    auto secret_option = attach_options.options.find("secret");
    if (secret_option != attach_options.options.end()) {
        auto secret_name = secret_option->second.ToString();
        if (secret_name.empty()) {
            throw BinderException("The SECRET option of ATTACH ... (TYPE bigquery) must not be empty");
        }
        catalog->config.SetSecretName(secret_name);
    }
    if (allow_with_external_access_disabled) {
        BigqueryClient::AuthorizeAttachment(context, catalog->config);
    }
    BigqueryClient client(context, catalog->config);
    client.ValidateAuthentication();
    return catalog;
}


static unique_ptr<TransactionManager> BigqueryCreateTransactionManager(optional_ptr<StorageExtensionInfo> storage_info,
                                                                       AttachedDatabase &db,
                                                                       Catalog &catalog) {
    auto &bigquery_catalog = catalog.Cast<BigqueryCatalog>();
    return make_uniq<BigqueryTransactionManager>(db, bigquery_catalog);
}

BigqueryStorageExtension::BigqueryStorageExtension() {
    attach = BigqueryAttach;
    create_transaction_manager = BigqueryCreateTransactionManager;
}


} // namespace bigquery
} // namespace duckdb
