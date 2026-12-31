#pragma once

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/transaction/transaction.hpp"

namespace duckdb {
struct DropInfo;

namespace bigquery {
class BigquerySchemaEntry;
class BigqueryTransaction;


class BigqueryCatalogSet {
public:
    explicit BigqueryCatalogSet(Catalog &catalog);
    virtual ~BigqueryCatalogSet() = default;

    virtual optional_ptr<CatalogEntry> CreateEntry(BigqueryTransaction &transaction, shared_ptr<CatalogEntry> entry);
    virtual void DropEntry(ClientContext &context, DropInfo &info);
    virtual void ClearEntries();

    void Scan(ClientContext &context, const std::function<void(CatalogEntry &)> &callback);
    optional_ptr<CatalogEntry> GetEntry(ClientContext &context, const string &name);
    optional_ptr<CatalogEntry> GetFirstEntry(ClientContext &context);

protected:
    virtual void LoadEntries(ClientContext &context, BigqueryTransaction &transaction) = 0;
    virtual bool SupportReload() const {
        return false;
    }
    virtual bool NeedsReload(const CatalogEntry &) const {
        return false;
    }
    virtual optional_ptr<CatalogEntry> ReloadEntry(ClientContext &context,
                                                   BigqueryTransaction &transaction,
                                                   const string &name);
    void EraseEntryInternal(const string &name, bool stale_only = false);

    Catalog &catalog;

private:
    void TryLoadEntries(ClientContext &context, BigqueryTransaction &transaction);

    atomic<bool> is_loaded = false;
    mutex entry_lock;
    mutex load_lock;
    case_insensitive_map_t<shared_ptr<CatalogEntry>> entries;
};


class BigqueryInSchemaSet : public BigqueryCatalogSet {
public:
    explicit BigqueryInSchemaSet(BigquerySchemaEntry &schema);
    ~BigqueryInSchemaSet() override = default;

    optional_ptr<CatalogEntry> CreateEntry(BigqueryTransaction &transaction, shared_ptr<CatalogEntry> entry) override;

protected:
    BigquerySchemaEntry &schema;
};

} // namespace bigquery
} // namespace duckdb
