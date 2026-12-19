#include <DataTypes/DataTypeUUID.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/System/StorageSystemQueryConditionCache.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Interpreters/Context.h>
#include <IO/WriteHelpers.h>

#include <shared_mutex>


namespace DB
{

ColumnsDescription StorageSystemQueryConditionCache::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"key_hash", make_intrusive<DataTypeUInt128>(), "Hash of (table_uuid, part_name, condition_hash)."},
#if defined(DEBUG_OR_SANITIZER_BUILD)
        {"table_uuid", make_intrusive<DataTypeUUID>(), "The table UUID. (debug and sanitizer builds only)"},
        {"part_name", make_intrusive<DataTypeString>(), "The part name. (debug and sanitizer builds only)"},
        {"condition", make_intrusive<DataTypeString>(), "The hashed filter condition. (debug and sanitizer builds only)"},
        {"condition_hash", make_intrusive<DataTypeUInt64>(), "The hash of the filter condition. (debug and sanitizer builds only)"},
#endif
        {"entry_size", make_intrusive<DataTypeUInt64>(), "The size of the entry in bytes."},
        {"matching_marks", make_intrusive<DataTypeString>(), "Matching marks."}
    };
}

StorageSystemQueryConditionCache::StorageSystemQueryConditionCache(const StorageID & table_id)
    : IStorageSystemOneBlock(table_id, getColumnsDescription())
{
}

void StorageSystemQueryConditionCache::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    QueryConditionCachePtr query_condition_cache = context->getQueryConditionCache();

    if (!query_condition_cache)
        return;

    std::vector<QueryConditionCache::Cache::KeyMapped> content = query_condition_cache->dump();

    auto to_string = [](const auto & values)
    {
        String str;
        for (auto val : values)
            str += std::to_string(val);
        return str;
    };

    for (const auto & [key, entry] : content)
    {
        ssize_t i = -1;
        ++i;
        res_columns[i]->insert(key);
#if defined(DEBUG_OR_SANITIZER_BUILD)
        ++i;
        res_columns[i]->insert(entry->table_id);
        ++i;
        res_columns[i]->insert(entry->part_name);
        ++i;
        res_columns[i]->insert(entry->condition);
        ++i;
        res_columns[i]->insert(entry->condition_hash);
#endif
        ++i;
        res_columns[i]->insert(QueryConditionCache::EntryWeight()(*entry));

        std::shared_lock lock(entry->mutex);
        ++i;
        res_columns[i]->insert(to_string(entry->matching_marks));
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemQueryConditionCache) }
