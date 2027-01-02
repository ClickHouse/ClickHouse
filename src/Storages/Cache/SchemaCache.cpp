#include <Storages/Cache/SchemaCache.h>
#include <DataTypes/DataTypeFactory.h>
#include <Common/ProfileEvents.h>
#include <ctime>

namespace ProfileEvents
{
    extern const Event SchemaInferenceCacheHits;
    extern const Event SchemaInferenceCacheSchemaHits;
    extern const Event SchemaInferenceCacheNumRowsHits;
    extern const Event SchemaInferenceCacheMisses;
    extern const Event SchemaInferenceCacheSchemaMisses;
    extern const Event SchemaInferenceCacheNumRowsMisses;
    extern const Event SchemaInferenceCacheEvictions;
    extern const Event SchemaInferenceCacheInvalidations;
}

namespace DB
{

SchemaCache::SchemaCache(size_t max_elements_) : max_elements(max_elements_)
{
}

void SchemaCache::addColumns(const Key & key, const ColumnsDescription & columns)
{
    std::lock_guard lock(mutex);
    addUnlocked(key, columns, std::nullopt);
}


void SchemaCache::addManyColumns(const Keys & keys, const ColumnsDescription & columns)
{
    std::lock_guard lock(mutex);
    for (const auto & key : keys)
        addUnlocked(key, columns, std::nullopt);
}

void SchemaCache::addNumRows(const DB::SchemaCache::Key & key, size_t num_rows, std::optional<UInt128> num_rows_column_names_hash)
{
    std::lock_guard lock(mutex);
    addUnlocked(key, std::nullopt, num_rows, num_rows_column_names_hash);
}

void SchemaCache::addUnlocked(const Key & key, const std::optional<ColumnsDescription> & columns, std::optional<size_t> num_rows, std::optional<UInt128> num_rows_column_names_hash)
{
    /// Update columns/num_rows with new values if this key is already in cache.
    if (auto it = data.find(key); it != data.end())
    {
        if (columns)
            it->second.schema_info.columns = columns;
        if (num_rows)
        {
            it->second.schema_info.num_rows = num_rows;
            it->second.schema_info.num_rows_column_names_hash = num_rows_column_names_hash;
        }
        return;
    }

    time_t now = std::time(nullptr);
    auto it = queue.insert(queue.end(), key);
    data[key] = {SchemaInfo{columns, num_rows, now, num_rows_column_names_hash}, it};
    checkOverflow();
}

void SchemaCache::checkOverflow()
{
    if (queue.size() <= max_elements)
        return;

    auto key = queue.front();
    data.erase(key);
    queue.pop_front();
    ProfileEvents::increment(ProfileEvents::SchemaInferenceCacheEvictions);
}

/// An inferred `DateTime`/`DateTime64` without an explicit time zone latches the effective time zone of
/// the session that inferred it: `DateLUT::instance` resolves `session_timezone` of the current query at
/// the moment the type object is constructed, and the cache stores the type objects themselves. A session
/// with another `session_timezone` served such a schema would parse the values in its own zone but format
/// and compute them in the inferring session's zone. The type name of an implicit zone is just `DateTime`,
/// so re-creating the type from its name binds it to the zone of the session that is reading the cache.
/// A type with an explicit zone re-creates to the same type. The key stays free of the time zone, so all
/// sessions keep sharing one entry per source, and the cached number of rows is served to all of them.
static ColumnsDescription rebindImplicitTimeZones(const ColumnsDescription & columns)
{
    bool has_time_zone_dependent_type = false;
    for (const auto & column : columns)
    {
        if (column.type->getName().contains("DateTime"))
        {
            has_time_zone_dependent_type = true;
            break;
        }
    }

    if (!has_time_zone_dependent_type)
        return columns;

    ColumnsDescription result;
    for (const auto & column : columns)
    {
        ColumnDescription rebound = column;
        if (rebound.type->getName().contains("DateTime"))
            rebound.type = DataTypeFactory::instance().get(rebound.type->getName());
        result.add(std::move(rebound));
    }
    return result;
}

std::optional<ColumnsDescription> SchemaCache::tryGetColumns(const DB::SchemaCache::Key & key, DB::SchemaCache::LastModificationTimeGetter get_last_mod_time)
{
    auto schema_info = tryGetImpl(key, std::move(get_last_mod_time));
    if (!schema_info)
        return std::nullopt;

    if (!schema_info->columns)
    {
        ProfileEvents::increment(ProfileEvents::SchemaInferenceCacheSchemaMisses);
        return std::nullopt;
    }

    ProfileEvents::increment(ProfileEvents::SchemaInferenceCacheSchemaHits);
    return rebindImplicitTimeZones(*schema_info->columns);
}

std::optional<size_t> SchemaCache::tryGetNumRows(
    const DB::SchemaCache::Key & key, DB::SchemaCache::LastModificationTimeGetter get_last_mod_time, std::optional<UInt128> num_rows_column_names_hash)
{
    auto schema_info = tryGetImpl(key, std::move(get_last_mod_time));
    if (!schema_info)
        return std::nullopt;

    if (!schema_info->num_rows || schema_info->num_rows_column_names_hash != num_rows_column_names_hash)
    {
        ProfileEvents::increment(ProfileEvents::SchemaInferenceCacheNumRowsMisses);
        return std::nullopt;
    }

    ProfileEvents::increment(ProfileEvents::SchemaInferenceCacheNumRowsHits);
    return schema_info->num_rows;
}

std::optional<SchemaCache::SchemaInfo> SchemaCache::tryGetImpl(const Key & key, LastModificationTimeGetter get_last_mod_time)
{
    {
        std::lock_guard lock(mutex);
        auto it = data.find(key);
        if (it == data.end())
        {
            ProfileEvents::increment(ProfileEvents::SchemaInferenceCacheMisses);
            return std::nullopt;
        }

        ProfileEvents::increment(ProfileEvents::SchemaInferenceCacheHits);

        if (!get_last_mod_time)
        {
            /// Move key to the end of queue.
            queue.splice(queue.end(), queue, it->second.iterator);
            return it->second.schema_info;
        }
    }

    /// It's important to call get_last_mod_time only if we have key in cache,
    /// because this function can do some heavy operations.
    /// It can be a request to a remote source, so it is called without the lock.
    auto last_mod_time = get_last_mod_time();
    /// If get_last_mod_time function was provided but it returned nullopt, it means that
    /// it failed to get last modification time, so we cannot safely use value from cache.
    if (!last_mod_time)
        return std::nullopt;

    std::lock_guard lock(mutex);
    auto it = data.find(key);
    if (it == data.end())
        return std::nullopt;

    auto & schema_info = it->second.schema_info;
    auto & queue_iterator = it->second.iterator;
    if (*last_mod_time >= schema_info.registration_time)
    {
        /// Object was modified after it was added in cache.
        /// So, stored value is no more valid and we should remove it.
        ProfileEvents::increment(ProfileEvents::SchemaInferenceCacheInvalidations);
        queue.erase(queue_iterator);
        data.erase(key);
        return std::nullopt;
    }

    /// Move key to the end of queue.
    queue.splice(queue.end(), queue, queue_iterator);
    return schema_info;
}

void SchemaCache::clear()
{
    std::lock_guard lock(mutex);
    data.clear();
    queue.clear();
}

std::unordered_map<SchemaCache::Key, SchemaCache::SchemaInfo, SchemaCache::KeyHash> SchemaCache::getAll()
{
    std::lock_guard lock(mutex);
    std::unordered_map<Key, SchemaCache::SchemaInfo, SchemaCache::KeyHash> result;
    for (const auto & [key, value] : data)
        result[key] = value.schema_info;

    return result;
}

}
