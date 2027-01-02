#include <Interpreters/WhatIf/HypotheticalObjectStore.h>

#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

bool sameTable(const StorageID & a, const StorageID & b)
{
    return a.uuid != UUIDHelpers::Nil && a.uuid == b.uuid;
}

/// false when if_not_exists suppressed the insert, throws when the name is taken
template <typename EntryT>
bool prepareInsert(
    std::vector<EntryT> & entries, const StorageID & table_id, const String & name, bool if_not_exists, const char * kind)
{
    for (const auto & entry : entries)
    {
        if (sameTable(entry.table_id, table_id) && entry.name() == name)
        {
            if (if_not_exists)
                return false;
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Hypothetical {} '{}' already exists on {}.{}",
                kind,
                name,
                table_id.getDatabaseName(),
                table_id.getTableName());
        }
    }
    return true;
}

template <typename EntryT>
bool eraseOrThrow(
    std::vector<EntryT> & entries, const StorageID & table_id, const String & name, bool if_exists, const char * kind)
{
    auto pos = std::ranges::find_if(entries, [&](const EntryT & e) { return e.name() == name && sameTable(e.table_id, table_id); });
    if (pos == entries.end())
    {
        if (if_exists)
            return false;
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Hypothetical {} '{}' does not exist on {}.{}",
            kind,
            name,
            table_id.getDatabaseName(),
            table_id.getTableName());
    }

    entries.erase(pos);
    return true;
}

}

bool HypotheticalObjectStore::add(const StorageID & table_id, const IndexDescription & index, bool if_not_exists)
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    if (!prepareInsert(entries, table_id, index.name, if_not_exists, "index"))
        return false;
    entries.push_back({table_id, index});
    return true;
}

bool HypotheticalObjectStore::remove(const StorageID & table_id, const String & index_name, bool if_exists)
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    return eraseOrThrow(entries, table_id, index_name, if_exists, "index");
}

void HypotheticalObjectStore::clear()
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    entries.clear();
}

std::vector<HypotheticalObjectStore::Entry> HypotheticalObjectStore::getForTable(const StorageID & table_id) const
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    std::vector<Entry> result;
    for (const auto & entry : entries)
    {
        if (sameTable(entry.table_id, table_id))
            result.push_back(entry);
    }
    return result;
}

std::vector<HypotheticalObjectStore::Entry> HypotheticalObjectStore::getAll() const
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    return entries;
}

bool HypotheticalObjectStore::addProjection(const StorageID & table_id, const ProjectionDescription & projection, bool if_not_exists)
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    if (!prepareInsert(projection_entries, table_id, projection.name, if_not_exists, "projection"))
        return false;
    /// ProjectionDescription is move-only, so the caller's descriptor is cloned
    projection_entries.push_back({table_id, projection.clone()});
    return true;
}

bool HypotheticalObjectStore::removeProjection(const StorageID & table_id, const String & projection_name, bool if_exists)
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    return eraseOrThrow(projection_entries, table_id, projection_name, if_exists, "projection");
}

void HypotheticalObjectStore::clearProjections()
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    projection_entries.clear();
}

std::vector<HypotheticalObjectStore::ProjectionEntry> HypotheticalObjectStore::getProjectionsForTable(const StorageID & table_id) const
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    std::vector<ProjectionEntry> result;
    for (const auto & entry : projection_entries)
    {
        if (sameTable(entry.table_id, table_id))
            result.push_back({entry.table_id, entry.projection.clone()});
    }
    return result;
}

std::vector<HypotheticalObjectStore::ProjectionEntry> HypotheticalObjectStore::getAllProjections() const
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    std::vector<ProjectionEntry> result;
    result.reserve(projection_entries.size());
    for (const auto & entry : projection_entries)
        result.push_back({entry.table_id, entry.projection.clone()});
    return result;
}

void HypotheticalObjectStore::forgetObjectsOfGoneTables() const
{
    /// A table is found by its UUID alone, because it keeps the UUID when it is renamed. A temporary table is not
    /// in the map of UUIDs of the catalog, and it is not renamed, so `isTableExist` asks the database of temporary tables.
    const auto gone = [context = Context::getGlobalContextInstance()](const auto & entry)
    { return entry.table_id.uuid == UUIDHelpers::Nil || !DatabaseCatalog::instance().isTableExist(entry.table_id, context); };
    std::erase_if(entries, gone);
    std::erase_if(projection_entries, gone);
}

}
