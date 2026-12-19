#pragma once

#include <Storages/IndicesDescription.h>
#include <Storages/ProjectionsDescription.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>

#include <mutex>
#include <vector>

namespace DB
{

/// Session-scoped store for hypothetical indexes and projections, used by EXPLAIN WHATIF
class HypotheticalObjectStore
{
public:
    bool add(const StorageID & table_id, const IndexDescription & index, bool if_not_exists);
    bool remove(const StorageID & table_id, const String & index_name, bool if_exists);

    void clear();

    struct Entry
    {
        StorageID table_id;
        IndexDescription index;
        [[nodiscard]] const String & name() const { return index.name; }
    };
    std::vector<Entry> getForTable(const StorageID & table_id) const;
    std::vector<Entry> getAll() const;

    bool addProjection(const StorageID & table_id, const ProjectionDescription & projection, bool if_not_exists);
    bool removeProjection(const StorageID & table_id, const String & projection_name, bool if_exists);

    void clearProjections();

    struct ProjectionEntry
    {
        StorageID table_id;
        ProjectionDescription projection;
        [[nodiscard]] const String & name() const { return projection.name; }
    };
    std::vector<ProjectionEntry> getProjectionsForTable(const StorageID & table_id) const;
    std::vector<ProjectionEntry> getAllProjections() const;

private:
    /// erases the entries whose table the catalog no longer has, such as a dropped or detached table; under `mutex`
    void forgetObjectsOfGoneTables() const;

    mutable std::mutex mutex;
    mutable std::vector<Entry> entries;
    mutable std::vector<ProjectionEntry> projection_entries;
};

}
