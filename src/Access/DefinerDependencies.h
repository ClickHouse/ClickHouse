#pragma once

#include <Core/UUID.h>
#include <Interpreters/StorageID.h>

#include <boost/noncopyable.hpp>

#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace DB
{

class DefinerHolds;

/// This class manages dependencies between definers and the objects (views and other engines that
/// support the DEFINER SQL SECURITY clause) they define. It maintains a global mapping from definer
/// names to the set of objects they define, so that a definer cannot be dropped while still in use.
class DefinerDependencies
{
public:
    /// Get the global instance
    static DefinerDependencies & instance();

    /// Add a dependency of an object on a definer. An object has exactly one definer, so
    /// re-registering an object moves it to `definer` and releases the one it had before.
    void addDependency(const String & definer, const StorageID & object_id);

    /// Remove all dependencies for a specific object (when it is dropped)
    void removeDependencies(const StorageID & object_id);

    /// Removes the dependency of an object whose construction failed. No object was made, so its definer is not released.
    void cancelDependency(const UUID & object_uuid);

    /// An object that is not tracked here refers to `definer`, so a statement that holds it does not collect it.
    void addUntrackedDependency(const String & definer);

    /// Get the UUIDs of all objects defined by a specific definer
    std::vector<UUID> getObjectsForDefiner(const String & definer) const;

    /// Check if a definer has any dependencies
    bool hasDependencies(const String & definer) const;

    /// Replaces the definers of all SQL-defined HTTP handlers (handler name -> definer), releasing the unused ones.
    void setHandlerDefiners(const std::unordered_map<String, String> & handler_to_definer);

    /// Adds a definer of a handler, keeping its other ones, until the next `setHandlerDefiners`.
    void addHandlerDefiner(const String & handler, const String & definer);

    /// The names of the SQL-defined HTTP handlers defined by a specific definer.
    std::vector<String> getHandlersForDefiner(const String & definer) const;

private:
    friend class DefinerHolds;

    DefinerDependencies() = default;

    /// Releases `object_uuid` from its definer, collecting an auto-created `<user>:definer`
    /// account that no object references any more. Call with `mutex` held.
    void unregisterObject(const UUID & object_uuid, bool release_definer = true);

    /// Removes an auto-created `<user>:definer` account that no table or handler references. Call with `mutex` held.
    /// While a statement holds it, its last holder decides.
    void releaseDefinerIfUnusedLocked(const String & definer);

    std::unordered_map<String, std::unordered_set<UUID>> definer_to_objects;

    std::unordered_map<UUID, String> object_to_definer;

    std::unordered_map<String, std::unordered_set<String>> definer_to_handlers;

    struct HeldClone
    {
        size_t holders = 0;
        /// Collect it when the last holder releases it, unless something refers to it.
        bool collect = false;
        /// An object that is not registered here may refer to it.
        bool keep = false;
    };
    std::unordered_map<String, HeldClone> held;

    mutable std::mutex mutex;

    /// Global instance
    static std::unique_ptr<DefinerDependencies> global_instance;
    static std::once_flag instance_flag;
};

/// The `<user>:definer` clones a running statement uses. A held clone is not collected; its last holder collects it
/// if a holder created it or its last object went away meanwhile, no holder kept it, and nothing refers to it.
class DefinerHolds : private boost::noncopyable
{
public:
    DefinerHolds() = default;
    ~DefinerHolds();

    /// Call before the statement reads or stores the clone. Names of other users are ignored.
    void hold(const String & definer);

    /// The statement is about to store the held clone `definer`, which does not exist.
    void created(const String & definer);

    /// The statement makes objects that are not registered when it ends, so it never collects the clones it holds.
    void keep();

private:
    std::vector<String> definers;
    bool kept = false;
};

}
