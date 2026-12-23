#pragma once

#include <functional>
#include <map>
#include <mutex>
#include <Access/EnabledRoles.h>
#include <Common/ExpireAfterAccessCache.h>
#include <Common/UnorderedSetWithMemoryTracking.h>


namespace DB
{
class AccessControl;
struct Role;
using RolePtr = std::shared_ptr<const Role>;

class RoleCache
{
public:
    explicit RoleCache(const AccessControl & access_control_, int expiration_time_seconds);
    ~RoleCache();

    std::shared_ptr<const EnabledRoles> getEnabledRoles(
        const std::vector<UUID> & current_roles,
        const std::vector<UUID> & current_roles_with_admin_option);

    std::shared_ptr<const EnabledRoles> getEnabledRoles(
        boost::container::flat_set<UUID> current_roles,
        boost::container::flat_set<UUID> current_roles_with_admin_option);

private:
    void ensureSubscribed() TSA_REQUIRES(mutex);
    void collectEnabledRolesIfNeeded(EnabledRoles::Notifications & notifications);
    static void collectEnabledRoles(
        EnabledRoles & enabled_roles,
        const std::function<RolePtr(const UUID &)> & get_role_function,
        UnorderedSetWithMemoryTracking<UUID> & referenced,
        EnabledRoles::Notifications & notifications);
    RolePtr getRole(const UUID & role_id) TSA_REQUIRES(mutex);
    void roleChanged(const UUID & role_id, const RolePtr & changed_role) TSA_REQUIRES(mutex);
    void roleRemoved(const UUID & role_id) TSA_REQUIRES(mutex);

    const AccessControl & access_control;
    scope_guard subscription;
    bool subscribed TSA_GUARDED_BY(mutex) = false;

    /// Set while applying a batch of changes; the recalculation is coalesced to once per notification batch.
    bool need_collect_enabled_roles TSA_GUARDED_BY(mutex) = false;

    ExpireAfterAccessCache<UUID, RolePtr> TSA_GUARDED_BY(mutex) cache;

    std::map<EnabledRoles::Params, std::weak_ptr<EnabledRoles>> TSA_GUARDED_BY(mutex) enabled_roles_by_params;

    /// Keeps the recently used `EnabledRoles` alive until they aren't used for `expiration_time_seconds`.
    /// `enabled_roles_by_params` holds only weak pointers, and some callers take only the `EnabledRolesInfo` and drop
    /// the `EnabledRoles` at once (e.g. `AccessControl::getAuthenticationQuota`, which runs on every login attempt,
    /// and `Context::setUser`). Without this, each of those calls would compute the enabled roles again under `mutex`,
    /// unless a `ContextAccess` holds the same set.
    ExpireAfterAccessCache<EnabledRoles::Params, std::shared_ptr<EnabledRoles>> TSA_GUARDED_BY(mutex) recently_used_enabled_roles;

    /// Roles that take part in some enabled set: a change to a role outside this set needs no recalculation.
    UnorderedSetWithMemoryTracking<UUID> TSA_GUARDED_BY(mutex) referenced_roles;

    mutable std::mutex mutex;
};

}
