#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/Access/InterpreterCreateQuotaQuery.h>

#include <Access/AccessControl.h>
#include <Access/Common/AccessFlags.h>
#include <Access/Quota.h>
#include <Interpreters/Context.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/removeOnClusterClauseIfNeeded.h>
#include <Parsers/Access/ASTCreateQuotaQuery.h>
#include <Parsers/Access/ASTRolesOrUsersSet.h>
#include <base/range.h>
#include <boost/range/algorithm/find_if.hpp>
#include <boost/range/algorithm/sort.hpp>
#include <boost/range/algorithm/upper_bound.hpp>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{
    void updateQuotaFromQueryImpl(
        Quota & quota,
        const ASTCreateQuotaQuery & query,
        const String & override_name,
        const std::optional<RolesOrUsersSet> & override_to_roles)
    {
        if (!override_name.empty())
            quota.setName(override_name);
        else if (!query.new_name.empty())
            quota.setName(query.new_name);
        else if (query.names.size() == 1)
            quota.setName(query.names.front());

        if (query.key_type)
        {
            quota.key_type = *query.key_type;
            /// Drop any stale prefix bits when the new key type cannot use them.
            /// Otherwise switching `KEYED BY ip_address IPV4_PREFIX_BITS 24` to
            /// `KEYED BY client_key` and back to `KEYED BY ip_address` would silently
            /// resurrect the old `24` prefix.
            if (*query.key_type != QuotaKeyType::IP_ADDRESS
                && *query.key_type != QuotaKeyType::FORWARDED_IP_ADDRESS)
            {
                quota.ipv4_prefix_bits.reset();
                quota.ipv6_prefix_bits.reset();
            }
        }

        if (query.ipv4_prefix_bits)
            quota.ipv4_prefix_bits = query.ipv4_prefix_bits;

        if (query.ipv6_prefix_bits)
            quota.ipv6_prefix_bits = query.ipv6_prefix_bits;

        /// Reject setting prefix bits on a quota whose effective key type isn't IP-based.
        /// The parser already catches this when the same query specifies `KEYED BY`,
        /// but `ALTER QUOTA q IPV4_PREFIX_BITS 16` without `KEYED BY` reaches here with
        /// the existing key type, which the parser can't see.
        if ((quota.ipv4_prefix_bits || quota.ipv6_prefix_bits)
            && quota.key_type != QuotaKeyType::IP_ADDRESS
            && quota.key_type != QuotaKeyType::FORWARDED_IP_ADDRESS)
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "IP prefix bits can only be specified for quotas KEYED BY ip_address or forwarded_ip_address");
        }

        auto & quota_all_limits = quota.all_limits;
        for (const auto & query_limits : query.all_limits)
        {
            auto duration = query_limits.duration;

            if (!query_limits.drop && duration.count() <= 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Quota interval duration must be positive, got {} seconds", duration.count());

            auto it = boost::range::find_if(quota_all_limits, [&](const Quota::Limits & x) { return x.duration == duration; });
            if (query_limits.drop)
            {
                if (it != quota_all_limits.end())
                    quota_all_limits.erase(it);
                continue;
            }

            if (it == quota_all_limits.end())
            {
                /// We keep `all_limits` sorted by duration.
                it = quota_all_limits.insert(
                    boost::range::upper_bound(
                        quota_all_limits,
                        duration,
                        [](const std::chrono::seconds & lhs, const Quota::Limits & rhs) { return lhs < rhs.duration; }),
                    Quota::Limits{});
                it->duration = duration;
            }

            auto & quota_limits = *it;
            quota_limits.randomize_interval = query_limits.randomize_interval;
            for (auto quota_type : collections::range(QuotaType::MAX))
            {
                auto quota_type_i = static_cast<size_t>(quota_type);
                quota_limits.max[quota_type_i] = query_limits.max[quota_type_i];
            }
            quota_limits.profile_events_max = query_limits.profile_events_max;
        }

        if (override_to_roles)
            quota.to_roles = *override_to_roles;
        else if (query.roles)
            quota.to_roles = *query.roles;
    }
}


BlockIO InterpreterCreateQuotaQuery::execute()
{
    const auto updated_query_ptr = removeOnClusterClauseIfNeeded(query_ptr, getContext());
    /// The query is modified in place (it is the query of this interpreter, or its own copy without `ON CLUSTER`):
    /// it is distributed `ON CLUSTER` and logged by the caller as it was executed.
    auto & query = updated_query_ptr->assumeMutableRef().as<ASTCreateQuotaQuery &>();

    auto & access_control = getContext()->getAccessControl();

    /// `CREATE QUOTA OR REPLACE` throws away an existing quota of the same name - including which roles
    /// it applies to - so it is a drop followed by a create and requires the privileges of both. `DROP
    /// QUOTA` is required whether or not the quota currently exists, mirroring `REPLACE TABLE`, so that
    /// the check does not reveal which quotas exist either.
    AccessFlags required_access = query.alter ? AccessType::ALTER_QUOTA : AccessType::CREATE_QUOTA;
    if (query.or_replace)
        required_access |= AccessType::DROP_QUOTA;

    getContext()->checkAccess(required_access);

    if (!query.cluster.empty())
    {
        query.replaceCurrentUserTag(getContext()->getUserName());
        return executeDDLQueryOnCluster(updated_query_ptr, getContext());
    }

    std::optional<RolesOrUsersSet> roles_from_query;
    if (query.roles)
    {
        roles_from_query = RolesOrUsersSet{*query.roles, access_control, getContext()->getUserID()};
        if (access_control.doesForbidSQLAccessEntitiesTargetingUsersConfig())
            roles_from_query->throwIfTargetingUsersFromUsersConfig(access_control);
    }

    IAccessStorage * storage = &access_control;
    MultipleAccessStorage::StoragePtr storage_ptr;

    if (!query.storage_name.empty())
    {
        storage_ptr = access_control.getStorageByName(query.storage_name);
        storage = storage_ptr.get();
    }

    if (query.alter)
    {
        auto update_func = [&](const AccessEntityPtr & entity, const UUID &) -> AccessEntityPtr
        {
            auto updated_quota = typeid_cast<std::shared_ptr<Quota>>(entity->clone());
            updateQuotaFromQueryImpl(*updated_quota, query, {}, roles_from_query);
            return updated_quota;
        };
        if (query.if_exists)
        {
            auto ids = storage->find<Quota>(query.names);
            /// The IDs are resolved in the requested storage, but the update goes through `AccessControl`,
            /// so a rename is checked against the names in the other storages too.
            access_control.tryUpdate(ids, update_func);
        }
        else
            access_control.update(storage->getIDs<Quota>(query.names), update_func);
    }
    else
    {
        std::vector<AccessEntityPtr> new_quotas;
        for (const String & name : query.names)
        {
            auto new_quota = std::make_shared<Quota>();
            updateQuotaFromQueryImpl(*new_quota, query, name, roles_from_query);
            new_quotas.emplace_back(std::move(new_quota));
        }

        /// With a named storage, the check for a name collision in the other storages and the insertion
        /// are done under one lock in `AccessControl`, so that no concurrent statement takes the name in between.
        if (!query.storage_name.empty())
            access_control.insertInto(query.storage_name, new_quotas, query.or_replace, !query.if_not_exists);
        else if (query.if_not_exists)
            access_control.tryInsert(new_quotas);
        else if (query.or_replace)
            access_control.insertOrReplace(new_quotas);
        else
            access_control.insert(new_quotas);
    }

    return {};
}


void InterpreterCreateQuotaQuery::updateQuotaFromQuery(Quota & quota, const ASTCreateQuotaQuery & query)
{
    updateQuotaFromQueryImpl(quota, query, {}, {});
}

void registerInterpreterCreateQuotaQuery(InterpreterFactory & factory);
void registerInterpreterCreateQuotaQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterCreateQuotaQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterCreateQuotaQuery", create_fn);
}

}
