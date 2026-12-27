#include <Storages/System/StorageSystemKeeperCluster.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include "config.h"

#if USE_NURAFT

#include <Coordination/KeeperDispatcher.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>

namespace DB
{

ColumnsDescription StorageSystemKeeperCluster::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"server_id", make_intrusive<DataTypeInt32>(), "Raft server id of this cluster member."},
        {"host", make_intrusive<DataTypeString>(), "Host parsed from the endpoint (prefix before the last colon)."},
        {"endpoint", make_intrusive<DataTypeString>(), "Raw Raft endpoint as configured (host:port)."},
        {"is_observer", DataTypeFactory::instance().get("Bool"), "True if this member is a non-voting observer."},
        {"priority", make_intrusive<DataTypeInt32>(), "Raft priority of this member; higher values are preferred during leader election."},
        {"is_leader", DataTypeFactory::instance().get("Bool"), "True if this member is the current Raft leader."},
        {"is_self", DataTypeFactory::instance().get("Bool"), "True if this row describes the local Keeper node."},
        {"last_log_index", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "Highest log index in the local Raft log store on this node. Populated only on the row matching the current node (is_self = true), NULL for other rows."},
    };
}

namespace
{

String extractHost(const String & endpoint)
{
    auto pos = endpoint.rfind(':');
    if (pos == String::npos)
        return endpoint;
    return endpoint.substr(0, pos);
}

}

void StorageSystemKeeperCluster::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    auto dispatcher = context->tryGetKeeperDispatcher();
    if (!dispatcher)
        return;

    auto members = dispatcher->getClusterMembersInfo();
    for (const auto & m : members)
    {
        size_t i = 0;
        res_columns[i]->insert(m.server_id);
        ++i;
        res_columns[i]->insert(extractHost(m.endpoint));
        ++i;
        res_columns[i]->insert(m.endpoint);
        ++i;
        res_columns[i]->insert(static_cast<UInt8>(m.is_observer));
        ++i;
        res_columns[i]->insert(m.priority);
        ++i;
        res_columns[i]->insert(static_cast<UInt8>(m.is_leader));
        ++i;
        res_columns[i]->insert(static_cast<UInt8>(m.is_self));
        ++i;
        if (m.last_log_index.has_value())
        {
            res_columns[i]->insert(*m.last_log_index);
            ++i;
        }
        else
        {
            res_columns[i]->insertDefault();
            ++i;
        }
    }
}

}


/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemKeeperCluster) }

#endif
