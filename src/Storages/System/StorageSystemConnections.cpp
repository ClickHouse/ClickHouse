#include <Storages/System/StorageSystemConnections.h>

#include <Access/Common/AccessType.h>
#include <Access/ContextAccess.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Common/IPv6ToBinary.h>
#include <Server/ConnectionRegistry.h>


namespace DB
{

ColumnsDescription StorageSystemConnections::getColumnsDescription()
{
    auto low_cardinality_string = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());

    return ColumnsDescription
    {
        {"connection_id",          make_intrusive<DataTypeUUID>(),                                         "Unique identifier of the connection: a random UUID. It is unique across servers, for example in `clusterAllReplicas`. A TCP connection gets the identifier after authentication. An HTTP connection gets the identifier on its first query."},
        {"protocol",               low_cardinality_string,                                                   "Protocol of the connection: TCP (native protocol) or HTTP."},
        {"client_address",         DataTypeFactory::instance().get("IPv6"),                                  "IP address of the client. Behind a proxy, this is the address of the client if the server trusts the PROXY protocol or the `X-Forwarded-For` header. For HTTP, this is the address of the last request."},
        {"client_port",            make_intrusive<DataTypeUInt16>(),                                       "TCP port of the client. Behind a proxy, this is the port from the PROXY protocol or the `X-Forwarded-For` header if the server trusts them. For HTTP, this is the port of the last request."},
        {"server_port",            make_intrusive<DataTypeUInt16>(),                                       "Server port that accepted the connection."},
        {"user",                   make_intrusive<DataTypeString>(),                                       "Name of the authenticated user. For an HTTP connection, this is the user of the last request. Each request on a keep-alive connection has its own authentication. If the user is renamed, this column shows the old name until the next authentication. The access check uses the user ID, not the name."},
        {"status",                 low_cardinality_string,                                                   "Status of the connection. `active`: a query runs now. `idle`: the connection is open and waits for the next query or the next HTTP request."},
        {"query_id",               make_intrusive<DataTypeString>(),                                       "Identifier of the query that runs now. Empty if the connection is idle."},
        {"client_name",            make_intrusive<DataTypeString>(),                                       "Name of the client application. A TCP client sends this name in the handshake. For HTTP, this is the `User-Agent` header of the last request."},
        {"client_version_major",   make_intrusive<DataTypeUInt64>(),                                       "Major version of the client from the TCP handshake. 0 for HTTP connections."},
        {"client_version_minor",   make_intrusive<DataTypeUInt64>(),                                       "Minor version of the client from the TCP handshake. 0 for HTTP connections."},
        {"client_version_patch",   make_intrusive<DataTypeUInt64>(),                                       "Patch version of the client from the TCP handshake. 0 for HTTP connections."},
        {"connected_time",         make_intrusive<DataTypeDateTime>(),                                     "Time when the server started to handle the socket. This time is the same for TCP and HTTP: before the handshake, the authentication, and the first query."},
        {"last_query_time",        make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime>()), "Start time of the last query on this connection. NULL if the connection did not run a query."},
    };
}


void StorageSystemConnections::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    /// The connections show the addresses and the queries of other users.
    /// Thus, a user without the `SHOW CONNECTIONS` privilege sees only the connections of this user.
    /// Compare the user IDs, not the names. A user can be renamed, and a different user can get the old name.
    const bool show_all_users = context->getAccess()->isGranted(AccessType::SHOW_CONNECTIONS);
    const std::optional<UUID> current_user_id = context->getUserID();

    for (const auto & conn : ConnectionRegistry::instance().list())
    {
        if (!show_all_users && (!current_user_id || conn.peer.user_id != current_user_id))
            continue;

        size_t i = 0;
        res_columns[i]->insert(conn.connection_id);
        ++i;
        res_columns[i]->insert(conn.info.protocol);
        ++i;
        res_columns[i]->insertData(IPv6ToBinary(conn.peer.client_address).data(), 16);
        ++i;
        res_columns[i]->insert(conn.peer.client_port);
        ++i;
        res_columns[i]->insert(conn.info.server_port);
        ++i;
        res_columns[i]->insert(conn.peer.user);
        ++i;
        res_columns[i]->insert(conn.is_active ? "active" : "idle");
        ++i;
        res_columns[i]->insert(conn.query_id);
        ++i;
        res_columns[i]->insert(conn.peer.client_name);
        ++i;
        res_columns[i]->insert(conn.info.client_version_major);
        ++i;
        res_columns[i]->insert(conn.info.client_version_minor);
        ++i;
        res_columns[i]->insert(conn.info.client_version_patch);
        ++i;
        res_columns[i]->insert(static_cast<UInt32>(conn.info.connected_time));
        ++i;
        if (conn.last_query_time != 0)
        {
            res_columns[i]->insert(static_cast<UInt32>(conn.last_query_time));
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
