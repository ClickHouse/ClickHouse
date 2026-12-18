#include <Core/NativeProtocolHandshake.h>

#include <Core/ProtocolDefines.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>


namespace DB::NativeProtocolHandshake
{

void readClientHello(
    ReadBuffer & in,
    String & client_name,
    UInt64 & client_version_major,
    UInt64 & client_version_minor,
    UInt32 & client_tcp_protocol_version,
    String & default_database,
    String & user,
    String & password)
{
    String default_db;

    readStringBinary(client_name, in, MAX_STRING_SIZE);
    readVarUInt(client_version_major, in);
    readVarUInt(client_version_minor, in);
    // NOTE For backward compatibility of the protocol, client cannot send its version_patch.
    readVarUInt(client_tcp_protocol_version, in);
    readStringBinary(default_db, in, MAX_STRING_SIZE);
    if (!default_db.empty())
        default_database = default_db;
    readStringBinary(user, in, MAX_STRING_SIZE);
    readStringBinary(password, in, MAX_STRING_SIZE);
}

void readInterserverClusterNameAndSalt(ReadBuffer & in, String & cluster, String & salt)
{
    readStringBinary(cluster, in, MAX_STRING_SIZE);
    readStringBinary(salt, in, MAX_INTERSERVER_SALT_SIZE);
}

void readClientAddendumQuotaKey(ReadBuffer & in, UInt32 client_tcp_protocol_version, String & quota_key)
{
    if (client_tcp_protocol_version >= DBMS_MIN_PROTOCOL_VERSION_WITH_QUOTA_KEY)
        readStringBinary(quota_key, in, MAX_STRING_SIZE);
}

void readClientAddendumAfterQuotaKey(
    ReadBuffer & in,
    UInt32 client_tcp_protocol_version,
    String & proto_send_chunked,
    String & proto_recv_chunked,
    UInt32 & parallel_replicas_protocol_version,
    QueryPlanSerializationCapabilities & query_plan_serialization_capabilities)
{
    if (client_tcp_protocol_version >= DBMS_MIN_PROTOCOL_VERSION_WITH_CHUNKED_PACKETS)
    {
        readStringBinary(proto_send_chunked, in, MAX_STRING_SIZE);
        readStringBinary(proto_recv_chunked, in, MAX_STRING_SIZE);
    }

    if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_VERSIONED_PARALLEL_REPLICAS_PROTOCOL)
        readVarUInt(parallel_replicas_protocol_version, in);

    if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION_RANGE)
    {
        readVarUInt(query_plan_serialization_capabilities.min_version, in);
        readVarUInt(query_plan_serialization_capabilities.max_version, in);
        readVarUInt(query_plan_serialization_capabilities.formats, in);
    }
}

}
