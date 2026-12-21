#pragma once

#include <Core/QueryPlanSerializationCapabilities.h>
#include <base/types.h>


namespace DB
{

class ReadBuffer;

/** The parts of the native protocol handshake that a server reads from a client before the client is authenticated.
  * They are separated from `TCPHandler` so that they can be parsed without a connection, a session or a context.
  * The functions write each field into its output argument as soon as it is read, like `TCPHandler` did before,
  * so that the fields read before an exception keep their values.
  */
namespace NativeProtocolHandshake
{

/// Maximum size of a string field during the Hello handshake.
/// Applied before authentication to prevent unauthenticated clients
/// from consuming excessive memory. See #52501.
inline constexpr size_t MAX_STRING_SIZE = 64 * 1024;

/// The size of the salt of the interserver mode.
inline constexpr size_t MAX_INTERSERVER_SALT_SIZE = 32;

/// The client `Hello` packet after its packet type. `default_database` is assigned only if the client has sent a non-empty one.
void readClientHello(
    ReadBuffer & in,
    String & client_name,
    UInt64 & client_version_major,
    UInt64 & client_version_minor,
    UInt32 & client_tcp_protocol_version,
    String & default_database,
    String & user,
    String & password);

/// What a client in the interserver mode sends right after its `Hello` packet.
void readInterserverClusterNameAndSalt(ReadBuffer & in, String & cluster, String & salt);

/// The addendum, which a client sends after it has received the `Hello` packet of the server. Its fields depend on the
/// protocol revision of the client. It is read in two parts because the server applies the quota key before reading the rest.
void readClientAddendumQuotaKey(ReadBuffer & in, UInt32 client_tcp_protocol_version, String & quota_key);
void readClientAddendumAfterQuotaKey(
    ReadBuffer & in,
    UInt32 client_tcp_protocol_version,
    String & proto_send_chunked,
    String & proto_recv_chunked,
    UInt32 & parallel_replicas_protocol_version,
    QueryPlanSerializationCapabilities & query_plan_serialization_capabilities);

}

}
