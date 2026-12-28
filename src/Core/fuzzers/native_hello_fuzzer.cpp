#include <Core/NativeProtocolHandshake.h>
#include <Core/Protocol.h>
#include <Core/ProtocolDefines.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <Common/Exception.h>


/** Feeds arbitrary bytes to the parsers of the native protocol handshake that the server runs before the client
  * is authenticated, in the order of `TCPHandler::runImpl`: the packet type and the `Hello` packet, then, for a client
  * in the interserver mode, the name of the cluster and the salt, and then the addendum, whose fields depend on the
  * protocol revision that the client has sent in its `Hello`.
  */

using namespace DB;

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    ReadBufferFromMemory in(data, size);

    try
    {
        UInt64 packet_type = 0;
        readVarUInt(packet_type, in);
        if (packet_type != Protocol::Client::Hello)
            return 0;

        String client_name;
        UInt64 client_version_major = 0;
        UInt64 client_version_minor = 0;
        UInt32 client_tcp_protocol_version = 0;
        String default_database;
        String user;
        String password;
        NativeProtocolHandshake::readClientHello(
            in, client_name, client_version_major, client_version_minor, client_tcp_protocol_version, default_database, user, password);

        /// The same conditions as in `TCPHandler::receiveHello`. An empty user name is substituted by the default
        /// session user, which is never the interserver marker.
        const bool is_interserver_mode = user == EncodedUserInfo::USER_INTERSERVER_MARKER && password.empty();
        if (is_interserver_mode)
        {
            if (client_tcp_protocol_version < DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V2)
                return 0;

            String cluster;
            String salt;
            NativeProtocolHandshake::readInterserverClusterNameAndSalt(in, cluster, salt);
        }

        if (client_tcp_protocol_version >= DBMS_MIN_PROTOCOL_VERSION_WITH_ADDENDUM)
        {
            String quota_key;
            String proto_send_chunked = "notchunked";
            String proto_recv_chunked = "notchunked";
            UInt32 parallel_replicas_protocol_version = 0;
            QueryPlanSerializationCapabilities query_plan_serialization_capabilities;
            NativeProtocolHandshake::readClientAddendumQuotaKey(in, client_tcp_protocol_version, quota_key);
            NativeProtocolHandshake::readClientAddendumAfterQuotaKey(
                in,
                client_tcp_protocol_version,
                proto_send_chunked,
                proto_recv_chunked,
                parallel_replicas_protocol_version,
                query_plan_serialization_capabilities);
        }
    }
    catch (const Exception &) // NOLINT(bugprone-empty-catch) Ok: a malformed packet is rejected.
    {
    }

    return 0;
}
