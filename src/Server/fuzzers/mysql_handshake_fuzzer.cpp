#include <Core/MySQL/PacketEndpoint.h>
#include <Core/MySQL/PacketsConnection.h>
#include <Core/MySQL/PacketsGeneric.h>
#include <IO/NullWriteBuffer.h>
#include <IO/ReadBufferFromMemory.h>
#include <Server/fuzzers/PiecewiseReadBuffer.h>
#include <Common/Exception.h>
#include <base/unaligned.h>


/** Feeds arbitrary bytes to the packet parsers that the MySQL compatibility server runs before the user is authenticated,
  * in the order of `MySQLHandler::finishHandshake` and `MySQLHandlerSSL::finishHandshakeSSL`: the packet header,
  * an `SSLRequest` if the payload has its size, then the `HandshakeResponse` (with the limit of its size), and then
  * the `AuthSwitchResponse` packets of the authentication plugins, read with `PacketEndpoint` (packet framing and
  * sequence ids).
  *
  * The first byte of the input is the size of the pieces the bytes arrive in (0 means all at once), as with a socket.
  */

using namespace DB;
using namespace DB::MySQLProtocol;

namespace
{

/// The same as in `MySQLHandler.cpp`.
constexpr size_t PACKET_HEADER_SIZE = 4;
constexpr size_t SSL_REQUEST_PAYLOAD_SIZE = 32;
constexpr size_t MAX_HANDSHAKE_RESPONSE_PAYLOAD_SIZE = 64 * 1024;

size_t readPayloadSize(ReadBuffer & in, uint8_t & packet_sequence_id)
{
    char header[PACKET_HEADER_SIZE];
    in.readStrict(header, PACKET_HEADER_SIZE);
    packet_sequence_id = static_cast<uint8_t>(header[3]);
    return unalignedLoad<uint32_t>(header) & 0xFFFFFFu;
}

/// Returns false if the server rejects the declared size.
bool readHandshakeResponse(ReadBuffer & in, size_t payload_size)
{
    if (payload_size > MAX_HANDSHAKE_RESPONSE_PAYLOAD_SIZE)
        return false;

    std::string payload_data(payload_size, '\0');
    in.readStrict(payload_data.data(), payload_size);
    ReadBufferFromMemory payload(payload_data.data(), payload_data.size());

    ConnectionPhase::HandshakeResponse packet;
    packet.readPayloadWithUnpacked(payload);
    return true;
}

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    if (size < 1)
        return 0;

    const size_t piece_size = data[0] == 0 ? size : data[0];
    PiecewiseReadBuffer in(reinterpret_cast<const char *>(data + 1), size - 1, piece_size);

    try
    {
        uint8_t packet_sequence_id = 0;
        const size_t payload_size = readPayloadSize(in, packet_sequence_id);

        if (payload_size == SSL_REQUEST_PAYLOAD_SIZE)
        {
            /// `MySQLHandlerSSL::finishHandshakeSSL`: the `SSLRequest`, and then the `HandshakeResponse` over TLS.
            char ssl_request_payload[SSL_REQUEST_PAYLOAD_SIZE];
            in.readStrict(ssl_request_payload, SSL_REQUEST_PAYLOAD_SIZE);
            ReadBufferFromMemory ssl_request_in(ssl_request_payload, SSL_REQUEST_PAYLOAD_SIZE);
            Generic::SSLRequest ssl_request;
            ssl_request.readPayloadWithUnpacked(ssl_request_in);

            const size_t handshake_response_size = readPayloadSize(in, packet_sequence_id);
            if (packet_sequence_id != 2 || !readHandshakeResponse(in, handshake_response_size))
                return 0;
        }
        else if (!readHandshakeResponse(in, payload_size))
        {
            return 0;
        }

        /// The authentication plugins: `Native41` reads one `AuthSwitchResponse` after its `AuthSwitchRequest`,
        /// and `Sha256Password` can read another one after it has sent its public key.
        NullWriteBuffer out;
        uint8_t sequence_id = 3;
        PacketEndpoint endpoint(in, out, sequence_id);
        for (size_t i = 0; i < 2 && !in.eof(); ++i)
        {
            ConnectionPhase::AuthSwitchResponse response;
            endpoint.receivePacket(response);
            ++sequence_id;
        }
        out.finalize();
    }
    catch (const Exception &) // NOLINT(bugprone-empty-catch) Ok: a malformed packet is rejected.
    {
    }

    return 0;
}
