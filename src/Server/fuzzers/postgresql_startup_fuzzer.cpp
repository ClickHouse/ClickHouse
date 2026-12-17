#include <Core/PostgreSQLProtocol.h>
#include <IO/ReadHelpers.h>
#include <Server/fuzzers/PiecewiseReadBuffer.h>
#include <Common/Exception.h>


/** Feeds arbitrary bytes to the message parsers that the PostgreSQL compatibility server runs before the user is
  * authenticated, in the order of `PostgreSQLHandler::startup`: the header of the first message, a second one after
  * an `SSLRequest` or a `GSSENCRequest` (the TLS handshake itself is not run), then a `CancelRequest` or the
  * `StartupMessage` (with the limit of its size), and then the messages of one authentication method:
  * a `PasswordMessage` for `CleartextPasswordAuth`, or the `SASLInitialResponse` and the `SASLResponse` of
  * `ScrambleSHA256Auth` with the parsing of their SCRAM attributes.
  *
  * The first byte of the input is the size of the pieces the bytes arrive in (0 means all at once), as with a socket.
  * The second byte chooses the authentication method.
  */

using namespace DB;
using namespace DB::PostgreSQLProtocol;
using namespace DB::PostgreSQLProtocol::Messaging;

namespace
{

/// The same as `establishSecureConnection` in `PostgreSQLHandler.cpp`.
bool readFirstMessageHeader(ReadBuffer & in, Int32 & payload_size, Int32 & info)
{
    readBinaryBigEndian(payload_size, in);
    if (payload_size < 8)
        return false;
    readBinaryBigEndian(info, in);
    return true;
}

/// The same as `ScrambleSHA256Auth::expectPasswordMessage`.
bool receivePasswordMessageType(MessageTransport & transport)
{
    return transport.receiveMessageType() == FrontMessageType::PASSWORD_MESSAGE;
}

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    if (size < 2)
        return 0;

    const size_t piece_size = data[0] == 0 ? size : data[0];
    const bool use_scram = data[1] & 1;
    PiecewiseReadBuffer in(reinterpret_cast<const char *>(data + 2), size - 2, piece_size);
    /// Nothing is sent: the server's answers do not depend on the bytes the client sends before authentication.
    MessageTransport transport(&in, nullptr);

    try
    {
        Int32 payload_size = 0;
        Int32 info = 0;
        if (!readFirstMessageHeader(in, payload_size, info))
            return 0;

        const auto type = static_cast<FrontMessageType>(info);
        if ((type == FrontMessageType::SSL_REQUEST || type == FrontMessageType::GSSENC_REQUEST)
            && !readFirstMessageHeader(in, payload_size, info))
            return 0;

        if (static_cast<FrontMessageType>(info) == FrontMessageType::CANCEL_REQUEST)
        {
            /// `PostgreSQLHandler::cancelRequest`.
            transport.receiveWithPayloadSize<CancelRequest>(8);
            return 0;
        }

        /// `PostgreSQLHandler::receiveStartupMessage`.
        if (payload_size < 9 || payload_size > max_unauthenticated_message_size)
            return 0;
        auto startup_message = transport.receiveWithPayloadSize<StartupMessage>(payload_size - 8);
        (void)startup_message->parameters.find("client_encoding");

        if (!receivePasswordMessageType(transport))
            return 0;

        if (!use_scram)
        {
            /// `CleartextPasswordAuth::authenticate`.
            transport.receive<PasswordMessage>();
            return 0;
        }

        /// `ScrambleSHA256Auth::authenticate`.
        auto initial_response = transport.receive<SASLInitialResponse>();
        (void)PGAuthentication::parseScramAttribute(initial_response->sasl_mechanism, "r=");
        (void)PGAuthentication::parseScramAttribute(initial_response->sasl_mechanism, "n=");

        if (!receivePasswordMessageType(transport))
            return 0;

        auto response = transport.receive<SASLResponse>();
        (void)PGAuthentication::parseScramAttribute(response->sasl_mechanism, "p=");
        const size_t proof_position = PGAuthentication::findScramAttributePosition(response->sasl_mechanism, "p=");
        (void)response->sasl_mechanism.substr(0, proof_position - 3);
    }
    catch (const Exception &) // NOLINT(bugprone-empty-catch) Ok: a malformed message is rejected.
    {
    }

    return 0;
}
