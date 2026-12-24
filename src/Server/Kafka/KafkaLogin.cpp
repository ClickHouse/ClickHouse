#include <Interpreters/Session.h>
#include <Server/Kafka/KafkaBroker.h>
#include <Server/Kafka/KafkaLogin.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>
#include <Storages/Kafka/Clients/Protocol/Messages/SASL.h>
#include <Common/Exception.h>

#include <Poco/Net/SocketAddress.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int AUTHENTICATION_FAILED;
    extern const int INCORRECT_DATA;
}

using namespace Kafka;
using namespace Kafka::Protocol;

namespace
{
constexpr std::string_view mechanism = "PLAIN";

template <typename Request>
Request decodeLogin(Reader & reader, const RequestHeader & header)
{
    if (header.api_version < Request::min_version || header.api_version > Request::max_version)
        throw DB::Exception(ErrorCodes::INCORRECT_DATA, "Unsupported version {} of Kafka API {}", header.api_version, header.api_key);
    auto request = Request::decode(reader, header.api_version);
    if (!reader.empty())
        throw DB::Exception(ErrorCodes::INCORRECT_DATA, "Trailing bytes in a Kafka login");
    return request;
}

template <typename Response>
String encodeLogin(const RequestHeader & header, const Response & response, bool flexible_header)
{
    return buildFrame([&](Writer & writer)
    {
        ResponseHeader{header.correlation_id}.encode(writer, flexible_header);
        response.encode(writer, header.api_version);
    });
}

/// RFC 4616: the identity to act as, the user and the password, with a zero byte between them.
std::pair<String, String> parsePlain(std::string_view token)
{
    const auto first = token.find('\0');
    const auto second = first == std::string_view::npos ? first : token.find('\0', first + 1);
    if (second == std::string_view::npos || token.find('\0', second + 1) != std::string_view::npos)
        throw DB::Exception(ErrorCodes::INCORRECT_DATA, "Invalid SASL/PLAIN message from a Kafka client");
    const auto identity = token.substr(0, first);
    const auto user = token.substr(first + 1, second - first - 1);
    if (user.empty() || (!identity.empty() && identity != user))
        throw DB::Exception(ErrorCodes::AUTHENTICATION_FAILED, "A Kafka client can only log in as itself");
    return {String(user), String(token.substr(second + 1))};
}
}

std::optional<KafkaFrame> logInToKafka(
    Session & session,
    const Poco::Net::SocketAddress & address,
    const std::optional<String> & default_user,
    const KafkaGroups * groups,
    const std::function<std::optional<KafkaFrame>(bool must_log_in)> & receive,
    const std::function<void(const String &)> & send)
{
    bool has_mechanism = false;
    while (true)
    {
        auto received = receive(has_mechanism || !default_user);
        if (!received)
            return {};
        const auto & frame = received->bytes;
        const auto key = static_cast<APIKey>(Reader(frame).readInt16());
        if (key == APIKey::APIVersions)
        {
            send(handleKafkaAPIVersions(frame, groups));
            continue;
        }

        Reader reader(frame);
        if (key == APIKey::SASLHandshake)
        {
            const auto header = RequestHeader::decode(reader, false);
            const auto request = decodeLogin<SASLHandshakeRequest>(reader, header);
            has_mechanism = request.mechanism == mechanism;
            SASLHandshakeResponse response;
            response.error_code = has_mechanism ? BrokerError::NONE : BrokerError::UNSUPPORTED_SASL_MECHANISM;
            response.mechanisms.emplace_back(mechanism);
            send(encodeLogin(header, response, false));
            continue;
        }

        if (key == APIKey::SASLAuthenticate && has_mechanism)
        {
            const bool flexible = SASLAuthenticateRequest::flexible(Reader(std::string_view(frame).substr(sizeof(Int16))).readInt16());
            const auto header = RequestHeader::decode(reader, flexible);
            const auto request = decodeLogin<SASLAuthenticateRequest>(reader, header);
            SASLAuthenticateResponse response;
            try
            {
                const auto [user, password] = parsePlain({request.auth_bytes.data(), request.auth_bytes.size()});
                session.authenticate(user, password, address);
            }
            catch (...)
            {
                /// The client must learn that trying again does not help. The reason is only in the log of the server.
                response.error_code = BrokerError::SASL_AUTHENTICATION_FAILED;
                response.error_message = "Authentication failed";
                send(encodeLogin(header, response, flexible));
                throw;
            }
            send(encodeLogin(header, response, flexible));
            return {};
        }

        if (has_mechanism || !default_user)
            throw DB::Exception(ErrorCodes::AUTHENTICATION_FAILED, "A Kafka client has sent a request before its login");
        session.authenticate(*default_user, "", address);
        return received;
    }
}
}
