#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/GSSKerberosContext.h>
#include <Common/Kerberos/GSSMessageProtection.h>
#include <Common/Kerberos/GSSReplayCache.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerReplayCache.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Messages.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerHelpers.h>

#include <base/unaligned.h>

#include <algorithm>
#include <cstdlib>
#include <functional>

/// Per-message tokens (Wrap and MIC of RFC 4121) on both sides of a context.
/// The first byte selects the context: an established pair of our initiator and acceptor, or a pair of
/// `GSSMessageProtection` with a known key, for which the fuzzer can also forge tokens: the harness encrypts or signs
/// fuzzer-chosen plaintext and headers, so the checks after the integrity check are reached.
/// Then a sequence of operations follows, each on the side chosen by its first byte. A token that the receiver accepts
/// must give back what the sender wrapped, and must not be accepted twice when replays are detected.

using namespace DB;
using namespace DB::Kerberos;

namespace
{

constexpr size_t HEADER_SIZE = 16;

struct Side
{
    std::function<String(std::string_view, bool)> wrap;
    std::function<GSSMessageProtection::Unwrapped(std::string_view)> unwrap;
    std::function<String(std::string_view)> get_mic;
    std::function<void(std::string_view, std::string_view)> verify_mic;
};

Side makeSide(GSSKerberosContext & context)
{
    return Side{
        [&context](std::string_view message, bool confidential) { return context.wrap(message, confidential); },
        [&context](std::string_view token) { return context.unwrap(token); },
        [&context](std::string_view message) { return context.getMIC(message); },
        [&context](std::string_view message, std::string_view token) { context.verifyMIC(message, token); },
    };
}

Side makeSide(GSSMessageProtection & protection)
{
    return Side{
        [&protection](std::string_view message, bool confidential) { return protection.wrap(message, confidential); },
        [&protection](std::string_view token) { return protection.unwrap(token); },
        [&protection](std::string_view message) { return protection.getMIC(message); },
        [&protection](std::string_view message, std::string_view token) { protection.verifyMIC(message, token); },
    };
}

/// A header of a Wrap or MIC token with fuzzer-chosen fields.
String readHeader(Fuzzing::Input & input, UInt16 token_id)
{
    String header(HEADER_SIZE, '\xFF');
    unalignedStoreBigEndian<UInt16>(header.data(), input.flag() ? token_id : input.uint16());
    header[2] = static_cast<char>(input.byte() & 0x07);
    if (input.flag())
    {
        const std::string_view filler = input.bytes(5);
        std::copy(filler.begin(), filler.end(), header.begin() + 3);
    }
    unalignedStoreBigEndian<UInt64>(header.data() + 8, input.byte());
    return header;
}

struct ForgedToken
{
    bool is_mic = false;
    String message;
    String token;
};

/// A token that the side with `key` would accept if the fields are right.
ForgedToken forgeToken(Fuzzing::Input & input, const EncryptionKey & key, bool initiator_sends)
{
    ForgedToken result;
    switch (input.byte() % 3)
    {
        case 0:
        {
            /// Sealed Wrap: header, then the encrypted message, filler and inner header, rotated.
            String header = readHeader(input, 0x0504);
            header[2] = static_cast<char>(header[2] | 0x02);
            unalignedStoreBigEndian<UInt16>(header.data() + 4, input.byte() % 32);
            const UInt16 rotation = input.uint16();
            unalignedStoreBigEndian<UInt16>(header.data() + 6, rotation);
            String plaintext = input.shortString();
            plaintext.append(input.byte() % 32, '\xFF');
            String inner_header = header;
            if (input.flag())
                inner_header = String(input.bytes(HEADER_SIZE));
            plaintext += inner_header;
            const Int32 usage = initiator_sends ? KeyUsage::GSS_INITIATOR_SEAL : KeyUsage::GSS_ACCEPTOR_SEAL;
            String payload = encrypt(key, usage, plaintext);
            std::rotate(payload.begin(), payload.end() - (rotation % payload.size()), payload.end());
            result.token = header + payload;
            break;
        }
        case 1:
        {
            /// Wrap without confidentiality: header with `EC` the checksum length, the message, the checksum, rotated.
            String header = readHeader(input, 0x0504);
            header[2] = static_cast<char>(header[2] & ~0x02);
            const UInt16 extra_count = input.flag() ? static_cast<UInt16>(checksumSize(key.type)) : input.uint16();
            unalignedStoreBigEndian<UInt16>(header.data() + 4, extra_count);
            const UInt16 rotation = input.uint16();
            unalignedStoreBigEndian<UInt16>(header.data() + 6, rotation);
            const String message = input.shortString();
            String signed_header = header;
            unalignedStoreBigEndian<UInt16>(signed_header.data() + 4, 0);
            unalignedStoreBigEndian<UInt16>(signed_header.data() + 6, 0);
            const Int32 usage = initiator_sends ? KeyUsage::GSS_INITIATOR_SEAL : KeyUsage::GSS_ACCEPTOR_SEAL;
            String payload = message + checksum(key, usage, message + signed_header);
            std::rotate(payload.begin(), payload.end() - (rotation % payload.size()), payload.end());
            result.token = header + payload;
            break;
        }
        default:
        {
            String header = readHeader(input, 0x0404);
            result.is_mic = true;
            result.message = input.shortString();
            const Int32 usage = initiator_sends ? KeyUsage::GSS_INITIATOR_SIGN : KeyUsage::GSS_ACCEPTOR_SIGN;
            result.token = header + checksum(key, usage, result.message + header);
            break;
        }
    }
    return result;
}

void run(Side & initiator, Side & acceptor, const EncryptionKey * known_key, bool replay_protected, Fuzzing::Input & input)
{
    for (size_t operation = 0; operation < 32 && !input.empty(); ++operation)
    {
        const UInt8 code = input.byte();
        const bool initiator_receives = code & 1;
        Side & sender = initiator_receives ? acceptor : initiator;
        Side & receiver = initiator_receives ? initiator : acceptor;
        switch ((code >> 1) % 6)
        {
            case 0:
            {
                const String token = input.string();
                Fuzzing::runCatchingExpected([&] { receiver.unwrap(token); });
                break;
            }
            case 1:
            {
                const String message = input.shortString();
                const String token = input.shortString();
                Fuzzing::runCatchingExpected([&] { receiver.verify_mic(message, token); });
                break;
            }
            case 2:
            {
                /// A valid token, possibly changed at one place, possibly delivered twice.
                const String message = input.shortString();
                const bool confidential = input.flag();
                String token = sender.wrap(message, confidential);
                const UInt16 position = input.uint16();
                const UInt8 value = input.byte();
                const bool changed = position < token.size() && static_cast<UInt8>(token[position]) != value;
                if (changed)
                    token[position] = static_cast<char>(value);
                std::optional<GSSMessageProtection::Unwrapped> result;
                Fuzzing::runCatchingExpected([&] { result = receiver.unwrap(token); });
                /// Only the rotation count is not protected; any other change must be detected.
                if (result && changed && (position < 6 || position > 7))
                    abort();
                if (result && (result->message != message || result->confidential != confidential))
                    abort();
                if (input.flag())
                {
                    bool accepted_again = false;
                    Fuzzing::runCatchingExpected([&]
                    {
                        receiver.unwrap(token);
                        accepted_again = true;
                    });
                    if (result && accepted_again && replay_protected)
                        abort();
                }
                break;
            }
            case 3:
            {
                const String message = input.shortString();
                String token = sender.get_mic(message);
                const UInt16 position = input.uint16();
                const UInt8 value = input.byte();
                const bool changed = position < token.size() && static_cast<UInt8>(token[position]) != value;
                if (changed)
                    token[position] = static_cast<char>(value);
                bool accepted = false;
                Fuzzing::runCatchingExpected([&]
                {
                    receiver.verify_mic(message, token);
                    accepted = true;
                });
                if (accepted && changed)
                    abort();
                if (input.flag())
                {
                    bool accepted_again = false;
                    Fuzzing::runCatchingExpected([&]
                    {
                        receiver.verify_mic(message, token);
                        accepted_again = true;
                    });
                    if (accepted && accepted_again && replay_protected)
                        abort();
                }
                break;
            }
            case 4:
            {
                /// Tokens that are sent but never delivered, to move the sequence numbers.
                for (size_t i = input.byte() % 80; i > 0; --i)
                    sender.get_mic("");
                break;
            }
            default:
            {
                if (!known_key)
                    break;
                const ForgedToken forged = forgeToken(input, *known_key, !initiator_receives);
                if (forged.is_mic)
                    Fuzzing::runCatchingExpected([&] { receiver.verify_mic(forged.message, forged.token); });
                else
                    Fuzzing::runCatchingExpected([&] { receiver.unwrap(forged.token); });
                break;
            }
        }
    }
}

std::shared_ptr<const Keytab> makeKeytab(const PrincipalName & server, const EncryptionKey & key)
{
    return std::make_shared<const Keytab>(Keytab::parse(Fuzzing::makeKeytabBytes({{server, key}}, 2)));
}

void fuzzEstablishedPair(Fuzzing::Input & input)
{
    const Int32 ticket_type = Fuzzing::supportedType(input.byte());
    const Int32 session_type = Fuzzing::supportedType(input.byte());
    const UInt32 requested = input.byte() & (GSSFlag::MUTUAL | GSSFlag::REPLAY | GSSFlag::SEQUENCE);

    PrincipalName server = PrincipalName::parse("HTTP/host.test@TEST.REALM");
    const EncryptionKey service_key = Fuzzing::fixedKey(ticket_type, 'S');
    EncTicketPart part;
    part.flags = TicketFlag::INITIAL;
    part.key = Fuzzing::fixedKey(session_type, 's');
    part.client = PrincipalName::parse("alice@TEST.REALM");
    part.transited.type = 1;
    part.auth_time = Fuzzing::NOW - 60;
    part.end_time = Fuzzing::NOW + 3600;
    Ticket ticket;
    ticket.server = server;
    ticket.encrypted_part.encryption_type = ticket_type;
    ticket.encrypted_part.key_version = 2;
    ticket.encrypted_part.cipher = encrypt(service_key, KeyUsage::TICKET, Fuzzing::encodeEncTicketPart(part));

    Credential credential;
    credential.client = part.client;
    credential.server = server;
    credential.session_key = part.key;
    credential.end_time = part.end_time;
    credential.ticket = encodeTicket(ticket);

    GSSKerberosInitiator initiator_context(credential, requested);
    GSSKerberosAcceptor acceptor_context(makeKeytab(server, service_key), std::nullopt, GSSKerberosAcceptor::DEFAULT_CLOCK_SKEW,
        Fuzzing::makeEmptyReplayCache());
    String reply = acceptor_context.step(initiator_context.step(""));
    if (!initiator_context.isComplete())
        initiator_context.step(reply);
    if (!initiator_context.isComplete() || !acceptor_context.isComplete())
        abort();

    Side initiator = makeSide(initiator_context);
    Side acceptor = makeSide(acceptor_context);
    run(initiator, acceptor, nullptr, (requested & (GSSFlag::REPLAY | GSSFlag::SEQUENCE)) != 0, input);
}

void fuzzKnownKey(Fuzzing::Input & input)
{
    const Int32 type = Fuzzing::supportedType(input.byte());
    const UInt8 options = input.byte();
    const EncryptionKey key = Fuzzing::fixedKey(type, 'k');
    const UInt64 initiator_sequence_number = input.flag() ? input.byte() : (UInt64(input.uint32()) << 32) | input.uint32();
    const UInt64 acceptor_sequence_number = input.flag() ? input.byte() : (UInt64(input.uint32()) << 32) | input.uint32();

    GSSMessageProtection::Parameters parameters;
    parameters.key = key;
    parameters.key_is_acceptor_subkey = options & 1;
    parameters.replay_detection = options & 2;
    parameters.sequence_detection = options & 4;

    parameters.is_initiator = true;
    parameters.send_sequence_number = initiator_sequence_number;
    parameters.receive_sequence_number = acceptor_sequence_number;
    GSSMessageProtection initiator_protection(parameters);

    parameters.is_initiator = false;
    parameters.send_sequence_number = acceptor_sequence_number;
    parameters.receive_sequence_number = initiator_sequence_number;
    GSSMessageProtection acceptor_protection(parameters);

    Side initiator = makeSide(initiator_protection);
    Side acceptor = makeSide(acceptor_protection);
    run(initiator, acceptor, &key, (options & 6) != 0, input);
}

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    Fuzzing::fixTime();
    if (size == 0)
        return 0;
    Fuzzing::Input input(std::string_view(reinterpret_cast<const char *>(data) + 1, size - 1));
    if (data[0] & 1)
        fuzzEstablishedPair(input);
    else
        fuzzKnownKey(input);
    return 0;
}
