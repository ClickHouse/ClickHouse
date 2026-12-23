#include <Common/Kerberos/GSSMessageProtection.h>

#include <Common/Exception.h>
#include <Common/Kerberos/Crypto.h>
#include <base/arithmeticOverflow.h>
#include <base/unaligned.h>

#include <openssl/crypto.h>

#include <algorithm>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

namespace Kerberos
{

namespace
{

constexpr UInt16 TOKEN_ID_MIC = 0x0404;
constexpr UInt16 TOKEN_ID_WRAP = 0x0504;

constexpr UInt8 FLAG_SENT_BY_ACCEPTOR = 0x01;
constexpr UInt8 FLAG_SEALED = 0x02;
constexpr UInt8 FLAG_ACCEPTOR_SUBKEY = 0x04;

constexpr size_t HEADER_SIZE = 16;
constexpr UInt8 FILLER = 0xFF;

/// The width of the window of late tokens accepted with replay detection only.
constexpr UInt64 REPLAY_WINDOW = 64;

/// Numbers further than this from the expected one are taken as before the initial number.
constexpr UInt64 HALF_SEQUENCE_RANGE = UInt64(1) << 63;

UInt8 byteAt(std::string_view data, size_t offset)
{
    return static_cast<UInt8>(data[offset]);
}

/// `TOK_ID`, flags, filler, `EC`, `RRC`, `SND_SEQ` of a Wrap token.
String makeWrapHeader(UInt8 flags, UInt16 extra_count, UInt16 rotation_count, UInt64 sequence_number)
{
    String header(HEADER_SIZE, '\0');
    unalignedStoreBigEndian<UInt16>(header.data(), TOKEN_ID_WRAP);
    header[2] = static_cast<char>(flags);
    header[3] = static_cast<char>(FILLER);
    unalignedStoreBigEndian<UInt16>(header.data() + 4, extra_count);
    unalignedStoreBigEndian<UInt16>(header.data() + 6, rotation_count);
    unalignedStoreBigEndian<UInt64>(header.data() + 8, sequence_number);
    return header;
}

/// `TOK_ID`, flags, five filler bytes, `SND_SEQ` of a MIC token.
String makeMICHeader(UInt8 flags, UInt64 sequence_number)
{
    String header(HEADER_SIZE, static_cast<char>(FILLER));
    unalignedStoreBigEndian<UInt16>(header.data(), TOKEN_ID_MIC);
    header[2] = static_cast<char>(flags);
    unalignedStoreBigEndian<UInt64>(header.data() + 8, sequence_number);
    return header;
}

String concatenate(std::string_view first, std::string_view second)
{
    String result;
    result.reserve(first.size() + second.size());
    result.append(first);
    result.append(second);
    return result;
}

void wipe(String & data)
{
    OPENSSL_cleanse(data.data(), data.size());
}

}

GSSSequenceState::GSSSequenceState(UInt64 initial_sequence_number, bool replay, bool sequence)
    : check_replay(replay), check_sequence(sequence), base(initial_sequence_number)
{
}

void GSSSequenceState::accept(UInt64 sequence_number)
{
    if (!check_replay && !check_sequence)
        return;

    /// Unsigned arithmetic wraps around, as the numbers do.
    const UInt64 relative = common::subIgnoreOverflow(sequence_number, base);
    if (relative >= next)
    {
        const UInt64 gap = relative - next;
        /// A distance of half the range or more is a number before `base`, not one far in the future. MIT takes it as the
        /// future, and its `next` can then wrap to zero, which makes every number seen before look new again.
        if (gap >= HALF_SEQUENCE_RANGE)
            throw Exception(
                ErrorCodes::KERBEROS_ERROR,
                "GSS-API token has sequence number {}, which is before the initial sequence number {} of the context",
                sequence_number,
                base);
        if (gap > 0 && check_sequence)
            throw Exception(
                ErrorCodes::KERBEROS_ERROR,
                "GSS-API token has sequence number {}, expected {}: a token is missing",
                sequence_number,
                common::addIgnoreOverflow(base, next));
        received = gap >= REPLAY_WINDOW - 1 ? 0 : received << (gap + 1);
        received |= 1;
        /// After 2^64 tokens `next` would wrap to zero, and every number seen before would look new again.
        if (relative == std::numeric_limits<UInt64>::max())
            throw Exception(ErrorCodes::KERBEROS_ERROR, "GSS-API context has used up its sequence numbers");
        next = relative + 1;
        return;
    }

    const UInt64 age = next - relative;
    if (check_sequence)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "GSS-API token has sequence number {}, expected {}: the token is out of order or a replay",
            sequence_number,
            common::addIgnoreOverflow(base, next));
    if (age > REPLAY_WINDOW)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "GSS-API token has sequence number {} that is too old to check for a replay",
            sequence_number);
    const UInt64 bit = UInt64(1) << (age - 1);
    if (received & bit)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "GSS-API token with sequence number {} is a replay", sequence_number);
    received |= bit;
}

GSSMessageProtection::GSSMessageProtection(Parameters parameters)
    : is_initiator(parameters.is_initiator)
    , key(std::move(parameters.key))
    , key_is_acceptor_subkey(parameters.key_is_acceptor_subkey)
    , send_sequence_number(parameters.send_sequence_number)
    , receive_state(parameters.receive_sequence_number, parameters.replay_detection, parameters.sequence_detection)
{
    checkKey(key);
}

GSSMessageProtection::~GSSMessageProtection()
{
    wipe(key.value);
}

UInt8 GSSMessageProtection::sendFlags() const
{
    UInt8 flags = 0;
    if (!is_initiator)
        flags |= FLAG_SENT_BY_ACCEPTOR;
    if (key_is_acceptor_subkey)
        flags |= FLAG_ACCEPTOR_SUBKEY;
    return flags;
}

void GSSMessageProtection::checkReceivedFlags(UInt8 flags) const
{
    /// Tokens from the peer: the initiator receives tokens sent by the acceptor and the reverse.
    if (static_cast<bool>(flags & FLAG_SENT_BY_ACCEPTOR) != is_initiator)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "GSS-API token has the wrong direction: it was sent by this side of the context");
    /// MIT falls back to the other key when the flag is missing; we refuse instead, every implementation sets it right.
    const bool has_acceptor_subkey_flag = flags & FLAG_ACCEPTOR_SUBKEY;
    if (key_is_acceptor_subkey && !has_acceptor_subkey_flag)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "GSS-API token is not protected with the acceptor subkey");
    if (!key_is_acceptor_subkey && has_acceptor_subkey_flag)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "GSS-API token claims an acceptor subkey, but the context has none");
}

String GSSMessageProtection::wrap(std::string_view message, bool confidential)
{
    const Int32 usage = is_initiator ? KeyUsage::GSS_INITIATOR_SEAL : KeyUsage::GSS_ACCEPTOR_SEAL;
    String token;
    if (confidential)
    {
        /// The plaintext is the message followed by a copy of the header, the token is the header and the ciphertext.
        String header = makeWrapHeader(sendFlags() | FLAG_SEALED, 0, 0, send_sequence_number);
        String plaintext = concatenate(message, header);
        String ciphertext = encrypt(key, usage, plaintext);
        wipe(plaintext);
        token = concatenate(header, ciphertext);
    }
    else
    {
        /// The checksum covers the message and the header with `EC` and `RRC` zero. `EC` of the token is the checksum length.
        const size_t checksum_size = checksumSize(key.type);
        String signed_header = makeWrapHeader(sendFlags(), 0, 0, send_sequence_number);
        String signed_data = concatenate(message, signed_header);
        String mac = checksum(key, usage, signed_data);
        String header = makeWrapHeader(sendFlags(), static_cast<UInt16>(checksum_size), 0, send_sequence_number);
        token.reserve(HEADER_SIZE + message.size() + mac.size());
        token.append(header);
        token.append(message);
        token.append(mac);
    }
    send_sequence_number = common::addIgnoreOverflow(send_sequence_number, UInt64(1));
    return token;
}

GSSMessageProtection::Unwrapped GSSMessageProtection::unwrap(std::string_view token)
{
    if (token.size() < HEADER_SIZE)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "GSS-API Wrap token of {} bytes is too short", token.size());
    if (unalignedLoadBigEndian<UInt16>(token.data()) != TOKEN_ID_WRAP)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "GSS-API token with identifier 0x{:04x} is not a Wrap token of RFC 4121",
            unalignedLoadBigEndian<UInt16>(token.data()));
    const UInt8 flags = byteAt(token, 2);
    if (byteAt(token, 3) != FILLER)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "GSS-API Wrap token has a wrong filler byte");
    checkReceivedFlags(flags);

    const UInt16 extra_count = unalignedLoadBigEndian<UInt16>(token.data() + 4);
    const UInt16 rotation_count = unalignedLoadBigEndian<UInt16>(token.data() + 6);
    const UInt64 sequence_number = unalignedLoadBigEndian<UInt64>(token.data() + 8);
    const std::string_view header = token.substr(0, HEADER_SIZE);

    /// Undo the rotation of RFC 4121, section 4.2.5: the sender rotated the data after the header right by `RRC` bytes.
    String payload(token.substr(HEADER_SIZE));
    if (!payload.empty())
        std::rotate(payload.begin(), payload.begin() + (rotation_count % payload.size()), payload.end());

    const Int32 usage = is_initiator ? KeyUsage::GSS_ACCEPTOR_SEAL : KeyUsage::GSS_INITIATOR_SEAL;
    Unwrapped result;
    if (flags & FLAG_SEALED)
    {
        String plaintext = decrypt(key, usage, payload);
        /// The plaintext ends with `EC` filler bytes and a copy of the header. `RRC` is not compared, as MIT does.
        if (plaintext.size() < HEADER_SIZE + size_t(extra_count))
        {
            wipe(plaintext);
            throw Exception(ErrorCodes::KERBEROS_ERROR, "GSS-API Wrap token has a plaintext shorter than its filler and header");
        }
        const size_t message_size = plaintext.size() - HEADER_SIZE - extra_count;
        std::string_view inner_header = std::string_view(plaintext).substr(plaintext.size() - HEADER_SIZE);
        if (inner_header.substr(0, 6) != header.substr(0, 6) || inner_header.substr(8) != header.substr(8))
        {
            wipe(plaintext);
            throw Exception(ErrorCodes::KERBEROS_ERROR, "GSS-API Wrap token has an encrypted header that does not match its header");
        }
        plaintext.resize(message_size);
        result.message = std::move(plaintext);
        result.confidential = true;
    }
    else
    {
        const size_t checksum_size = checksumSize(key.type);
        if (extra_count != checksum_size || payload.size() < checksum_size)
            throw Exception(
                ErrorCodes::KERBEROS_ERROR,
                "GSS-API Wrap token without confidentiality has a checksum of {} bytes in {} bytes, expected {}",
                extra_count,
                payload.size(),
                checksum_size);
        const size_t message_size = payload.size() - checksum_size;
        String signed_data = payload.substr(0, message_size);
        signed_data.append(makeWrapHeader(flags, 0, 0, sequence_number));
        if (!verifyChecksum(key, usage, signed_data, std::string_view(payload).substr(message_size)))
            throw Exception(ErrorCodes::KERBEROS_ERROR, "GSS-API Wrap token has a wrong checksum");
        payload.resize(message_size);
        result.message = std::move(payload);
        result.confidential = false;
    }

    receive_state.accept(sequence_number);
    return result;
}

String GSSMessageProtection::getMIC(std::string_view message)
{
    const Int32 usage = is_initiator ? KeyUsage::GSS_INITIATOR_SIGN : KeyUsage::GSS_ACCEPTOR_SIGN;
    String header = makeMICHeader(sendFlags(), send_sequence_number);
    String mac = checksum(key, usage, concatenate(message, header));
    send_sequence_number = common::addIgnoreOverflow(send_sequence_number, UInt64(1));
    return concatenate(header, mac);
}

void GSSMessageProtection::verifyMIC(std::string_view message, std::string_view token)
{
    const size_t checksum_size = checksumSize(key.type);
    if (token.size() != HEADER_SIZE + checksum_size)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR, "GSS-API MIC token has {} bytes, expected {}", token.size(), HEADER_SIZE + checksum_size);
    if (unalignedLoadBigEndian<UInt16>(token.data()) != TOKEN_ID_MIC)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "GSS-API token with identifier 0x{:04x} is not a MIC token of RFC 4121",
            unalignedLoadBigEndian<UInt16>(token.data()));
    const UInt8 flags = byteAt(token, 2);
    for (size_t i = 3; i < 8; ++i)
    {
        if (byteAt(token, i) != FILLER)
            throw Exception(ErrorCodes::KERBEROS_ERROR, "GSS-API MIC token has a wrong filler byte");
    }
    if (flags & FLAG_SEALED)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "GSS-API MIC token has the `Sealed` flag");
    checkReceivedFlags(flags);

    const Int32 usage = is_initiator ? KeyUsage::GSS_ACCEPTOR_SIGN : KeyUsage::GSS_INITIATOR_SIGN;
    if (!verifyChecksum(key, usage, concatenate(message, token.substr(0, HEADER_SIZE)), token.substr(HEADER_SIZE)))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "GSS-API MIC token has a wrong checksum");

    receive_state.accept(unalignedLoadBigEndian<UInt64>(token.data() + 8));
}

}

}
