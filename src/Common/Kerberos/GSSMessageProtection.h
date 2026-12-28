#pragma once

#include <Common/Kerberos/Types.h>

#include <string_view>

/// Per-message tokens of RFC 4121 section 4.2 (MIC and Wrap), the only form that the AES encryption types use.
namespace DB::Kerberos
{

/// Checks the sequence numbers of received tokens like `g_seqstate.c` of MIT krb5, but every irregular token is an error.
/// With `sequence` a token must have the next number. With only `replay` a number may be skipped or come late
/// within a window of 64, but never twice. Without both flags nothing is checked.
class GSSSequenceState
{
public:
    GSSSequenceState(UInt64 initial_sequence_number, bool replay, bool sequence);

    /// Throws if the number breaks the rules, else records it. Call it only for authentic tokens.
    void accept(UInt64 sequence_number);

private:
    bool check_replay;
    bool check_sequence;
    /// Numbers are relative to it, to handle wrap around.
    UInt64 base;
    /// The next expected number relative to `base`: one more than the highest seen.
    UInt64 next = 0;
    /// Bit `i - 1` is set if `next - i` was seen.
    UInt64 received = 0;
};

/// Protection of messages with the keys of an established context. Not thread safe.
class GSSMessageProtection
{
public:
    struct Parameters
    {
        bool is_initiator = false;
        /// The acceptor subkey if there is one, else the initiator subkey, else the ticket session key.
        EncryptionKey key;
        /// True if `key` is the acceptor subkey: tokens then have the `AcceptorSubkey` flag, in both directions.
        bool key_is_acceptor_subkey = false;
        UInt64 send_sequence_number = 0;
        UInt64 receive_sequence_number = 0;
        bool replay_detection = false;
        bool sequence_detection = false;
    };

    explicit GSSMessageProtection(Parameters parameters);
    ~GSSMessageProtection();

    GSSMessageProtection(const GSSMessageProtection &) = delete;
    GSSMessageProtection & operator=(const GSSMessageProtection &) = delete;

    /// A Wrap token with `RRC` 0 and `EC` 0 for confidentiality, as MIT krb5 and Java send them.
    String wrap(std::string_view message, bool confidential);

    struct Unwrapped
    {
        String message;
        bool confidential = false;
    };

    /// Accepts any rotation count (`RRC`) and, with confidentiality, any filler count (`EC`).
    Unwrapped unwrap(std::string_view token);

    String getMIC(std::string_view message);
    void verifyMIC(std::string_view message, std::string_view token);

private:
    /// The flags byte of the tokens we send, without `Sealed`.
    [[nodiscard]] UInt8 sendFlags() const;
    /// Throws if the flags byte of a received token does not fit this side of the context.
    void checkReceivedFlags(UInt8 flags) const;

    const bool is_initiator;
    EncryptionKey key;
    const bool key_is_acceptor_subkey;
    UInt64 send_sequence_number;
    GSSSequenceState receive_state;
};

}
