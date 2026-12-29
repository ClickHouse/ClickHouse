#pragma once

#include <base/types.h>

#include <optional>
#include <string_view>

/// The acceptor side of SPNEGO (RFC 4178) as HTTP `Negotiate` authentication uses it (RFC 4559).
/// The only mechanism is Kerberos 5, behind the `SPNEGOMechanism` interface.
namespace DB::Kerberos
{

/// One acceptor context of the negotiated mechanism.
class SPNEGOMechanism
{
public:
    virtual ~SPNEGOMechanism() = default;

    /// Processes one token of the initiator, with its RFC 2743 framing. Returns the reply token, which may be empty.
    virtual String acceptToken(std::string_view token) = 0;

    /// True once the context is complete.
    [[nodiscard]] virtual bool isEstablished() const = 0;

    /// True if the established context provides integrity (`GSS_C_INTEG_FLAG`). SPNEGO exchanges MICs only then.
    [[nodiscard]] virtual bool integrityAvailable() const = 0;

    /// A MIC token over `message`. Called only on an established context.
    virtual String getMIC(std::string_view message) = 0;

    /// Throws if `mic` is not a valid MIC token over `message`. Called only on an established context.
    virtual void verifyMIC(std::string_view message, std::string_view mic) = 0;
};

/// The checks of the first token that need no keytab: not empty, not NTLM, RFC 2743 framing with the OID of SPNEGO or Kerberos 5.
void checkInitialNegotiateToken(std::string_view token);

/// Negotiates with one initiator, one token per call. Accepts `NegTokenInit` (also `NegTokenInit2` of MS-SPNG), the
/// `NegTokenResp` tokens after it, and a plain Kerberos token without SPNEGO.
/// Every failure throws `KERBEROS_ERROR`, after which the acceptor refuses all calls. It never sends a `reject` token.
class SPNEGOAcceptor
{
public:
    /// `mechanism` must outlive the acceptor.
    explicit SPNEGOAcceptor(SPNEGOMechanism & mechanism_) : mechanism(mechanism_) {}

    /// Processes one base64 decoded token and returns the reply token; empty means nothing to send.
    String processToken(std::string_view token);

    /// True when the negotiation is complete and the mechanism context is established.
    [[nodiscard]] bool isEstablished() const { return state == State::Established; }

    /// False if the initiator sent a plain Kerberos token instead of SPNEGO.
    [[nodiscard]] bool usesSPNEGO() const { return uses_spnego; }

    /// Encoded contents of the OID of the mechanism (`ASN1::ObjectIdentifier`), as the initiator named it:
    /// in SPNEGO the entry of its list we answered with, otherwise the OID of the token framing. Empty before.
    [[nodiscard]] std::string_view negotiatedMechanism() const { return selected_mechanism; }

    /// Bounds on what the initiator may send.
    static constexpr size_t MAX_MECHANISM_TYPES = 32;
    static constexpr size_t MAX_MECHANISM_TYPES_SIZE = 4096;
    static constexpr size_t MAX_ROUNDS = 8;

private:
    enum class State : UInt8
    {
        Initial,
        RawKerberos,
        Negotiating,
        Established,
        Failed,
    };

    String processInitialToken(std::string_view token);
    String processNegTokenInit(std::string_view negotiation_token);
    String processNegTokenResp(std::string_view token);
    String callMechanism(std::string_view token);
    /// The MIC step of RFC 4178, section 5. Returns our MIC if one must be sent now.
    std::optional<String> processMIC(const std::optional<String> & mic, bool sending_token);

    SPNEGOMechanism & mechanism;

    State state = State::Initial;
    bool uses_spnego = false;
    String selected_mechanism;
    String mech_types_encoding;

    /// `negState` of the reply being built.
    UInt8 negotiation_state = 0;
    bool mic_required = false;
    bool mic_sent = false;
    bool mic_received = false;
    bool mechanism_called = false;
    size_t rounds = 0;
};

}
