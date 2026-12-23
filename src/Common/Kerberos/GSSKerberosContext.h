#pragma once

#include <Common/Kerberos/GSSContext.h>
#include <Common/Kerberos/GSSMessageProtection.h>
#include <Common/Kerberos/Types.h>

#include <memory>
#include <optional>
#include <string_view>

/// The Kerberos 5 GSS-API mechanism of RFC 4121: an initiator for SASL `GSSAPI` clients and an acceptor for HTTP `Negotiate`.
/// Only the AES encryption types are supported, so only the per-message tokens of RFC 4121 section 4.2 exist.
/// Not supported: delegation, channel bindings, DCE style, user to user, RFC 1964 tokens, anonymous contexts.
namespace DB::Kerberos
{

class Keytab;
class GSSReplayCache;

/// What both sides share: completion state, flags, the client principal and the per-message functions.
class GSSKerberosContext : public IGSSContext
{
public:
    ~GSSKerberosContext() override;

    /// Throws if the context is complete or a previous step threw.
    String step(std::string_view input_token) final;

    bool isComplete() const final { return complete; }
    UInt32 getFlags() const final { return flags; }
    std::string_view getMechanism() const final { return mechanism; }
    const PrincipalName & getClientPrincipal() const final;

    String getMIC(std::string_view message) final;
    void verifyMIC(std::string_view message, std::string_view token) final;

    /// A Wrap token. `confidential` needs the `CONFIDENTIALITY` flag, which MIT and we always set.
    String wrap(std::string_view message, bool confidential);
    GSSMessageProtection::Unwrapped unwrap(std::string_view token);

protected:
    GSSKerberosContext();

    virtual String stepImpl(std::string_view input_token) = 0;

    /// Marks the context complete with these keys and sequence numbers.
    void establish(GSSMessageProtection::Parameters parameters);

    UInt32 flags = 0;
    std::string_view mechanism;
    PrincipalName client;

private:
    GSSMessageProtection & getProtection();

    bool complete = false;
    bool failed = false;
    std::unique_ptr<GSSMessageProtection> protection;
};

/// The initiator side. Gets the service ticket from the caller: obtaining it is the job of the KDC client.
class GSSKerberosInitiator final : public GSSKerberosContext
{
public:
    /// Flags that may be requested. `INTEGRITY` and `CONFIDENTIALITY` are always set, as MIT does.
    static constexpr UInt32 ALLOWED_REQUEST_FLAGS
        = GSSFlag::MUTUAL | GSSFlag::REPLAY | GSSFlag::SEQUENCE | GSSFlag::INTEGRITY | GSSFlag::CONFIDENTIALITY;

    /// `credential` is the service ticket of the target with its session key. Throws for other flags than the allowed ones.
    /// The first `step` (with an empty token) returns the AP-REQ token. With `MUTUAL` the second `step` takes the AP-REP
    /// token and returns nothing; without it the context is complete after the first step.
    /// The ticket, its session key and the subkey of the acceptor must have a type of `permitted_encryption_types_`
    /// (`permitted_enctypes` of `krb5.conf`). User to user tickets are refused.
    GSSKerberosInitiator(
        Credential credential_, UInt32 requested_flags, VectorWithMemoryTracking<Int32> permitted_encryption_types_ = supportedEncryptionTypes());
    ~GSSKerberosInitiator() override;

    const PrincipalName & getServerPrincipal() const { return credential.server; }
    /// The DER `Ticket` that the AP-REQ presents, to name it if the server refuses it.
    const String & getTicket() const { return credential.ticket; }

private:
    String stepImpl(std::string_view input_token) override;
    String makeRequest(std::string_view input_token);
    void processReply(std::string_view input_token);

    Credential credential;
    VectorWithMemoryTracking<Int32> permitted_encryption_types;
    /// Our subkey, sent in the authenticator.
    EncryptionKey subkey;
    UInt32 initial_sequence_number = 0;
    Time authenticator_time;
    bool request_sent = false;
};

/// The acceptor side. One context per client authentication.
class GSSKerberosAcceptor final : public GSSKerberosContext
{
public:
    /// The default of MIT (`clockskew` in `krb5.conf`).
    static constexpr UInt32 DEFAULT_CLOCK_SKEW = 300;

    /// Without `acceptor_principal_`, a ticket for any principal that has a key in the keytab is accepted (as MIT does
    /// without acceptor credentials). An acceptor principal without realm matches tickets of every realm.
    /// `replay_cache_` is usually `GSSReplayCache::getProcessWide`. `clock_skew_` is at most `GSSReplayCache::MAX_CLOCK_SKEW`,
    /// so that the replay cache keeps every authenticator for as long as it can be accepted.
    /// The ticket, its session key and the subkey of the initiator must have a type of `permitted_encryption_types_`
    /// (`permitted_enctypes` of `krb5.conf`), as MIT checks.
    GSSKerberosAcceptor(
        std::shared_ptr<const Keytab> keytab_,
        std::optional<PrincipalName> acceptor_principal_,
        UInt32 clock_skew_,
        std::shared_ptr<GSSReplayCache> replay_cache_,
        VectorWithMemoryTracking<Int32> permitted_encryption_types_ = supportedEncryptionTypes());
    ~GSSKerberosAcceptor() override;

    /// The principal of the keytab key that decrypted the ticket. Throws if the context is not complete.
    const PrincipalName & getServerPrincipal() const;

    /// When the ticket of the client ends, seconds since the epoch. Throws if the context is not complete.
    Int64 getTicketEndTime() const;

private:
    String stepImpl(std::string_view input_token) override;

    std::shared_ptr<const Keytab> keytab;
    std::optional<PrincipalName> acceptor_principal;
    UInt32 clock_skew;
    std::shared_ptr<GSSReplayCache> replay_cache;
    VectorWithMemoryTracking<Int32> permitted_encryption_types;

    PrincipalName server;
    Int64 ticket_end_time = 0;
};

}
