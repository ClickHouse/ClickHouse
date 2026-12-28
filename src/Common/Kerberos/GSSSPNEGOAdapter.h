#pragma once

#include <Common/Kerberos/GSSContext.h>
#include <Common/Kerberos/SPNEGO.h>
#include <Common/Kerberos/Types.h>

#include <memory>
#include <optional>
#include <string_view>

/// The acceptor of HTTP `Negotiate` (RFC 4559): SPNEGO over the Kerberos 5 acceptor of RFC 4121.
namespace DB::Kerberos
{

class GSSKerberosAcceptor;
class GSSReplayCache;
class Keytab;

/// Presents a GSS-API context as the mechanism of `SPNEGOAcceptor`.
class GSSSPNEGOMechanism final : public SPNEGOMechanism
{
public:
    /// `context_` must outlive the adapter.
    explicit GSSSPNEGOMechanism(IGSSContext & context_) : context(context_) {}

    String acceptToken(std::string_view token) override;
    [[nodiscard]] bool isEstablished() const override;

    /// The `INTEGRITY` flag of the established context, which the initiator sets in the authenticator checksum.
    [[nodiscard]] bool integrityAvailable() const override;

    String getMIC(std::string_view message) override;
    void verifyMIC(std::string_view message, std::string_view mic) override;

private:
    IGSSContext & context;
};

/// One authentication of one HTTP client: a SPNEGO token or a plain Kerberos token, one token per call.
/// Every failure throws `KERBEROS_ERROR` (or the error of the layer below), after which the acceptor refuses all calls.
/// Not thread safe.
class NegotiateAcceptor
{
public:
    /// The arguments are those of `GSSKerberosAcceptor`.
    NegotiateAcceptor(
        std::shared_ptr<const Keytab> keytab,
        std::optional<PrincipalName> acceptor_principal,
        UInt32 clock_skew,
        std::shared_ptr<GSSReplayCache> replay_cache,
        VectorWithMemoryTracking<Int32> permitted_encryption_types = supportedEncryptionTypes());
    ~NegotiateAcceptor();

    NegotiateAcceptor(const NegotiateAcceptor &) = delete;
    NegotiateAcceptor & operator=(const NegotiateAcceptor &) = delete;

    /// Takes one token of the initiator (base64 decoded) and returns the reply token, which may be empty.
    String processToken(std::string_view token);

    /// True when the negotiation and the Kerberos context are complete.
    [[nodiscard]] bool isEstablished() const;

    /// False if the initiator sent a plain Kerberos token instead of SPNEGO.
    [[nodiscard]] bool usesSPNEGO() const;

    /// The encoded mechanism OID as the initiator named it: `ASN1::ObjectIdentifier::KERBEROS_5` or `KERBEROS_5_MICROSOFT`.
    [[nodiscard]] std::string_view getMechanism() const;

    /// These throw unless the acceptor is established.
    [[nodiscard]] const PrincipalName & getClientPrincipal() const;
    [[nodiscard]] const PrincipalName & getServerPrincipal() const;
    [[nodiscard]] UInt32 getFlags() const;

private:
    void checkEstablished() const;

    /// Declared in this order: each member refers to the one before it.
    std::unique_ptr<GSSKerberosAcceptor> context;
    GSSSPNEGOMechanism mechanism;
    SPNEGOAcceptor spnego;
};

}
