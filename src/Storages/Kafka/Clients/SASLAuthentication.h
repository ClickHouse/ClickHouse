#pragma once

/// SASL mechanisms over the SASLHandshake/SASLAuthenticate request pair.
/// A mechanism is a pure challenge-response state machine: the connection
/// layer moves the byte blobs over the wire, the mechanism computes them.
///
/// Implemented: PLAIN (RFC 4616), SCRAM-SHA-256/512 (RFC 5802/7677, requires
/// a build with SSL for the OpenSSL crypto), OAUTHBEARER (RFC 7628, token
/// supplied by a caller-provided provider — the AWS MSK IAM pattern) and
/// GSSAPI/Kerberos (RFC 4752, requires a build with SSL; the ticket comes
/// from the credential cache of the keytab login, filled by ClickHouse's `kerberosInit`).

#include <Storages/Kafka/Clients/ClientConfig.h>
#include <Storages/Kafka/Clients/Types.h>
#include <Common/Kerberos/Types.h>

#include <functional>
#include <memory>
#include <optional>

namespace DB::Kafka
{

class SASLMechanism
{
public:
    virtual ~SASLMechanism() = default;

    /// Wire name sent in SASLHandshake ("PLAIN", "SCRAM-SHA-256", ...).
    [[nodiscard]] virtual const char * name() const = 0;

    /// The initial client message (auth_bytes of the first SASLAuthenticate).
    virtual Bytes firstMessage() = 0;

    /// Consume the server's auth_bytes and produce the next client message;
    /// nullopt = the exchange is complete (after verifying the server data).
    /// Throws Exception(ErrorKind::Broker/Protocol) on verification failures.
    virtual std::optional<Bytes> nextMessage(const Bytes & server_response) = 0;
};

/// Builds the mechanism for the configured credentials. `broker_host` is the
/// connected broker's host name (GSSAPI authenticates against the service
/// principal `<service>/<broker_host>`; the other mechanisms ignore it).
/// Throws Exception(ErrorKind::NotSupported) for mechanisms the build lacks
/// (SCRAM and GSSAPI without SSL support).
std::unique_ptr<SASLMechanism> createSASLMechanism(const SASLConfig & config, const String & broker_host);

/// Fail-close configuration check without constructing a mechanism (and
/// without side effects like calling token providers): throws
/// Exception(ErrorKind::NotSupported) when the build lacks the mechanism and
/// Exception(ErrorKind::Config) for incomplete credentials.
void checkSASLMechanismSupported(const SASLConfig & config);

/// Test hook: a fixed client nonce makes the SCRAM exchange deterministic.
std::unique_ptr<SASLMechanism> createSCRAMMechanism(const SASLSCRAMConfig & config, String client_nonce);

/// The service ticket of `<service>/<broker_host>` for a GSSAPI exchange, and the encryption types that
/// `kerberos_settings.permitted_encryption_types` allows for the ticket and the subkey of the broker.
struct GSSAPITicket
{
    Kerberos::Credential credential;
    VectorWithMemoryTracking<Int32> permitted_encryption_types;
};

/// Called by `firstMessage`.
using GSSAPITicketProvider = std::function<GSSAPITicket()>;

/// Test hook: GSSAPI with the ticket of `get_ticket` instead of the one of the credential cache.
/// Only in builds with SSL.
std::unique_ptr<SASLMechanism> createGSSAPIMechanism(const SASLGSSAPIConfig & config, String broker_host, GSSAPITicketProvider get_ticket);

}
