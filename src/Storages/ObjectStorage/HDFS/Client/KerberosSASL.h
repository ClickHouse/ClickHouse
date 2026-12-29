#pragma once

#include "config.h"

#if USE_SSL

#include <base/types.h>

#include <Common/VectorWithMemoryTracking.h>

#include <functional>
#include <memory>
#include <string_view>


namespace DB::Kerberos
{
class GSSKerberosInitiator;
}

namespace DB::HDFS
{

struct Credentials;

/// The client side of the SASL mechanism `GSSAPI` (RFC 4752) as Hadoop RPC uses it.
/// Only the `auth` quality of protection is supported: the client selects the security layer "none".
class GSSAPIClient
{
public:
    explicit GSSAPIClient(std::unique_ptr<Kerberos::GSSKerberosInitiator> context_);
    ~GSSAPIClient();

    /// Returns the response to a challenge of the server (empty for the first step).
    String evaluate(std::string_view challenge);

    [[nodiscard]] bool isComplete() const { return complete; }

    /// Whether the reply of the server was verified, so it accepted the ticket and is authenticated.
    [[nodiscard]] bool isServerAuthenticated() const;

private:
    std::unique_ptr<Kerberos::GSSKerberosInitiator> context;
    bool complete = false;
};

/// The flags that the client requests for the context, the same as Hadoop.
UInt32 getGSSAPIRequestFlags();

/// An initiator context and what to do once the server accepted its ticket.
struct GSSAPIInitiator
{
    std::unique_ptr<Kerberos::GSSKerberosInitiator> context;
    /// Stores the new ticket that a retry got from the KDC. Empty if there is none.
    std::function<void()> store_after_acceptance;
};

/// The context for the server that advertised `protocol/server_id`. Throws `ACCESS_DENIED` if that is not the
/// configured `expected_principal`, as `SaslRpcClient.getServerPrincipal` in Hadoop does.
/// The ticket comes from the cache of `credentials` or from the KDC. The client is `credentials.kerberos_principal`,
/// else `credentials.user`, else the default principal of the cache. `refused_tickets` were refused by servers in
/// earlier attempts of the connection and are not presented again (`Kerberos::getServiceTicketForRetry`).
GSSAPIInitiator createGSSAPIInitiator(
    const String & protocol,
    const String & server_id,
    const Credentials & credentials,
    const String & expected_principal,
    const VectorWithMemoryTracking<String> & refused_tickets = {});

}

#endif
