#pragma once

#include <base/types.h>

#include <memory>
#include <string_view>
#include <vector>


namespace Poco::Util
{
    class AbstractConfiguration;
}

namespace re2
{
    class RE2;
}

namespace DB
{

/// The message signed in `ssh_key` authentication over the native protocol when the challenge ends with `CHALLENGE_SUFFIX`.
///
/// It includes the name of the host the client connects to, as the client was given it (before resolving it).
/// The client sends this name next to the signature, and the server accepts the login only if the name is one of
/// the names it accepts (see `SSHKeyAuthServerConfig`). So a server that receives a signature cannot use it
/// to log in to a server with another name. The name does not depend on the connection, so the check works
/// through proxies and load balancers that terminate TLS.
struct SSHKeyAuthMessage
{
    /// Ends the challenge of a server that verifies this message. The legacy message ends with it too, so a relay cannot move it.
    static constexpr std::string_view CHALLENGE_SUFFIX = "ClickHouse native ssh_key auth with host";

    UInt64 protocol_version = 0;
    String default_database;
    String user;
    String challenge;
    String host;

    /// The bytes to sign. Every field is length-prefixed, so the boundaries between the fields cannot be confused.
    [[nodiscard]] String serialize() const;

    /// The form of a host name that the client signs and the server compares: ASCII lowercase,
    /// without the square brackets around an IPv6 address and without a trailing dot.
    static String normalizeHost(std::string_view host);
};

/// The server configuration of `ssh_key` authentication over the native protocol:
///
///     <ssh_key_auth>
///         <allow_legacy_clients>true</allow_legacy_clients>
///         <accepted_hosts>
///             <host>abc.example.com</host>
///             <host_regexp>^[a-z0-9-]+\.example\.com$</host_regexp>
///         </accepted_hosts>
///     </ssh_key_auth>
///
/// `allow_legacy_clients` (default `true`) controls whether clients that sign the legacy message may log in.
/// The legacy message has no host name, so their signatures can be relayed to this server.
///
/// `accepted_hosts` lists the host names the server accepts. `host` entries are compared after normalization
/// (see `SSHKeyAuthMessage::normalizeHost`), and a `host_regexp` must match the whole normalized name.
/// If no entries are configured, any name is accepted.
class SSHKeyAuthServerConfig
{
public:
    explicit SSHKeyAuthServerConfig(const Poco::Util::AbstractConfiguration & config);
    ~SSHKeyAuthServerConfig();

    [[nodiscard]] bool allowsLegacyClients() const { return allow_legacy_clients; }
    [[nodiscard]] bool acceptsHost(std::string_view host) const;

private:
    bool allow_legacy_clients = true;
    std::vector<String> names;
    std::vector<std::unique_ptr<re2::RE2>> name_regexps;
};
}
