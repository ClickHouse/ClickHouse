#pragma once

#include <Core/Types.h>

#include <optional>
#include <utility>
#include <vector>

namespace DB::MongoDB
{

constexpr UInt16 default_port = 27017;

struct HostAndPort
{
    /// A host name, an IPv4 address or an IPv6 address without brackets, in lowercase.
    String host;
    UInt16 port = default_port;

    /// From `host`, `host:port`, `[ipv6]` or `[ipv6]:port`. Throws `BAD_ARGUMENTS`.
    static HostAndPort parse(std::string_view text);

    /// `host:port`, with an IPv6 address in brackets.
    [[nodiscard]] String toString() const;

    /// A path to a Unix domain socket instead of a host name.
    [[nodiscard]] bool isUnixSocket() const;

    bool operator==(const HostAndPort &) const = default;
};

/// Which members of a replica set a query can be sent to.
enum class ReadMode : UInt8
{
    Primary,
    PrimaryPreferred,
    Secondary,
    SecondaryPreferred,
    Nearest,
};

std::string_view toString(ReadMode mode);

/// Tags of a replica set member, as in its configuration. A member matches a tag set if it has all of its tags.
using TagSet = std::vector<std::pair<String, String>>;

/** A MongoDB connection string:
  * `mongodb://[username[:password]@]host1[:port1][,host2[:port2],...][/[database][?option=value&...]]`
  * See https://www.mongodb.com/docs/manual/reference/connection-string/
  *
  * The constructor only parses and validates the string, with the rules of the official drivers.
  * What this client cannot do (`mongodb+srv`, Unix domain sockets, some authentication mechanisms)
  * is accepted here and refused when a connection is made, so that existing tables keep loading.
  *
  * Options that are meaningful only for connection pools, monitoring threads or writes are accepted and ignored.
  */
struct URI
{
    /// Throws `BAD_ARGUMENTS` with a message that does not contain the string (it can hold a password).
    explicit URI(const String & connection_string_);

    /// The string as it was given, with the password.
    String connection_string;

    /// `mongodb+srv://`: the single host is a DNS name to look the servers up by.
    bool is_srv = false;
    std::vector<HostAndPort> hosts;

    /// The path of the connection string. Can be empty.
    String database;

    /// Set if the connection string has the user information part, even if the name is empty.
    std::optional<String> username;
    std::optional<String> password;

    /// One of `SCRAM-SHA-1`, `SCRAM-SHA-256`, `PLAIN`, `MONGODB-X509`, `GSSAPI`, `MONGODB-AWS`, `MONGODB-OIDC`,
    /// or empty: then the mechanism is negotiated with the server.
    String auth_mechanism;
    /// The `authSource` option, if given. See `getAuthSource`.
    /// The mechanisms whose users are not kept in MongoDB (`PLAIN`, `MONGODB-X509`) always use `$external`.
    std::optional<String> auth_source;

    bool tls = false;
    String tls_ca_file;
    String tls_certificate_key_file;
    String tls_certificate_key_file_password;
    bool tls_allow_invalid_certificates = false;
    bool tls_allow_invalid_hostnames = false;
    /// Do not ask the server for the revocation status of its certificate (OCSP).
    bool tls_disable_certificate_revocation_check = false;

    String replica_set;
    std::optional<bool> direct_connection;
    bool load_balanced = false;

    ReadMode read_mode = ReadMode::Primary;
    std::vector<TagSet> read_tag_sets;
    /// -1 means no limit.
    Int32 max_staleness_seconds = -1;
    /// How old the knowledge about a server is assumed to be when its staleness is estimated.
    /// The default is the one of the official driver for a client without monitoring threads.
    Int32 heartbeat_frequency_ms = 60000;
    String read_concern_level;

    Int32 local_threshold_ms = 15;
    Int32 connect_timeout_ms = 10000;
    Int32 socket_timeout_ms = 300000;
    Int32 server_selection_timeout_ms = 30000;
    bool server_selection_try_once = true;

    String app_name;
    /// The requested compressors that this client supports, in the order of preference.
    Strings compressors;

    /// The database that holds the user: `authSource`, or the default for the mechanism.
    [[nodiscard]] String getAuthSource() const;

    /// Whether the connection string asks for authentication.
    [[nodiscard]] bool hasCredentials() const { return username.has_value() || !auth_mechanism.empty(); }
};

}
