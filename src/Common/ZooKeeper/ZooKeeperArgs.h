#pragma once
#include <Common/StringHashForHeterogeneousLookup.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeperConstants.h>
#include <Common/GetPriorityForLoadBalancing.h>
#include <Common/SecretString.h>
#include <unordered_map>

namespace Poco::Util
{
    class AbstractConfiguration;
}

namespace zkutil
{

constexpr UInt32 ZK_MIN_FALLBACK_SESSION_DEADLINE_SEC = 3 * 60 * 60;
constexpr UInt32 ZK_MAX_FALLBACK_SESSION_DEADLINE_SEC = 6 * 60 * 60;

/// How `connect_to_all_nodes` chooses among the nodes that answered; the availability zone is compared first.
enum class NodeSelectionPolicy : uint8_t
{
    LOAD_BALANCING,
    FEWEST_CONNECTIONS,
    FASTEST_CONNECT,
    LOWEST_LATENCY,
};

struct ZooKeeperArgs
{
    struct SessionLifetimeConfiguration
    {
        UInt32 min_sec = ZK_MIN_FALLBACK_SESSION_DEADLINE_SEC;
        UInt32 max_sec = ZK_MAX_FALLBACK_SESSION_DEADLINE_SEC;
        bool operator == (const SessionLifetimeConfiguration &) const = default;
    };
    ZooKeeperArgs(const Poco::Util::AbstractConfiguration & config, const String & config_name);

    /// hosts_string -- comma separated [secure://]host:port list
    ZooKeeperArgs(const String & hosts_string); /// NOLINT(google-explicit-constructor)
    ZooKeeperArgs() = default;
    /// Memberwise comparison. ZooKeeper::configChanged uses it to compare args parsed from
    /// config; any field below that is set out-of-band (server settings, runtime session state
    /// such as last_zxid_seen) must be excluded from the comparison there, otherwise every
    /// config reload spuriously recreates the session.
    bool operator == (const ZooKeeperArgs &) const = default;

    String zookeeper_name = "zookeeper";
    String implementation = "zookeeper";
    Strings hosts;
    Strings availability_zones;
    String auth_scheme;
    DB::SecretString identity;
    String chroot;
    String sessions_path = "/clickhouse/sessions";
    String client_availability_zone;
    int32_t connection_timeout_ms = Coordination::DEFAULT_CONNECTION_TIMEOUT_MS;
    UInt64 num_connection_retries = 2;
    int32_t session_timeout_ms = Coordination::DEFAULT_SESSION_TIMEOUT_MS;
    int32_t operation_timeout_ms = Coordination::DEFAULT_OPERATION_TIMEOUT_MS;
    /// Max serialized request size in bytes on the client side; 0 == unlimited.
    UInt64 max_request_size = 0;
    bool enable_fault_injections_during_startup = false;
    double send_fault_probability = 0.0;
    double recv_fault_probability = 0.0;
    double send_sleep_probability = 0.0;
    double recv_sleep_probability = 0.0;
    UInt64 send_sleep_ms = 0;
    UInt64 recv_sleep_ms = 0;
    bool use_compression = false;
    bool pipelined_requests = true;
    bool use_xid_64 = false;
    bool pass_opentelemetry_tracing_context = false;
    bool prefer_local_availability_zone = false;
    bool availability_zone_autodetect = false;
    bool connect_to_all_nodes = false;
    UInt64 connect_to_all_nodes_wait_ms = 1000;
    NodeSelectionPolicy connect_to_all_nodes_policy = NodeSelectionPolicy::LOAD_BALANCING;
    DB::SecretString password;

    bool enforce_component_tracking = false;

    /// Linux nice value for the send and receive threads in ZooKeeper Client.
    Int32 send_receive_os_threads_nice_value = 0;

    struct PathAclInfo
    {
        Coordination::ACL acl;
        bool apply_to_children = false;

        bool operator==(const PathAclInfo &) const = default;
    };
    using PathAclMap = std::unordered_map<
        std::string,
        PathAclInfo,
        DB::StringHashForHeterogeneousLookup,
        DB::StringHashForHeterogeneousLookup::transparent_key_equal>;
    PathAclMap path_acls;

    SessionLifetimeConfiguration fallback_session_lifetime = {};
    DB::GetPriorityForLoadBalancing get_priority_load_balancing;

    int64_t last_zxid_seen = 0;

private:
    void initFromKeeperServerSection(const Poco::Util::AbstractConfiguration & config);
    void initFromKeeperSection(const Poco::Util::AbstractConfiguration & config, const std::string & config_name);
};

}
