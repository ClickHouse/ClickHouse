#include <Common/OpenTelemetryTracingContext.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>
#include <Common/ZooKeeper/ZooKeeperImpl.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/TestKeeper.h>

#include <Core/Settings.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/StringUtils.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/ShuffleHost.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/quoteString.h>
#include <Common/setThreadName.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadPool.h>
#include <Common/thread_local_rng.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/ServerUUID.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Parsers/StorageID.h>
#include <base/find_symbols.h>
#include <base/scope_guard.h>
#include <base/sort.h>

#include <Poco/Net/NetException.h>
#include <Poco/Net/DNS.h>
#include <Poco/Util/LayeredConfiguration.h>

#include <chrono>
#include <condition_variable>
#include <functional>
#include <limits>
#include <mutex>
#include <optional>
#include <random>
#include <ranges>
#include <set>
#include <unordered_map>
#include <vector>

#include <fmt/ranges.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int CANNOT_SCHEDULE_TASK;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int REPLICA_ALREADY_EXISTS;
    extern const int NO_ELEMENTS_IN_CONFIG;
    extern const int EXCESSIVE_ELEMENT_IN_CONFIG;
}

namespace Setting
{
    extern const SettingsFloat opentelemetry_start_trace_probability;
    extern const SettingsFloatAuto opentelemetry_start_keeper_trace_probability;
}

namespace FailPoints
{
    extern const char keeper_fault_on_watch_request[];
}
}


namespace zkutil
{

namespace
{
    /// Fail point that fails all requests with watches but allows requests without watches.
    bool shouldInjectWatchFault(const Coordination::WatchCallbackPtrOrEventPtr & watch_callback)
    {
        if (!watch_callback)
            return false;
        bool inject = false;
        fiu_do_on(DB::FailPoints::keeper_fault_on_watch_request, { inject = true; });
        return inject;
    }

    float calculateOpenTelemetryProbability()
    {
        const auto global_context = DB::Context::getGlobalContextInstance();
        if (!global_context)
            return 0.0f;

        const auto & settings = global_context->getSettingsRef();
        return settings[DB::Setting::opentelemetry_start_keeper_trace_probability].is_auto
            ? settings[DB::Setting::opentelemetry_start_trace_probability].value
            : settings[DB::Setting::opentelemetry_start_keeper_trace_probability].base;
    }

    void maybeSetSpanStatus(std::optional<DB::OpenTelemetry::SpanHolder> & maybe_span, Coordination::Error code)
    {
        if (!maybe_span)
            return;

        if (code == Coordination::Error::ZOK)
            maybe_span->status_code = DB::OpenTelemetry::SpanStatus::OK;
        else
        {
            maybe_span->status_code = DB::OpenTelemetry::SpanStatus::ERROR;
            maybe_span->status_message = std::string(Coordination::errorMessage(code));
        }
    }

    constexpr std::string_view zookeeper_config_path = "/zookeeper/config";

    using ClusterMembers = std::set<String>;

    /// The members `server.<id>=<endpoint>` of a cluster configuration, without the role and the priority, which change
    /// by reconfiguration: ClickHouse Keeper writes them after the first `;`, ZooKeeper writes the role before it.
    ClusterMembers getClusterMembers(std::string_view config)
    {
        std::vector<std::string_view> lines;
        splitInto<'\n'>(lines, config);

        ClusterMembers members;
        for (auto line : lines)
        {
            line = trimWhitespace(line);
            if (!line.starts_with("server."))
                continue;

            auto member = line.substr(0, line.find(';'));
            for (std::string_view role : {":participant", ":observer"})
                if (member.ends_with(role))
                    member.remove_suffix(role.size());
            members.emplace(member);
        }
        return members;
    }

    struct ServerStats
    {
        bool is_clickhouse_keeper = false;
        UInt64 connections = 0;
        double avg_latency_ms = 0;
    };

    ServerStats getServerStats(const ShuffleHost & node, const ZooKeeperArgs & args)
    {
        String response;
        /// As many tries as a session: a failed one drops the host from the DNS cache, so a node at a new address is found.
        for (UInt64 try_no = 0;; ++try_no)
        {
            try
            {
                response = Coordination::sendFourLetterWordCommand(
                    node,
                    "srvr",
                    static_cast<Poco::Timespan::TimeDiff>(args.connection_timeout_ms) * 1000,
                    static_cast<Poco::Timespan::TimeDiff>(args.operation_timeout_ms) * 1000);
                break;
            }
            catch (...)
            {
                if (try_no >= args.num_connection_retries)
                    throw;
            }
        }
        const auto tokens = Coordination::parseFourLetterWordResponse(response, ": ");

        ServerStats stats;
        stats.is_clickhouse_keeper = tokens.contains("ClickHouse Keeper version");

        bool parsed = false;
        const auto connections = tokens.find("Connections");
        const auto latency = tokens.find("Latency min/avg/max");
        if (connections != tokens.end() && latency != tokens.end())
        {
            std::vector<std::string_view> latencies;
            splitInto<'/'>(latencies, latency->second);
            parsed = latencies.size() == 3 && DB::tryParse(stats.connections, connections->second)
                && DB::tryParse(stats.avg_latency_ms, latencies[1]);
        }

        if (!parsed)
            throw KeeperException(
                Coordination::Error::ZMARSHALLINGERROR, "Unexpected answer to `srvr` from {}: '{}'", node.host, response);
        return stats;
    }

    ClusterMembers getClusterConfig(Coordination::ZooKeeper & session, const ShuffleHost & node, bool is_clickhouse_keeper)
    {
        const std::string_view path = is_clickhouse_keeper ? DB::keeper_config_path : zookeeper_config_path;

        auto config = session.tryGetClusterConfig(path);
        if (!config)
            throw KeeperException(
                Coordination::Error::ZBADARGUMENTS, "ZooKeeper node {} does not report its cluster configuration at `{}`", node.host, path);

        ClusterMembers members = getClusterMembers(*config);
        /// A standalone ZooKeeper server leaves its configuration empty: it is a cluster of one.
        if (members.empty())
            members.emplace(node.host);
        return members;
    }

    void checkSameCluster(const ShuffleHost & lhs_node, const ClusterMembers & lhs, const ShuffleHost & rhs_node, const ClusterMembers & rhs)
    {
        if (lhs != rhs)
            throw KeeperException(
                Coordination::Error::ZCONNECTIONLOSS,
                "ZooKeeper nodes {} and {} report different cluster configurations, refusing to use any of them: '{}' and '{}'",
                lhs_node.host,
                rhs_node.host,
                fmt::join(lhs, ", "),
                fmt::join(rhs, ", "));
    }

    struct AcceptedCluster
    {
        std::set<String> hosts;
        ClusterMembers members;
    };

    /// `<zookeeper>` and `<keeper>` are two names for the section of one connection.
    String getConnectionName(const ZooKeeperArgs & args)
    {
        return args.zookeeper_name == "keeper" ? "zookeeper" : args.zookeeper_name;
    }

    /// The cluster each connection accepted, by `getConnectionName`: it outlives the client, while the configured hosts stay the same.
    std::mutex accepted_clusters_mutex;
    std::unordered_map<String, AcceptedCluster> accepted_clusters TSA_GUARDED_BY(accepted_clusters_mutex);

    /// The membership may change by reconfiguration between two sessions, so a later session has to share a server only.
    void checkSharesServer(const ZooKeeperArgs & args, const ShuffleHost & node, const ClusterMembers & members)
    {
        ClusterMembers accepted;
        {
            std::lock_guard lock(accepted_clusters_mutex);
            auto it = accepted_clusters.find(getConnectionName(args));
            if (it == accepted_clusters.end() || it->second.hosts != std::set<String>(args.hosts.begin(), args.hosts.end()))
                return;
            accepted = it->second.members;
        }

        if (std::ranges::none_of(members, [&](const String & member) { return accepted.contains(member); }))
            throw KeeperException(
                Coordination::Error::ZCONNECTIONLOSS,
                "ZooKeeper node {} reports cluster configuration '{}' that shares no server with the cluster of the previous session '{}', "
                "refusing to use it",
                node.host,
                fmt::join(members, ", "),
                fmt::join(accepted, ", "));
    }

    ShuffleHost::AvailabilityZoneInfo
    getAvailabilityZoneInfo(const ZooKeeperArgs & args, const Strings & availability_zones, size_t index)
    {
        if (args.client_availability_zone.empty() || availability_zones[index].empty())
            return ShuffleHost::UNKNOWN;
        return availability_zones[index] == args.client_availability_zone ? ShuffleHost::SAME : ShuffleHost::OTHER;
    }
}

const int CreateMode::Persistent = 0;
const int CreateMode::Ephemeral = 1;
const int CreateMode::PersistentSequential = 2;
const int CreateMode::EphemeralSequential = 3;


static void check(Coordination::Error code, const std::string & path)
{
    if (code != Coordination::Error::ZOK)
        throw KeeperException::fromPath(code, path);
}

static UInt64 getSecondsUntilReconnect(const ZooKeeperArgs & args)
{
    std::uniform_int_distribution<UInt32> fallback_session_lifetime_distribution
        {
            args.fallback_session_lifetime.min_sec,
            args.fallback_session_lifetime.max_sec,
        };
    UInt32 session_lifetime_seconds = fallback_session_lifetime_distribution(thread_local_rng);
    return session_lifetime_seconds;
}


template <typename T>
bool ZooKeeper::waitForFutureWithProgress(std::future<T> & future) const
{
    using clock = std::chrono::steady_clock;
    const auto timeout = std::chrono::milliseconds(args.session_timeout_ms);

    /// Hard cap: bound how long any single request can wait, even when global progress
    /// keeps flowing. Catches genuinely stuck requests on an otherwise healthy session
    /// (e.g. a request lost by the server while heartbeats and other responses arrive).
    const auto hard_deadline = clock::now() + 3 * timeout;

    for (;;)
    {
        Int64 last_seen_timestamp_us = impl->getLastReceivedTimestamp();

        if (future.wait_for(timeout) == std::future_status::ready)
            return true;

        if (clock::now() >= hard_deadline)
        {
            LOG_WARNING(log, "Request stuck for over {} ms despite global progress — giving up. "
                "This usually indicates a lost request on an otherwise healthy session.",
                3 * args.session_timeout_ms);
            return false;
        }

        /// Did the server make progress (any received data) during our wait?
        if (impl->getLastReceivedTimestamp() > last_seen_timestamp_us)
            continue;  /// yes — wait another full session_timeout

        return false;  /// no progress for full session_timeout — give up
    }
}


void ZooKeeper::updateAvailabilityZones()
{
    ShuffleHosts shuffled_hosts = shuffleHosts();

    for (const auto & node : shuffled_hosts)
    {
        try
        {
            ShuffleHosts single_node{node};
            auto tmp_impl = std::make_unique<Coordination::ZooKeeper>(
                single_node, args, zk_log, aggregated_zookeeper_log, /*notify_session_expiry_*/ false);
            auto idx = node.original_index;
            availability_zones[idx] = tmp_impl->tryGetAvailabilityZone();
            LOG_TEST(log, "Got availability zone for {}: {}", args.hosts[idx], availability_zones[idx]);
        }
        catch (...)
        {
            DB::tryLogCurrentException(log, "Failed to get availability zone for " + node.host);
        }
    }
    LOG_DEBUG(log, "Updated availability zones: [{}]", fmt::join(availability_zones, ", "));
}

std::unique_ptr<Coordination::IKeeper> ZooKeeper::connectToAllNodes(ShuffleHosts & shuffled_hosts)
{
    struct Candidate
    {
        std::unique_ptr<Coordination::ZooKeeper> session;
        ServerStats stats;
        UInt64 connect_time_us = 0;
        ClusterMembers members;
        String availability_zone;
    };

    struct State
    {
        std::mutex mutex;
        std::condition_variable cv;
        /// By the index of the host in `args.hosts`.
        std::vector<std::optional<Candidate>> candidates;
        Strings errors;
        size_t num_finished = 0;
        std::optional<std::chrono::steady_clock::time_point> first_connected_at;
        bool node_chosen = false;
    };

    auto state = std::make_shared<State>();
    state->candidates.resize(args.hosts.size());
    state->errors.resize(args.hosts.size());

    /// A connection that is established later is closed by its own thread: a blocking connect cannot be cancelled.
    SCOPE_EXIT({
        std::lock_guard lock(state->mutex);
        state->node_chosen = true;
    });

    for (const auto & node : shuffled_hosts)
    {
        const bool read_availability_zone = args.availability_zone_autodetect && availability_zones[node.original_index].empty();
        auto connect =
            [state, node, read_availability_zone, args_ = args, zk_log_ = zk_log, aggregated_zookeeper_log_ = aggregated_zookeeper_log]
            {
                DB::setThreadName(DB::ThreadName::ZOOKEEPER_CONNECT);
                auto component_guard = Coordination::setCurrentComponent("ZooKeeper::connectToAllNodes");

                std::optional<Candidate> candidate;
                String error;
                try
                {
                    /// Before the session, so that the statistics of the node do not include our own requests.
                    ServerStats stats = getServerStats(node, args_);

                    Stopwatch watch;
                    auto session = std::make_unique<Coordination::ZooKeeper>(
                        ShuffleHosts{node}, args_, zk_log_, aggregated_zookeeper_log_, /*notify_session_expiry_*/ false);
                    UInt64 connect_time_us = watch.elapsedMicroseconds();

                    ClusterMembers members = getClusterConfig(*session, node, stats.is_clickhouse_keeper);
                    String availability_zone;
                    if (read_availability_zone && stats.is_clickhouse_keeper)
                        availability_zone = session->tryGetAvailabilityZone();

                    candidate = Candidate{std::move(session), stats, connect_time_us, std::move(members), std::move(availability_zone)};
                }
                catch (...)
                {
                    error = DB::getCurrentExceptionMessage(/*with_stacktrace*/ false);
                }

                std::unique_lock lock(state->mutex);
                if (state->node_chosen)
                {
                    lock.unlock();
                    if (candidate)
                        candidate->session->finalize("Connected after another ZooKeeper node was chosen");
                    return;
                }

                if (candidate && !state->first_connected_at)
                    state->first_connected_at = std::chrono::steady_clock::now();
                state->candidates[node.original_index] = std::move(candidate);
                state->errors[node.original_index] = std::move(error);
                ++state->num_finished;
                state->cv.notify_all();
            };

        try
        {
            ThreadFromGlobalPool(std::move(connect)).detach();
        }
        catch (...)
        {
            /// Callers retry only Keeper hardware errors, so a node whose thread cannot start fails like a lost connection.
            if (DB::getCurrentExceptionCode() != DB::ErrorCodes::CANNOT_SCHEDULE_TASK)
                throw;
            std::lock_guard lock(state->mutex);
            state->errors[node.original_index] = DB::getCurrentExceptionMessage(/*with_stacktrace*/ false);
            ++state->num_finished;
        }
    }

    std::vector<std::optional<Candidate>> candidates;
    Strings errors;
    {
        std::unique_lock lock(state->mutex);
        auto all_finished = [&] { return state->num_finished == shuffled_hosts.size(); };
        state->cv.wait(lock, [&] { return all_finished() || state->first_connected_at.has_value(); });
        if (state->first_connected_at)
        {
            /// Every connection is bounded by its timeouts, so a longer wait is the same as waiting for all of them.
            const std::chrono::milliseconds wait_time(std::min<UInt64>(args.connect_to_all_nodes_wait_ms, std::numeric_limits<Int32>::max()));
            state->cv.wait_until(lock, *state->first_connected_at + wait_time, all_finished);
        }

        state->node_chosen = true;
        candidates = std::move(state->candidates);
        errors = std::move(state->errors);
    }

    String fail_reasons;
    const ShuffleHost * first_node = nullptr;
    for (const auto & node : shuffled_hosts)
    {
        const auto & candidate = candidates[node.original_index];
        if (!candidate)
        {
            const String & error = errors[node.original_index];
            if (error.empty())
                fail_reasons += fmt::format("\n{}: no answer within {} ms", node.host, args.connect_to_all_nodes_wait_ms);
            else
                fail_reasons += fmt::format("\n{}: {}", node.host, error);
            continue;
        }

        if (!first_node)
            first_node = &node;
        else
            checkSameCluster(*first_node, candidates[first_node->original_index]->members, node, candidate->members);
    }

    if (!first_node)
        throw KeeperException(
            Coordination::Error::ZCONNECTIONLOSS, "All connection tries failed while connecting to ZooKeeper. nodes: {}", fail_reasons);

    checkSharesServer(args, *first_node, candidates[first_node->original_index]->members);

    bool availability_zones_detected = false;
    for (size_t i = 0; i < candidates.size(); ++i)
    {
        if (candidates[i] && !candidates[i]->availability_zone.empty())
        {
            availability_zones[i] = candidates[i]->availability_zone;
            availability_zones_detected = true;
        }
    }

    if (availability_zones_detected)
    {
        LOG_DEBUG(log, "Updated availability zones: [{}]", fmt::join(availability_zones, ", "));
        for (auto & node : shuffled_hosts)
            node.az_info = getAvailabilityZoneInfo(args, availability_zones, node.original_index);
        ::sort(shuffled_hosts.begin(), shuffled_hosts.end(), ShuffleHost::compare);
    }

    auto get_metric = [&](const Candidate & candidate)
    {
        double metric = 0;
        switch (args.connect_to_all_nodes_policy)
        {
            case NodeSelectionPolicy::LOAD_BALANCING:
                break;
            case NodeSelectionPolicy::FEWEST_CONNECTIONS:
                metric = static_cast<double>(candidate.stats.connections);
                break;
            case NodeSelectionPolicy::FASTEST_CONNECT:
                metric = static_cast<double>(candidate.connect_time_us);
                break;
            case NodeSelectionPolicy::LOWEST_LATENCY:
                metric = candidate.stats.avg_latency_ms;
                break;
        }
        return metric;
    };

    auto get_key = [&](const ShuffleHost & node)
    { return std::tuple(node.az_info, get_metric(*candidates[node.original_index]), node.priority, node.random); };

    const ShuffleHost * chosen_node = nullptr;
    for (const auto & node : shuffled_hosts)
    {
        const auto & candidate = candidates[node.original_index];
        if (!candidate)
            continue;

        if (candidate->session->isExpired())
            fail_reasons += fmt::format("\n{}: the session was lost while waiting for the other nodes", node.host);
        else if (!chosen_node || get_key(node) < get_key(*chosen_node))
            chosen_node = &node;
    }

    if (!chosen_node)
        throw KeeperException(Coordination::Error::ZCONNECTIONLOSS, "Lost every ZooKeeper node that answered. nodes: {}", fail_reasons);

    Candidate & chosen = *candidates[chosen_node->original_index];
    for (auto & candidate : candidates)
        if (candidate && &*candidate != &chosen)
            candidate->session->finalize("Another ZooKeeper node was chosen");

    chosen.session->enableSessionExpiryNotification();
    {
        std::lock_guard lock(accepted_clusters_mutex);
        accepted_clusters[getConnectionName(args)] = AcceptedCluster{{args.hosts.begin(), args.hosts.end()}, chosen.members};
    }

    LOG_INFO(
        log,
        "{} of {} ZooKeeper nodes answered, chose {} by policy {} (connections: {}, average latency: {} ms, connect time: {} us){}",
        std::ranges::count_if(candidates, [](const auto & candidate) { return candidate.has_value(); }),
        shuffled_hosts.size(),
        chosen_node->host,
        args.connect_to_all_nodes_policy,
        chosen.stats.connections,
        chosen.stats.avg_latency_ms,
        chosen.connect_time_us,
        fail_reasons);

    return std::move(chosen.session);
}

void ZooKeeper::init(ZooKeeperArgs args_, std::unique_ptr<Coordination::IKeeper> existing_impl)
{
    args = std::move(args_);
    log = getLogger("ZooKeeper");

    if (existing_impl)
    {
        chassert(args.implementation == "zookeeper");
        impl = std::move(existing_impl);
        LOG_INFO(log, "Switching to connection to a more optimal node {}", impl->getConnectedHostPort());
    }
    else if (args.implementation == "zookeeper")
    {
        if (args.hosts.empty())
            throw KeeperException::fromMessage(Coordination::Error::ZBADARGUMENTS, "No hosts passed to ZooKeeper constructor.");

        chassert(args.availability_zones.size() == args.hosts.size());
        const bool connect_to_all_nodes = args.connect_to_all_nodes;
        if (availability_zones.empty())
        {
            /// availability_zones is empty on server startup or after config reloading
            /// We will keep the az info when starting new sessions
            availability_zones = args.availability_zones;

            LOG_TEST(
                log,
                "Availability zones from config: [{}], client: {}",
                fmt::join(availability_zones | std::views::transform([](auto s) { return DB::quoteString(s); }), ", "),
                DB::quoteString(args.client_availability_zone));

            /// `connectToAllNodes` reads them while connecting.
            if (args.availability_zone_autodetect && !connect_to_all_nodes)
                updateAvailabilityZones();
        }
        chassert(availability_zones.size() == args.hosts.size());

        /// Shuffle the hosts to distribute the load among ZooKeeper nodes.
        ShuffleHosts shuffled_hosts = shuffleHosts();

        if (connect_to_all_nodes)
            impl = connectToAllNodes(shuffled_hosts);
        else
        {
            impl = std::make_unique<Coordination::ZooKeeper>(shuffled_hosts, args, zk_log, aggregated_zookeeper_log);
            /// This session checked no cluster, so the next one has no cluster to share a server with.
            std::lock_guard lock(accepted_clusters_mutex);
            accepted_clusters.erase(getConnectionName(args));
        }
        auto node_idx = impl->getConnectedNodeIdx();

        if (args.chroot.empty())
            LOG_TRACE(log, "Initialized, hosts: {}", fmt::join(args.hosts, ","));
        else
            LOG_TRACE(log, "Initialized, hosts: {}, chroot: {}", fmt::join(args.hosts, ","), args.chroot);

        bool respect_az = args.prefer_local_availability_zone && !args.client_availability_zone.empty();
        bool connected_to_suboptimal_node = false;
        bool may_benefit_from_reconnecting = false;
        ShuffleHosts optimal_hosts{shuffled_hosts[0]};
        if (connect_to_all_nodes)
        {
            /// A better node ranks before the connected one by the availability zone, then (`load_balancing` only) by the priority.
            const bool by_priority = args.connect_to_all_nodes_policy == NodeSelectionPolicy::LOAD_BALANCING;
            auto rank = [&](const ShuffleHost & host) { return std::pair(host.az_info, by_priority ? host.priority.value : 0); };
            optimal_hosts.clear();
            if (node_idx)
            {
                const ShuffleHost & connected
                    = *std::ranges::find(shuffled_hosts, static_cast<UInt8>(*node_idx), &ShuffleHost::original_index);
                for (const auto & host : shuffled_hosts)
                    if (rank(host) < rank(connected))
                        optimal_hosts.push_back(host);
            }
            connected_to_suboptimal_node = !optimal_hosts.empty();
            may_benefit_from_reconnecting = respect_az || (by_priority && args.get_priority_load_balancing.hasOptimalNode());
        }
        else
        {
            /// If the balancing strategy has an optimal node then it will be the first in the list
            connected_to_suboptimal_node = node_idx && static_cast<UInt8>(*node_idx) != shuffled_hosts[0].original_index;
            may_benefit_from_reconnecting = respect_az || args.get_priority_load_balancing.hasOptimalNode();
        }
        if (connected_to_suboptimal_node && may_benefit_from_reconnecting)
        {
            auto reconnect_timeout_sec = getSecondsUntilReconnect(args);
            LOG_DEBUG(log, "Connected to a suboptimal ZooKeeper host ({}, index {})."
                           " To preserve balance in ZooKeeper usage, this ZooKeeper session will expire in {} seconds",
                      impl->getConnectedHostPort(), *node_idx, reconnect_timeout_sec);

            auto reconnect_task_holder = DB::Context::getGlobalContextInstance()->getSchedulePool()->createTask(DB::StorageID::createEmpty(), "ZKReconnect", [this, optimal_hosts, connect_to_all_nodes]()
            {
                auto component_guard = Coordination::setCurrentComponent("ZooKeeper::reconnect");
                try
                {
                    LOG_DEBUG(
                        log,
                        "Trying to connect to a more optimal node {}",
                        fmt::join(optimal_hosts | std::views::transform([](const ShuffleHost & host) { return host.host; }), ", "));
                    auto new_impl = std::make_unique<Coordination::ZooKeeper>(
                        optimal_hosts, args, zk_log, aggregated_zookeeper_log, /*notify_session_expiry_*/ false);
                    auto new_node_idx = new_impl->getConnectedNodeIdx();
                    chassert(new_node_idx.has_value());
                    const ShuffleHost & optimal_host
                        = *std::ranges::find(optimal_hosts, static_cast<UInt8>(*new_node_idx), &ShuffleHost::original_index);
                    if (connect_to_all_nodes)
                    {
                        /// The next session connects to all nodes, checks them and chooses one by the policy.
                        const ServerStats stats = getServerStats(optimal_host, args);
                        getClusterConfig(*new_impl, optimal_host, stats.is_clickhouse_keeper);
                        impl->finalize("A more optimal node is available");
                        return;
                    }

                    /// Maybe the node was unavailable when getting AZs first time, update just in case
                    if (args.availability_zone_autodetect && availability_zones[*new_node_idx].empty())
                    {
                        availability_zones[*new_node_idx] = new_impl->tryGetAvailabilityZone();
                        LOG_DEBUG(log, "Got availability zone for {}: {}", optimal_host.host, availability_zones[*new_node_idx]);
                    }

                    new_impl->enableSessionExpiryNotification();
                    optimal_impl = std::move(new_impl);
                    impl->finalize("Connected to a more optimal node");
                }
                catch (...)
                {
                    LOG_WARNING(log, "Failed to connect to a more optimal ZooKeeper, will try again later: {}", DB::getCurrentExceptionMessage(/*with_stacktrace*/ false));
                    (*reconnect_task)->scheduleAfter(getSecondsUntilReconnect(args) * 1000);
                }
            });
            reconnect_task = std::make_unique<DB::BackgroundSchedulePoolTaskHolder>(std::move(reconnect_task_holder));
            (*reconnect_task)->activate();
            (*reconnect_task)->scheduleAfter(reconnect_timeout_sec * 1000);
        }
    }
    else if (args.implementation == "testkeeper")
    {
        impl = std::make_unique<Coordination::TestKeeper>(args);
    }
    else
    {
        throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED, "Unknown implementation of coordination service: {}", args.implementation);
    }

    if (!args.chroot.empty())
    {
        /// Here we check that zk root exists.
        /// This check is clumsy. The reason is we do this request under common mutex, and never want to hung here.
        /// Otherwise, all threads which need zk will wait for this mutex eternally.
        ///
        /// Usually, this was possible in case of memory limit exception happened inside zk implementation.
        /// This should not happen now, when memory tracker is disabled.
        /// But let's keep it just in case (it is also easy to backport).
        auto future = asyncExists("/");
        auto res = future.wait_for(std::chrono::milliseconds(args.operation_timeout_ms));
        if (res != std::future_status::ready)
            throw KeeperException::fromMessage(Coordination::Error::ZOPERATIONTIMEOUT, "Cannot check if zookeeper root exists.");

        auto code = future.get().error;
        if (!(code == Coordination::Error::ZOK || code == Coordination::Error::ZNONODE))
            throw KeeperException::fromPath(code, "/");

        if (code == Coordination::Error::ZNONODE)
            throw KeeperException(Coordination::Error::ZNONODE, "ZooKeeper root doesn't exist. You should create root node {} before start.", args.chroot);
    }
}

ZooKeeper::~ZooKeeper()
{
    if (reconnect_task)
        (*reconnect_task)->deactivate();
}

ZooKeeper::ZooKeeper(
    ZooKeeperArgs args_,
    std::shared_ptr<DB::ZooKeeperLog> zk_log_,
    std::shared_ptr<DB::AggregatedZooKeeperLog> aggregated_zookeeper_log_)
    : opentelemetry_start_keeper_trace_probability(calculateOpenTelemetryProbability())
    , zk_log(std::move(zk_log_))
    , aggregated_zookeeper_log(std::move(aggregated_zookeeper_log_))
{
    init(std::move(args_), /*existing_impl*/ {});
}

ZooKeeper::ZooKeeper(std::unique_ptr<Coordination::IKeeper> existing_impl)
    : opentelemetry_start_keeper_trace_probability(calculateOpenTelemetryProbability())
{
    log = getLogger("ZooKeeper");
    impl = std::move(existing_impl);
}


ZooKeeper::ZooKeeper(
    const ZooKeeperArgs & args_,
    std::shared_ptr<DB::ZooKeeperLog> zk_log_,
    std::shared_ptr<DB::AggregatedZooKeeperLog> aggregated_zookeeper_log_,
    Strings availability_zones_,
    std::unique_ptr<Coordination::IKeeper> existing_impl)
    : availability_zones(std::move(availability_zones_))
    , opentelemetry_start_keeper_trace_probability(calculateOpenTelemetryProbability())
    , zk_log(std::move(zk_log_))
    , aggregated_zookeeper_log(std::move(aggregated_zookeeper_log_))
{
    if (availability_zones.size() != args_.hosts.size())
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Argument sizes mismatch: availability_zones count {} and hosts count {}",
                            availability_zones.size(), args_.hosts.size());
    init(args_, std::move(existing_impl));
}

ShuffleHosts ZooKeeper::shuffleHosts() const
{
    std::function<Priority(size_t index)> get_priority = args.get_priority_load_balancing.getPriorityFunc(
        args.get_priority_load_balancing.load_balancing, /* offset for first_or_random */ 0, args.hosts.size());
    ShuffleHosts shuffle_hosts;
    for (size_t i = 0; i < args.hosts.size(); ++i)
    {
        ShuffleHost shuffle_host;
        shuffle_host.host = args.hosts[i];
        shuffle_host.original_index = static_cast<UInt8>(i);

        shuffle_host.secure = startsWith(shuffle_host.host, "secure://");
        if (shuffle_host.secure)
            shuffle_host.host.erase(0, strlen("secure://"));

        shuffle_host.az_info = getAvailabilityZoneInfo(args, availability_zones, i);

        if (get_priority)
            shuffle_host.priority = get_priority(i);
        shuffle_host.randomize();
        shuffle_hosts.emplace_back(shuffle_host);
    }

    ::sort(shuffle_hosts.begin(), shuffle_hosts.end(), ShuffleHost::compare);

    return shuffle_hosts;
}


bool ZooKeeper::configChanged(const Poco::Util::AbstractConfiguration & config, const std::string & config_name) const
{
    ZooKeeperArgs new_args(config, config_name);

    // skip reload testkeeper cause it's for test and data in memory
    if (new_args.implementation == args.implementation && args.implementation == "testkeeper")
        return false;

    /// These fields are set out-of-band from server settings, not from the ZooKeeper XML config,
    /// so they won't be present in new_args parsed from config. Copy them over before comparing
    /// to avoid spurious "config changed" results.
    new_args.enforce_component_tracking = args.enforce_component_tracking;
    new_args.send_receive_os_threads_nice_value = args.send_receive_os_threads_nice_value;

    /// last_zxid_seen is runtime session state propagated by startNewSession, not configuration,
    /// so it is always 0 in new_args. Without this, the first config reload after any
    /// expiry-driven session replacement recreates the session even if the config is unchanged.
    new_args.last_zxid_seen = args.last_zxid_seen;

    return args != new_args;
}

Coordination::Error ZooKeeper::getChildrenImpl(const std::string & path, Strings & res,
                                   Coordination::Stat * stat,
                                   Coordination::WatchCallbackPtrOrEventPtr watch_callback,
                                   Coordination::ListRequestType list_request_type,
                                   bool with_stat,
                                   bool with_data)
{
    if (shouldInjectWatchFault(watch_callback))
        return Coordination::Error::ZCONNECTIONLOSS;

    std::optional<DB::OpenTelemetry::SpanHolder> maybe_span;
    if (sampleForOpenTelemetryTracing())
    {
        maybe_span.emplace(
            "zookeeper.list",
            DB::OpenTelemetry::SpanKind::CLIENT,
            std::vector<DB::OpenTelemetry::SpanAttribute>{
                {"zk.path", path},
            },
            /*create_trace_if_not_exists=*/ true
        );
        DB::OpenTelemetry::SetTraceFlagInCurrentContext(DB::OpenTelemetry::TRACE_FLAG_KEEPER_SPANS, true);
    }

    auto future_result = asyncTryGetChildrenNoThrow(path, watch_callback, list_request_type, with_stat, with_data);

    if (!waitForFutureWithProgress(future_result))
    {
        maybeSetSpanStatus(maybe_span, Coordination::Error::ZOPERATIONTIMEOUT);
        impl->finalize(fmt::format("Operation timeout on {} {} (no progress for {} ms)",
            Coordination::OpNum::List, path, args.session_timeout_ms));
        return Coordination::Error::ZOPERATIONTIMEOUT;
    }

    auto response = future_result.get();
    Coordination::Error code = response.error;

    maybeSetSpanStatus(maybe_span, code);

    if (code == Coordination::Error::ZOK)
    {
        res = response.names;
        if (stat)
            *stat = response.stat;
    }
    return code;
}

Strings ZooKeeper::getChildren(const std::string & path, Coordination::Stat * stat, const Coordination::EventPtr & watch, Coordination::ListRequestType list_request_type, bool with_stat, bool with_data)
{
    Strings res;
    check(tryGetChildren(path, res, stat, watch, list_request_type, with_stat, with_data), path);
    return res;
}

Strings ZooKeeper::getChildrenWatch(const std::string & path, Coordination::Stat * stat, Coordination::WatchCallbackPtrOrEventPtr watch_callback, Coordination::ListRequestType list_request_type, bool with_stat, bool with_data)
{
    Strings res;
    check(tryGetChildrenWatch(path, res, stat, watch_callback, list_request_type, with_stat, with_data), path);
    return res;
}

Coordination::Error ZooKeeper::tryGetChildren(
    const std::string & path,
    Strings & res,
    Coordination::Stat * stat,
    const Coordination::EventPtr & watch,
    Coordination::ListRequestType list_request_type,
    bool with_stat,
    bool with_data)
{
    return tryGetChildrenWatch(path, res, stat, watch, list_request_type, with_stat, with_data);
}

Coordination::Error ZooKeeper::tryGetChildrenWatch(
    const std::string & path,
    Strings & res,
    Coordination::Stat * stat,
    Coordination::WatchCallbackPtrOrEventPtr watch_callback,
    Coordination::ListRequestType list_request_type,
    bool with_stat,
    bool with_data)
{
    Coordination::Error code = getChildrenImpl(path, res, stat, watch_callback, list_request_type, with_stat, with_data);

    if (!(code == Coordination::Error::ZOK || code == Coordination::Error::ZNONODE))
        throw KeeperException::fromPath(code, path);

    return code;
}

Coordination::Error ZooKeeper::createImpl(const std::string & path, const std::string & data, int32_t mode, std::string & path_created)
{
    std::optional<DB::OpenTelemetry::SpanHolder> maybe_span;
    if (sampleForOpenTelemetryTracing())
    {
        maybe_span.emplace(
            "zookeeper.create",
            DB::OpenTelemetry::SpanKind::CLIENT,
            std::vector<DB::OpenTelemetry::SpanAttribute>{
                {"zk.path", path},
                {"zk.data.size_bytes", data.size()},
            },
            /*create_trace_if_not_exists=*/ true
        );
        DB::OpenTelemetry::SetTraceFlagInCurrentContext(DB::OpenTelemetry::TRACE_FLAG_KEEPER_SPANS, true);
    }

    auto future_result = asyncTryCreateNoThrow(path, data, mode);

    if (!waitForFutureWithProgress(future_result))
    {
        maybeSetSpanStatus(maybe_span, Coordination::Error::ZOPERATIONTIMEOUT);
        impl->finalize(fmt::format("Operation timeout on {} {} (no progress for {} ms)",
            Coordination::OpNum::Create, path, args.session_timeout_ms));
        return Coordination::Error::ZOPERATIONTIMEOUT;
    }

    auto response = future_result.get();
    Coordination::Error code = response.error;

    maybeSetSpanStatus(maybe_span, code);
    if (code == Coordination::Error::ZOK)
        path_created = response.path_created;
    return code;
}

std::string ZooKeeper::create(const std::string & path, const std::string & data, int32_t mode)
{
    std::string path_created;
    check(tryCreate(path, data, mode, path_created), path);
    return path_created;
}

Coordination::Error ZooKeeper::tryCreate(const std::string & path, const std::string & data, int32_t mode, std::string & path_created)
{
    Coordination::Error code = createImpl(path, data, mode, path_created);

    if (code == Coordination::Error::ZNOTREADONLY && exists(path))
        return Coordination::Error::ZNODEEXISTS;

    if (!(code == Coordination::Error::ZOK ||
          code == Coordination::Error::ZNONODE ||
          code == Coordination::Error::ZNODEEXISTS ||
          code == Coordination::Error::ZNOCHILDRENFOREPHEMERALS))
        throw KeeperException::fromPath(code, path);

    return code;
}

Coordination::Error ZooKeeper::tryCreate(const std::string & path, const std::string & data, int32_t mode)
{
    std::string path_created;
    return tryCreate(path, data, mode, path_created);
}

Int64 ZooKeeper::increment(const std::string & path, Int64 delta)
{
    Int64 value = 0;
    const auto code = tryIncrement(path, delta, value);
    if (code != Coordination::Error::ZOK)
        throw KeeperException::fromPath(code, path);
    return value;
}

Coordination::Error ZooKeeper::tryIncrement(const std::string & path, Int64 delta, Int64 & value)
{
    if (!isFeatureEnabled(DB::KeeperFeatureFlag::INCREMENT))
        throw KeeperException::fromMessage(
            Coordination::Error::ZUNIMPLEMENTED, "Keeper does not support the Increment request: the feature flag `increment` is not enabled");

    const Coordination::Requests requests{makeIncrementRequest(path, {}, delta)};
    Coordination::Responses responses;
    const auto code = tryMultiNoThrow(requests, responses);
    if (code == Coordination::Error::ZOK)
        value = dynamic_cast<const Coordination::IncrementResponse &>(*responses[0]).value;
    return code;
}

void ZooKeeper::createIfNotExists(const std::string & path, const std::string & data)
{
    std::string path_created;
    Coordination::Error code = createImpl(path, data, CreateMode::Persistent, path_created);

    if (code == Coordination::Error::ZOK || code == Coordination::Error::ZNODEEXISTS)
        return;
    if (code == Coordination::Error::ZNOTREADONLY && exists(path))
        return;
    throw KeeperException::fromPath(code, path);
}

void ZooKeeper::createAncestors(const std::string & path)
{
    size_t pos = 1;

    if (isFeatureEnabled(DB::KeeperFeatureFlag::CREATE_IF_NOT_EXISTS))
    {
        Coordination::Requests create_ops;

        while (true)
        {
            pos = path.find('/', pos);
            if (pos == std::string::npos)
                break;

            auto request = makeCreateRequest(path.substr(0, pos), "", CreateMode::Persistent, true);
            create_ops.emplace_back(request);

            ++pos;
        }

        Coordination::Responses responses;
        const auto & [code, failure_reason] = multiImpl(create_ops, responses, /*check_session_valid*/ false);

        if (code == Coordination::Error::ZOK)
            return;

        if (!failure_reason.empty())
            throw KeeperException::fromMessage(code, failure_reason);

        throw KeeperException::fromPath(code, path);
    }

    std::string data;
    std::string path_created; // Ignored
    std::vector<std::string> pending_nodes;

    size_t last_pos = path.rfind('/');
    if (last_pos == std::string::npos || last_pos == 0)
        return;
    std::string current_node = path.substr(0, last_pos);

    while (true)
    {
        Coordination::Error code = createImpl(current_node, data, CreateMode::Persistent, path_created);
        if (code == Coordination::Error::ZNONODE)
        {
            /// The parent node doesn't exist. Save the current node and try with the parent
            last_pos = current_node.rfind('/');
            if (last_pos == std::string::npos || last_pos == 0)
                throw KeeperException::fromPath(code, path);
            pending_nodes.emplace_back(std::move(current_node));
            current_node = path.substr(0, last_pos);
        }
        else if (code == Coordination::Error::ZOK || code == Coordination::Error::ZNODEEXISTS)
            break;
        else
            throw KeeperException::fromPath(code, path);
    }

    for (const std::string & pending : pending_nodes | std::views::reverse)
        createIfNotExists(pending, data);
}

void ZooKeeper::checkExistsAndGetCreateAncestorsOps(const std::string & path, Coordination::Requests & requests)
{
    std::vector<std::string> paths_to_check;
    size_t pos = 1;
    while (true)
    {
        pos = path.find('/', pos);
        if (pos == std::string::npos)
            break;
        paths_to_check.emplace_back(path.substr(0, pos));
        ++pos;
    }

    MultiExistsResponse response = exists(paths_to_check);

    for (size_t i = 0; i < paths_to_check.size(); ++i)
    {
        if (response[i].error != Coordination::Error::ZOK)
        {
            /// Ephemeral nodes cannot have children
            requests.emplace_back(makeCreateRequest(paths_to_check[i], "", CreateMode::Persistent));
        }
    }
}

Coordination::Error ZooKeeper::removeImpl(const std::string & path, int32_t version)
{
    std::optional<DB::OpenTelemetry::SpanHolder> maybe_span;
    if (sampleForOpenTelemetryTracing())
    {
        maybe_span.emplace(
            "zookeeper.remove",
            DB::OpenTelemetry::SpanKind::CLIENT,
            std::vector<DB::OpenTelemetry::SpanAttribute>{
                {"zk.path", path},
            },
            /*create_trace_if_not_exists=*/ true
        );
        DB::OpenTelemetry::SetTraceFlagInCurrentContext(DB::OpenTelemetry::TRACE_FLAG_KEEPER_SPANS, true);
    }

    auto future_result = asyncTryRemoveNoThrow(path, version);

    if (!waitForFutureWithProgress(future_result))
    {
        maybeSetSpanStatus(maybe_span, Coordination::Error::ZOPERATIONTIMEOUT);
        impl->finalize(fmt::format("Operation timeout on {} {} (no progress for {} ms)",
            Coordination::OpNum::Remove, path, args.session_timeout_ms));
        return Coordination::Error::ZOPERATIONTIMEOUT;
    }

    auto response = future_result.get();
    Coordination::Error code = response.error;

    maybeSetSpanStatus(maybe_span, code);

    return code;
}

void ZooKeeper::remove(const std::string & path, int32_t version)
{
    check(tryRemove(path, version), path);
}

Coordination::Error ZooKeeper::tryRemove(const std::string & path, int32_t version)
{
    Coordination::Error code = removeImpl(path, version);
    if (!(code == Coordination::Error::ZOK ||
          code == Coordination::Error::ZNONODE ||
          code == Coordination::Error::ZBADVERSION ||
          code == Coordination::Error::ZNOTEMPTY))
        throw KeeperException::fromPath(code, path);
    return code;
}

Coordination::Error ZooKeeper::existsImpl(const std::string & path, Coordination::Stat * stat, Coordination::WatchCallbackPtrOrEventPtr watch_callback)
{
    if (shouldInjectWatchFault(watch_callback))
        return Coordination::Error::ZCONNECTIONLOSS;

    std::optional<DB::OpenTelemetry::SpanHolder> maybe_span;
    if (sampleForOpenTelemetryTracing())
    {
        maybe_span.emplace(
            "zookeeper.exists",
            DB::OpenTelemetry::SpanKind::CLIENT,
            std::vector<DB::OpenTelemetry::SpanAttribute>{
                {"zk.path", path},
            },
            /*create_trace_if_not_exists=*/ true
        );
        DB::OpenTelemetry::SetTraceFlagInCurrentContext(DB::OpenTelemetry::TRACE_FLAG_KEEPER_SPANS, true);
    }

    auto future_result = asyncTryExistsNoThrow(path, watch_callback);

    if (!waitForFutureWithProgress(future_result))
    {
        maybeSetSpanStatus(maybe_span, Coordination::Error::ZOPERATIONTIMEOUT);
        impl->finalize(fmt::format("Operation timeout on {} {} (no progress for {} ms)",
            Coordination::OpNum::Exists, path, args.session_timeout_ms));
        return Coordination::Error::ZOPERATIONTIMEOUT;
    }

    auto response = future_result.get();
    Coordination::Error code = response.error;

    maybeSetSpanStatus(maybe_span, code);
    if (code == Coordination::Error::ZOK && stat)
        *stat = response.stat;

    return code;
}

bool ZooKeeper::exists(const std::string & path, Coordination::Stat * stat, const Coordination::EventPtr & watch)
{
    return existsWatch(path, stat, watch);
}

bool ZooKeeper::anyExists(const std::vector<std::string> & paths)
{
    auto exists_multi_response = exists(paths);
    for (size_t i = 0; i < exists_multi_response.size(); ++i)
    {
        if (exists_multi_response[i].error == Coordination::Error::ZOK)
            return true;
    }
    return false;
}

bool ZooKeeper::existsWatch(const std::string & path, Coordination::Stat * stat, Coordination::WatchCallbackPtrOrEventPtr watch_callback)
{
    Coordination::Error code = existsImpl(path, stat, watch_callback);

    if (!(code == Coordination::Error::ZOK || code == Coordination::Error::ZNONODE))
        throw KeeperException::fromPath(code, path);
    return code != Coordination::Error::ZNONODE;
}

Coordination::Error ZooKeeper::getImpl(
    const std::string & path, std::string & res, Coordination::Stat * stat, Coordination::WatchCallbackPtrOrEventPtr watch_callback)
{
    if (shouldInjectWatchFault(watch_callback))
        return Coordination::Error::ZCONNECTIONLOSS;

    std::optional<DB::OpenTelemetry::SpanHolder> maybe_span;
    if (sampleForOpenTelemetryTracing())
    {
        maybe_span.emplace(
            "zookeeper.get",
            DB::OpenTelemetry::SpanKind::CLIENT,
            std::vector<DB::OpenTelemetry::SpanAttribute>{
                {"zk.path", path},
            },
            /*create_trace_if_not_exists=*/ true
        );
        DB::OpenTelemetry::SetTraceFlagInCurrentContext(DB::OpenTelemetry::TRACE_FLAG_KEEPER_SPANS, true);
    }

    auto future_result = asyncTryGetNoThrow(path, watch_callback);

    if (!waitForFutureWithProgress(future_result))
    {
        maybeSetSpanStatus(maybe_span, Coordination::Error::ZOPERATIONTIMEOUT);
        impl->finalize(fmt::format("Operation timeout on {} {} (no progress for {} ms)",
            Coordination::OpNum::Get, path, args.session_timeout_ms));
        return Coordination::Error::ZOPERATIONTIMEOUT;
    }

    auto response = future_result.get();
    Coordination::Error code = response.error;

    maybeSetSpanStatus(maybe_span, code);
    if (code == Coordination::Error::ZOK)
    {
        res = response.data;
        if (stat)
            *stat = response.stat;
    }
    return code;
}

std::string ZooKeeper::get(const std::string & path, Coordination::Stat * stat, const Coordination::EventPtr & watch)
{
    Coordination::Error code = Coordination::Error::ZOK;
    std::string res;
    if (tryGet(path, res, stat, watch, &code))
        return res;
    throw KeeperException(code, "Can't get data for node '{}': node doesn't exist", path);
}

std::string ZooKeeper::getWatch(const std::string & path, Coordination::Stat * stat, Coordination::WatchCallbackPtrOrEventPtr watch_callback)
{
    Coordination::Error code = Coordination::Error::ZOK;
    std::string res;
    if (tryGetWatch(path, res, stat, watch_callback, &code))
        return res;
    throw KeeperException(code, "Can't get data for node '{}': node doesn't exist", path);
}

bool ZooKeeper::tryGet(
    const std::string & path,
    std::string & res,
    Coordination::Stat * stat,
    const Coordination::EventPtr & watch,
    Coordination::Error * return_code)
{
    return tryGetWatch(path, res, stat, watch, return_code);
}

bool ZooKeeper::tryGetWatch(
    const std::string & path,
    std::string & res,
    Coordination::Stat * stat,
    Coordination::WatchCallbackPtrOrEventPtr watch_callback,
    Coordination::Error * return_code)
{
    Coordination::Error code = getImpl(path, res, stat, watch_callback);

    if (!(code == Coordination::Error::ZOK || code == Coordination::Error::ZNONODE))
        throw KeeperException::fromPath(code, path);

    if (return_code)
        *return_code = code;

    return code == Coordination::Error::ZOK;

}

Coordination::Error ZooKeeper::setImpl(const std::string & path, const std::string & data,
                           int32_t version, Coordination::Stat * stat)
{
    std::optional<DB::OpenTelemetry::SpanHolder> maybe_span;
    if (sampleForOpenTelemetryTracing())
    {
        maybe_span.emplace(
            "zookeeper.set",
            DB::OpenTelemetry::SpanKind::CLIENT,
            std::vector<DB::OpenTelemetry::SpanAttribute>{
                {"zk.path", path},
                {"zk.data.size_bytes", data.size()},
            },
            /*create_trace_if_not_exists=*/ true
        );
        DB::OpenTelemetry::SetTraceFlagInCurrentContext(DB::OpenTelemetry::TRACE_FLAG_KEEPER_SPANS, true);
    }

    auto future_result = asyncTrySetNoThrow(path, data, version);

    if (!waitForFutureWithProgress(future_result))
    {
        maybeSetSpanStatus(maybe_span, Coordination::Error::ZOPERATIONTIMEOUT);
        impl->finalize(fmt::format("Operation timeout on {} {} (no progress for {} ms)",
            Coordination::OpNum::Set, path, args.session_timeout_ms));
        return Coordination::Error::ZOPERATIONTIMEOUT;
    }

    auto response = future_result.get();
    Coordination::Error code = response.error;

    maybeSetSpanStatus(maybe_span, code);
    if (code == Coordination::Error::ZOK && stat)
        *stat = response.stat;

    return code;
}

void ZooKeeper::set(const std::string & path, const std::string & data, int32_t version, Coordination::Stat * stat)
{
    check(trySet(path, data, version, stat), path);
}

void ZooKeeper::createOrUpdate(const std::string & path, const std::string & data, int32_t mode)
{
    Coordination::Error code = trySet(path, data, -1);
    if (code == Coordination::Error::ZNONODE)
    {
        create(path, data, mode);
    }
    else if (code != Coordination::Error::ZOK)
        throw KeeperException::fromPath(code, path);
}

Coordination::Error ZooKeeper::trySet(const std::string & path, const std::string & data,
                          int32_t version, Coordination::Stat * stat)
{
    Coordination::Error code = setImpl(path, data, version, stat);

    if (!(code == Coordination::Error::ZOK ||
          code == Coordination::Error::ZNONODE ||
          code == Coordination::Error::ZBADVERSION))
        throw KeeperException::fromPath(code, path);
    return code;
}


std::pair<Coordination::Error, std::string>
ZooKeeper::multiImpl(const Coordination::Requests & requests, Coordination::Responses & responses, bool check_session_valid)
{
    if (requests.empty())
        return {Coordination::Error::ZOK, ""};

    size_t total_size = 0;
    for (const auto & request : requests)
        total_size += request->bytesSize();

    std::optional<DB::OpenTelemetry::SpanHolder> maybe_span;
    if (sampleForOpenTelemetryTracing())
    {
        maybe_span.emplace(
            "zookeeper.multi",
            DB::OpenTelemetry::SpanKind::CLIENT,
            std::vector<DB::OpenTelemetry::SpanAttribute>{
                {"zk.subrequests.size", requests.size()},
                {"zk.subrequests.size_bytes", total_size},
            },
            /*create_trace_if_not_exists=*/ true
        );
        DB::OpenTelemetry::SetTraceFlagInCurrentContext(DB::OpenTelemetry::TRACE_FLAG_KEEPER_SPANS, true);
    }

    std::future<Coordination::MultiResponse> future_result;
    Coordination::Requests requests_with_check_session;
    if (check_session_valid)
    {
        requests_with_check_session = requests;
        addCheckSessionOp(requests_with_check_session);
        future_result = asyncTryMultiNoThrow(requests_with_check_session);
    }
    else
    {
        future_result = asyncTryMultiNoThrow(requests);
    }

    if (!waitForFutureWithProgress(future_result))
    {
        auto & request = *requests[0];
        maybeSetSpanStatus(maybe_span, Coordination::Error::ZOPERATIONTIMEOUT);
        impl->finalize(fmt::format(
            "Operation timeout on {} of {} requests (no progress for {} ms). First ({}): {}",
            Coordination::OpNum::Multi,
            requests.size(),
            args.session_timeout_ms,
            demangle(typeid(request).name()),
            request.getPath()));
        return {Coordination::Error::ZOPERATIONTIMEOUT, ""};
    }

    auto response = future_result.get();
    Coordination::Error code = response.error;
    responses = response.responses;

    std::string reason;

    if (check_session_valid)
    {
        if (Coordination::isUserError(code) && getFailedOpIndex(code, responses) == requests.size())
        {
            reason = fmt::format("Session was killed: {}", requests_with_check_session.back()->getPath());
            impl->finalize(reason);
            code = Coordination::Error::ZSESSIONMOVED;
        }
        responses.pop_back();
        /// Only a user error points at a failed operation, the last one is then failed too.
        chassert(!Coordination::isUserError(code) || responses.back()->error != Coordination::Error::ZOK);
    }

    maybeSetSpanStatus(maybe_span, code);
    if (maybe_span && code != Coordination::Error::ZOK && !reason.empty())
        maybe_span->status_message = reason;

    return {code, std::move(reason)};
}

Coordination::Responses ZooKeeper::multi(const Coordination::Requests & requests, bool check_session_valid)
{
    Coordination::Responses responses;
    const auto & [code, failure_reason] = multiImpl(requests, responses, check_session_valid);
    if (!failure_reason.empty())
        throw KeeperException::fromMessage(code, failure_reason);

    KeeperMultiException::check(code, requests, responses);
    return responses;
}

Coordination::Error ZooKeeper::tryMulti(const Coordination::Requests & requests, Coordination::Responses & responses, bool check_session_valid)
{
    const auto & [code, failure_reason] = multiImpl(requests, responses, check_session_valid);

    if (code != Coordination::Error::ZOK && !Coordination::isUserError(code))
    {
        if (!failure_reason.empty())
            throw KeeperException::fromMessage(code, failure_reason);

        throw KeeperException(code);
    }

    return code;
}

Coordination::Error ZooKeeper::syncImpl(const std::string & path, std::string & returned_path)
{
    std::optional<DB::OpenTelemetry::SpanHolder> maybe_span;
    if (sampleForOpenTelemetryTracing())
    {
        maybe_span.emplace(
            "zookeeper.sync",
            DB::OpenTelemetry::SpanKind::CLIENT,
            std::vector<DB::OpenTelemetry::SpanAttribute>{
                {"zk.path", path},
            },
            /*create_trace_if_not_exists=*/ true
        );
        DB::OpenTelemetry::SetTraceFlagInCurrentContext(DB::OpenTelemetry::TRACE_FLAG_KEEPER_SPANS, true);
    }

    auto future_result = asyncTrySyncNoThrow(path);

    if (!waitForFutureWithProgress(future_result))
    {
        maybeSetSpanStatus(maybe_span, Coordination::Error::ZOPERATIONTIMEOUT);
        impl->finalize(fmt::format("Operation timeout on {} {} (no progress for {} ms)",
            Coordination::OpNum::Sync, path, args.session_timeout_ms));
        return Coordination::Error::ZOPERATIONTIMEOUT;
    }

    auto response = future_result.get();
    Coordination::Error code = response.error;

    maybeSetSpanStatus(maybe_span, code);
    if (code == Coordination::Error::ZOK)
        returned_path = std::move(response.path);

    return code;
}

std::string ZooKeeper::sync(const std::string & path)
{
    std::string returned_path;
    check(syncImpl(path, returned_path), path);
    return returned_path;
}

Coordination::Error ZooKeeper::trySync(const std::string & path, std::string & returned_path)
{
    return syncImpl(path, returned_path);
}

void ZooKeeper::removeChildren(const std::string & path)
{
    Strings children = getChildren(path);
    while (!children.empty())
    {
        Coordination::Requests ops;
        for (size_t i = 0; i < MULTI_BATCH_SIZE && !children.empty(); ++i)
        {
            ops.emplace_back(makeRemoveRequest(joinZooKeeperPath(path, children.back()), -1));
            children.pop_back();
        }
        multi(ops);
    }
}


void ZooKeeper::removeChildrenRecursive(const std::string & path, RemoveException keep_child)
{
    Strings children = getChildren(path);
    while (!children.empty())
    {
        Coordination::Requests ops;
        for (size_t i = 0; i < MULTI_BATCH_SIZE && !children.empty(); ++i)
        {
            if (keep_child.path.empty() || keep_child.path != children.back()) [[likely]]
            {
                removeChildrenRecursive(joinZooKeeperPath(path, children.back()));
                ops.emplace_back(makeRemoveRequest(joinZooKeeperPath(path, children.back()), -1));
            }
            else if (keep_child.remove_subtree)
            {
                removeChildrenRecursive(joinZooKeeperPath(path, children.back()));
            }

            children.pop_back();
        }
        multi(ops);
    }
}

bool ZooKeeper::tryRemoveChildrenRecursive(
    const std::string & path, bool probably_flat, RemoveException keep_child, const std::function<void()> & throw_if_cancelled)
{
    Strings children;
    if (tryGetChildren(path, children) != Coordination::Error::ZOK)
        return false;

    bool removed_as_expected = true;
    while (!children.empty())
    {
        if (throw_if_cancelled)
            throw_if_cancelled();

        Coordination::Requests ops;
        Strings batch;
        ops.reserve(MULTI_BATCH_SIZE);
        batch.reserve(MULTI_BATCH_SIZE);
        for (size_t i = 0; i < MULTI_BATCH_SIZE && !children.empty(); ++i)
        {
            String child_path = joinZooKeeperPath(path, children.back());

            if (keep_child.path.empty() || keep_child.path != children.back()) [[likely]]
            {
                /// Will try to avoid recursive getChildren calls if child_path probably has no children.
                /// It may be extremely slow when path contain a lot of leaf children.
                if (!probably_flat)
                    tryRemoveChildrenRecursive(child_path, /*probably_flat=*/ false, RemoveException{}, throw_if_cancelled);

                batch.push_back(child_path);
                ops.emplace_back(zkutil::makeRemoveRequest(child_path, -1));
            }
            else if (keep_child.remove_subtree && !probably_flat)
            {
                tryRemoveChildrenRecursive(child_path, /*probably_flat=*/ false, RemoveException{}, throw_if_cancelled);
            }

            children.pop_back();
        }

        /// Try to remove the children with a faster method - in bulk. If this fails,
        /// this means someone is concurrently removing these children and we will have
        /// to remove them one by one.
        Coordination::Responses responses;
        if (tryMulti(ops, responses) == Coordination::Error::ZOK)
            continue;

        removed_as_expected = false;

        std::vector<zkutil::ZooKeeper::FutureRemove> futures;
        futures.reserve(batch.size());
        for (const std::string & child : batch)
            futures.push_back(asyncTryRemoveNoThrow(child, -1));

        for (size_t i = 0; i < batch.size(); ++i)
        {
            auto res = futures[i].get();
            if (res.error == Coordination::Error::ZOK)
                continue;
            if (res.error == Coordination::Error::ZNONODE)
                continue;

            if (res.error == Coordination::Error::ZNOTEMPTY)
            {
                if (probably_flat)
                {
                    /// It actually has children, let's remove them
                    tryRemoveChildrenRecursive(batch[i], /*probably_flat=*/ false, RemoveException{}, throw_if_cancelled);
                    tryRemove(batch[i]);
                }
                continue;
            }

            throw KeeperException::fromPath(res.error, batch[i]);
        }
    }
    return removed_as_expected;
}

void ZooKeeper::removeRecursive(const std::string & path, uint32_t remove_nodes_limit)
{
    if (!isFeatureEnabled(DB::KeeperFeatureFlag::REMOVE_RECURSIVE))
    {
        removeChildrenRecursive(path);
        remove(path);
        return;
    }

    check(tryRemoveRecursive(path, remove_nodes_limit), path);
}

Coordination::Error ZooKeeper::tryRemoveRecursive(const std::string & path, uint32_t remove_nodes_limit)
{
    const auto fallback_method = [&]
    {
        tryRemoveChildrenRecursive(path);
        return tryRemove(path);
    };

    if (!isFeatureEnabled(DB::KeeperFeatureFlag::REMOVE_RECURSIVE))
        return fallback_method();

    std::optional<DB::OpenTelemetry::SpanHolder> maybe_span;
    if (sampleForOpenTelemetryTracing())
    {
        maybe_span.emplace(
            "zookeeper.remove_recursive",
            DB::OpenTelemetry::SpanKind::CLIENT,
            std::vector<DB::OpenTelemetry::SpanAttribute>{
                {"zk.path", path},
            },
            /*create_trace_if_not_exists=*/ true
        );
        DB::OpenTelemetry::SetTraceFlagInCurrentContext(DB::OpenTelemetry::TRACE_FLAG_KEEPER_SPANS, true);
    }

    auto promise = std::make_shared<std::promise<Coordination::RemoveRecursiveResponse>>();
    auto future = promise->get_future();

    auto callback = [promise](const Coordination::RemoveRecursiveResponse & response) mutable
    {
        promise->set_value(response);
    };

    impl->removeRecursive(path, remove_nodes_limit, std::move(callback));

    if (!waitForFutureWithProgress(future))
    {
        maybeSetSpanStatus(maybe_span, Coordination::Error::ZOPERATIONTIMEOUT);
        impl->finalize(fmt::format("Operation timeout on {} {} (no progress for {} ms)",
            Coordination::OpNum::RemoveRecursive, path, args.session_timeout_ms));
        return Coordination::Error::ZOPERATIONTIMEOUT;
    }

    auto response = future.get();
    Coordination::Error code = response.error;

    if (code == Coordination::Error::ZNOTEMPTY)
        return fallback_method();

    maybeSetSpanStatus(maybe_span, code);

    return code;
}

Strings ZooKeeper::listRecursive(const std::string & path, uint32_t children_nodes_limit)
{
    Strings res;
    check(tryListRecursive(path, res, children_nodes_limit), path);
    return res;
}

Coordination::Error ZooKeeper::tryListRecursive(const std::string & path, Strings & res, uint32_t children_nodes_limit)
{
    std::optional<DB::OpenTelemetry::SpanHolder> maybe_span;
    if (sampleForOpenTelemetryTracing())
    {
        maybe_span.emplace(
            "zookeeper.get_children_recursive",
            DB::OpenTelemetry::SpanKind::CLIENT,
            std::vector<DB::OpenTelemetry::SpanAttribute>{
                {"zk.path", path},
            },
            /*create_trace_if_not_exists=*/ true
        );
        DB::OpenTelemetry::SetTraceFlagInCurrentContext(DB::OpenTelemetry::TRACE_FLAG_KEEPER_SPANS, true);
    }
    if (!isFeatureEnabled(DB::KeeperFeatureFlag::GET_CHILDREN_RECURSIVE))
        return Coordination::Error::ZBADARGUMENTS;

    auto promise = std::make_shared<std::promise<Coordination::ListRecursiveResponse>>();
    auto future = promise->get_future();

    auto callback = [promise](const Coordination::ListRecursiveResponse & response) mutable
    {
        promise->set_value(response);
    };

    impl->listRecursive(path, children_nodes_limit, std::move(callback));

    if (!waitForFutureWithProgress(future))
    {
        maybeSetSpanStatus(maybe_span, Coordination::Error::ZOPERATIONTIMEOUT);
        impl->finalize(fmt::format("Operation timeout on {} {} (no progress for {} ms)",
            Coordination::OpNum::ListRecursive, path, args.session_timeout_ms));
        return Coordination::Error::ZOPERATIONTIMEOUT;
    }

    auto response = future.get();
    Coordination::Error code = response.error;

    maybeSetSpanStatus(maybe_span, code);
    res = std::move(response.children);
    return code;
}

Coordination::Error ZooKeeper::getACLImpl(const std::string & path, Coordination::ACLs & res, Coordination::Stat * stat)
{
    std::optional<DB::OpenTelemetry::SpanHolder> maybe_span;
    if (sampleForOpenTelemetryTracing())
    {
        maybe_span.emplace(
            "zookeeper.get_acl",
            DB::OpenTelemetry::SpanKind::CLIENT,
            std::vector<DB::OpenTelemetry::SpanAttribute>{
                {"zk.path", path},
            },
            /*create_trace_if_not_exists=*/ true
        );
        DB::OpenTelemetry::SetTraceFlagInCurrentContext(DB::OpenTelemetry::TRACE_FLAG_KEEPER_SPANS, true);
    }

    auto future_result = asyncTryGetACLNoThrow(path);

    if (!waitForFutureWithProgress(future_result))
    {
        maybeSetSpanStatus(maybe_span, Coordination::Error::ZOPERATIONTIMEOUT);
        impl->finalize(fmt::format("Operation timeout on {} {} (no progress for {} ms)",
            Coordination::OpNum::GetACL, path, args.session_timeout_ms));
        return Coordination::Error::ZOPERATIONTIMEOUT;
    }

    auto response = future_result.get();
    Coordination::Error code = response.error;

    maybeSetSpanStatus(maybe_span, code);
    if (code == Coordination::Error::ZOK)
    {
        res = std::move(response.acl);
        if (stat)
            *stat = response.stat;
    }
    return code;
}

Coordination::ACLs ZooKeeper::getACL(const std::string & path, Coordination::Stat * stat)
{
    Coordination::ACLs acls;
    check(getACLImpl(path, acls, stat), path);
    return acls;
}

bool ZooKeeper::tryGetACL(const std::string & path, Coordination::ACLs & res, Coordination::Stat * stat, Coordination::Error * code)
{
    Coordination::Error response_code = getACLImpl(path, res, stat);

    if (!(response_code == Coordination::Error::ZOK || response_code == Coordination::Error::ZNONODE))
        throw KeeperException::fromPath(response_code, path);

    if (code)
        *code = response_code;

    return response_code == Coordination::Error::ZOK;
}

namespace
{
    struct WaitForDisappearState
    {
        std::atomic_int32_t code = 0;
        std::atomic_int32_t event_type = 0;
        Poco::Event event;
    };
    using WaitForDisappearStatePtr = std::shared_ptr<WaitForDisappearState>;
}

bool ZooKeeper::waitForDisappear(const std::string & path, const WaitCondition & condition, ProfileEvents::Event triggered_event)
{
    WaitForDisappearStatePtr state = std::make_shared<WaitForDisappearState>();

    auto callback = [state](const Coordination::GetResponse & response)
    {
        state->code = static_cast<int32_t>(response.error);
        if (state->code)
            state->event.set();
    };

    /// One callback per call: it captures this call's state.
    Coordination::WatchCallbackPtrOrEventPtr watch(std::make_shared<Coordination::WatchCallback>(
        [state](const Coordination::WatchResponse & response)
        {
            if (!state->code)
            {
                state->code = static_cast<int32_t>(response.error);
                if (!state->code)
                    state->event_type = response.type;
                state->event.set();
            }
        }));
    watch.setTriggeredEvent(triggered_event);

    /// do-while control structure to allow using this function in non-blocking
    /// fashion with a wait condition which returns false by the time this
    /// method is called.
    do
    {
        impl->get(path, callback, watch);

        if (!state->event.tryWait(1000))
            continue;

        /// Read the code once: every iteration issues a new `get` with the same callback, and a late response
        /// of an earlier `get` may overwrite the code at any moment, e.g. with `ZNONODE` right after the watch
        /// reported the deletion. Reading it twice could then pass the `ZNONODE` check and throw on the second read.
        const auto code = static_cast<Coordination::Error>(state->code.load(std::memory_order_seq_cst));

        if (code == Coordination::Error::ZNONODE)
            return true;

        if (code != Coordination::Error::ZOK)
            throw KeeperException::fromPath(code, path);

        if (state->event_type == Coordination::DELETED)
            return true;
    } while (!condition || !condition());

    return false;
}

void ZooKeeper::deleteEphemeralNodeIfContentMatches(const std::string & path, const std::string & fast_delete_if_equal_value)
{
    deleteEphemeralNodeIfContentMatches(path, [&fast_delete_if_equal_value](const std::string & actual_content)
    {
        return actual_content == fast_delete_if_equal_value;
    });
}

void ZooKeeper::deleteEphemeralNodeIfContentMatches(const std::string & path, std::function<bool(const std::string &)> condition)
{
    Coordination::EventPtr eph_node_disappeared = std::make_shared<Poco::Event>();
    String content;
    Coordination::Stat stat;
    if (!tryGet(path, content, &stat, eph_node_disappeared))
        return;

    if (condition(content))
    {
        auto code = tryRemove(path, stat.version);
        /// The node was rewritten after it was read, so the condition no longer describes it.
        if (code == Coordination::Error::ZBADVERSION)
            throw DB::Exception(
                DB::ErrorCodes::REPLICA_ALREADY_EXISTS,
                "Ephemeral node {} was rewritten while it was being removed. Node data when it was read: '{}'",
                path,
                content);
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNONODE)
            throw Coordination::Exception::fromPath(code, path);
    }
    else
    {
        LOG_WARNING(log, "Ephemeral node ('{}') already exists but it isn't owned by us. Will wait until it disappears", path);
        int32_t timeout_ms = 3 * args.session_timeout_ms;
        if (!eph_node_disappeared->tryWait(timeout_ms))
            throw DB::Exception(
                DB::ErrorCodes::REPLICA_ALREADY_EXISTS,
                "Ephemeral node {} still exists after {}s and is not owned by us: most likely another session "
                "still holds it, or a previous session's node has not expired yet. It can also mean that "
                "session_timeout_ms in the client's config differs from the server's. Node data: '{}'",
                path,
                timeout_ms / 1000,
                content);
    }
}

Coordination::ReconfigResponse ZooKeeper::reconfig(
    const std::string & joining,
    const std::string & leaving,
    const std::string & new_members,
    int32_t version)
{
    std::optional<DB::OpenTelemetry::SpanHolder> maybe_span;
    if (sampleForOpenTelemetryTracing())
    {
        maybe_span.emplace(
            "zookeeper.reconfig",
            DB::OpenTelemetry::SpanKind::CLIENT,
            std::vector<DB::OpenTelemetry::SpanAttribute>{},
            /*create_trace_if_not_exists=*/ true
        );
        DB::OpenTelemetry::SetTraceFlagInCurrentContext(DB::OpenTelemetry::TRACE_FLAG_KEEPER_SPANS, true);
    }

    auto future_result = asyncReconfig(joining, leaving, new_members, version);

    if (!waitForFutureWithProgress(future_result))
    {
        maybeSetSpanStatus(maybe_span, Coordination::Error::ZOPERATIONTIMEOUT);
        impl->finalize(fmt::format("Operation timeout on {} (no progress for {} ms)",
            Coordination::OpNum::Reconfig, args.session_timeout_ms));
        throw KeeperException(Coordination::Error::ZOPERATIONTIMEOUT);
    }

    auto response = future_result.get();

    maybeSetSpanStatus(maybe_span, response.error);

    return response;
}

ZooKeeperPtr ZooKeeper::create(ZooKeeperArgs args_, std::shared_ptr<DB::ZooKeeperLog> zk_log_, std::shared_ptr<DB::AggregatedZooKeeperLog> aggregated_zookeeper_log_)
{
    auto res = std::shared_ptr<ZooKeeper>(new ZooKeeper(std::move(args_), std::move(zk_log_), std::move(aggregated_zookeeper_log_)));
    res->initSession();
    return res;
}

ZooKeeperPtr ZooKeeper::createFromImpl(std::function<std::unique_ptr<Coordination::IKeeper>()> factory)
{
    auto res = std::shared_ptr<ZooKeeper>(new ZooKeeper(factory()));
    res->args.zookeeper_name = "internal";
    res->impl_factory = std::move(factory);
    res->initSession();
    return res;
}

ZooKeeperPtr ZooKeeper::startNewSession() const
{
    if (reconnect_task)
        (*reconnect_task)->deactivate();

    if (impl_factory)
    {
        auto res = std::shared_ptr<ZooKeeper>(new ZooKeeper(impl_factory()));
        res->args = args;
        res->impl_factory = impl_factory;
        res->initSession();
        return res;
    }

    auto args_copy = args;
    args_copy.last_zxid_seen = impl->getLastZXIDSeen();

    auto res = std::shared_ptr<ZooKeeper>(new ZooKeeper(args_copy, zk_log, aggregated_zookeeper_log, availability_zones, std::move(optimal_impl)));
    res->initSession();
    return res;
}

void ZooKeeper::initSession()
{
    String session_path = joinZooKeeperPath(joinZooKeeperPath(args.sessions_path, args.zookeeper_name), toString(DB::ServerUUID::get()));
    Coordination::Stat stat;
    if (trySet(session_path, "", -1, &stat) == Coordination::Error::ZOK)
    {
        session_node_version = stat.version;
        return;
    }

    createAncestors(session_path);
    create(session_path, "", zkutil::CreateMode::Persistent);
    session_node_version = 0;
}

void ZooKeeper::addCheckSessionOp(Coordination::Requests & requests) const
{
    String session_path = joinZooKeeperPath(joinZooKeeperPath(args.sessions_path, args.zookeeper_name), toString(DB::ServerUUID::get()));
    requests.push_back(zkutil::makeCheckRequest(session_path, session_node_version));
}

bool ZooKeeper::expired()
{
    return impl->isExpired();
}

bool ZooKeeper::isFeatureEnabled(DB::KeeperFeatureFlag feature_flag) const
{
    return impl->isFeatureEnabled(feature_flag);
}

Int64 ZooKeeper::getClientID() const
{
    return impl->getSessionID();
}

Coordination::IKeeper::WatchesSnapshot ZooKeeper::getWatchesSnapshot() const
{
    if (auto * zk_impl = dynamic_cast<Coordination::ZooKeeper *>(impl.get()))
        return zk_impl->getWatchesSnapshot();
    return {};
}

Coordination::WatchCallbackPtrOrEventPtr ZooKeeper::createWatchFromRawCallback(const String & id, const Coordination::IKeeper::WatchCallbackCreator & creator)
{
    return impl->createWatchFromRawCallback(id, creator);
}

std::future<Coordination::CreateResponse> ZooKeeper::asyncCreate(const std::string & path, const std::string & data, int32_t mode)
{
    /// https://stackoverflow.com/questions/25421346/how-to-create-an-stdfunction-from-a-move-capturing-lambda-expression
    auto promise = std::make_shared<std::promise<Coordination::CreateResponse>>();
    auto future = promise->get_future();

    auto callback = [promise, path](const Coordination::CreateResponse & response) mutable
    {
        if (response.error != Coordination::Error::ZOK)
            promise->set_exception(std::make_exception_ptr(KeeperException::fromPath(response.error, path)));
        else
            promise->set_value(response);
    };

    impl->create(path, data, mode & 1, mode & 2, {}, std::move(callback));
    return future;
}

std::future<Coordination::CreateResponse> ZooKeeper::asyncTryCreateNoThrow(const std::string & path, const std::string & data, int32_t mode)
{
    auto promise = std::make_shared<std::promise<Coordination::CreateResponse>>();
    auto future = promise->get_future();

    auto callback = [promise](const Coordination::CreateResponse & response) mutable
    {
        promise->set_value(response);
    };

    impl->create(path, data, mode & 1, mode & 2, {}, std::move(callback));
    return future;
}

std::future<Coordination::GetResponse> ZooKeeper::asyncGet(const std::string & path)
{
    auto promise = std::make_shared<std::promise<Coordination::GetResponse>>();
    auto future = promise->get_future();

    auto callback = [promise, path](const Coordination::GetResponse & response) mutable
    {
        if (response.error != Coordination::Error::ZOK)
            promise->set_exception(std::make_exception_ptr(KeeperException::fromPath(response.error, path)));
        else
            promise->set_value(response);
    };

    impl->get(path, std::move(callback), {});
    return future;
}

std::future<Coordination::GetResponse> ZooKeeper::asyncTryGetNoThrow(const std::string & path, Coordination::WatchCallbackPtrOrEventPtr watch_callback)
{
    auto promise = std::make_shared<std::promise<Coordination::GetResponse>>();
    auto future = promise->get_future();

    auto callback = [promise](const Coordination::GetResponse & response) mutable
    {
        promise->set_value(response);
    };

    impl->get(path, std::move(callback), watch_callback);
    return future;
}

std::future<Coordination::GetResponse> ZooKeeper::asyncTryGet(const std::string & path)
{
    auto promise = std::make_shared<std::promise<Coordination::GetResponse>>();
    auto future = promise->get_future();

    auto callback = [promise, path](const Coordination::GetResponse & response) mutable
    {
        if (response.error != Coordination::Error::ZOK && response.error != Coordination::Error::ZNONODE)
            promise->set_exception(std::make_exception_ptr(KeeperException::fromPath(response.error, path)));
        else
            promise->set_value(response);
    };

    impl->get(path, std::move(callback), {});
    return future;
}

std::future<Coordination::ExistsResponse> ZooKeeper::asyncExists(const std::string & path)
{
    auto promise = std::make_shared<std::promise<Coordination::ExistsResponse>>();
    auto future = promise->get_future();

    auto callback = [promise, path](const Coordination::ExistsResponse & response) mutable
    {
        if (response.error != Coordination::Error::ZOK && response.error != Coordination::Error::ZNONODE)
            promise->set_exception(std::make_exception_ptr(KeeperException::fromPath(response.error, path)));
        else
            promise->set_value(response);
    };

    impl->exists(path, std::move(callback), {});
    return future;
}

std::future<Coordination::ExistsResponse> ZooKeeper::asyncTryExistsNoThrow(const std::string & path, Coordination::WatchCallbackPtrOrEventPtr watch_callback)
{
    auto promise = std::make_shared<std::promise<Coordination::ExistsResponse>>();
    auto future = promise->get_future();

    auto callback = [promise](const Coordination::ExistsResponse & response) mutable
    {
        promise->set_value(response);
    };

    impl->exists(path, std::move(callback), watch_callback);
    return future;
}

std::future<Coordination::SetResponse> ZooKeeper::asyncSet(const std::string & path, const std::string & data, int32_t version)
{
    auto promise = std::make_shared<std::promise<Coordination::SetResponse>>();
    auto future = promise->get_future();

    auto callback = [promise, path](const Coordination::SetResponse & response) mutable
    {
        if (response.error != Coordination::Error::ZOK)
            promise->set_exception(std::make_exception_ptr(KeeperException::fromPath(response.error, path)));
        else
            promise->set_value(response);
    };

    impl->set(path, data, version, std::move(callback));
    return future;
}


std::future<Coordination::SetResponse> ZooKeeper::asyncTrySetNoThrow(const std::string & path, const std::string & data, int32_t version)
{
    auto promise = std::make_shared<std::promise<Coordination::SetResponse>>();
    auto future = promise->get_future();

    auto callback = [promise](const Coordination::SetResponse & response) mutable
    {
        promise->set_value(response);
    };

    impl->set(path, data, version, std::move(callback));
    return future;
}

std::future<Coordination::ListResponse> ZooKeeper::asyncGetChildren(
    const std::string & path, Coordination::ListRequestType list_request_type, bool with_stat, bool with_data)
{
    auto promise = std::make_shared<std::promise<Coordination::ListResponse>>();
    auto future = promise->get_future();

    auto callback = [promise, path](const Coordination::ListResponse & response) mutable
    {
        if (response.error != Coordination::Error::ZOK)
            promise->set_exception(std::make_exception_ptr(KeeperException::fromPath(response.error, path)));
        else
            promise->set_value(response);
    };

    impl->list(path, list_request_type, std::move(callback), {}, with_stat, with_data);
    return future;
}

std::future<Coordination::ListResponse> ZooKeeper::asyncTryGetChildrenNoThrow(
    const std::string & path, Coordination::WatchCallbackPtrOrEventPtr watch_callback, Coordination::ListRequestType list_request_type, bool with_stat, bool with_data)
{
    auto promise = std::make_shared<std::promise<Coordination::ListResponse>>();
    auto future = promise->get_future();

    auto callback = [promise](const Coordination::ListResponse & response) mutable
    {
        promise->set_value(response);
    };

    impl->list(path, list_request_type, std::move(callback), watch_callback, with_stat, with_data);
    return future;
}

std::future<Coordination::ListWithOptionsResponse> ZooKeeper::asyncListWithOptions(
    const std::string & path,
    const Coordination::ListOptions & options)
{
    auto promise = std::make_shared<std::promise<Coordination::ListWithOptionsResponse>>();
    auto future = promise->get_future();
    auto callback = [promise, path](const Coordination::ListWithOptionsResponse & response) mutable
    {
        if (response.error != Coordination::Error::ZOK)
            promise->set_exception(std::make_exception_ptr(KeeperException::fromPath(response.error, path)));
        else
            promise->set_value(response);
    };
    impl->listWithOptions(path, options, std::move(callback), {});
    return future;
}

std::future<Coordination::ListWithOptionsResponse> ZooKeeper::asyncTryListWithOptionsNoThrow(
    const std::string & path,
    const Coordination::ListOptions & options,
    Coordination::WatchCallbackPtrOrEventPtr watch_callback)
{
    auto promise = std::make_shared<std::promise<Coordination::ListWithOptionsResponse>>();
    auto future = promise->get_future();
    auto callback = [promise](const Coordination::ListWithOptionsResponse & response) mutable
    {
        promise->set_value(response);
    };
    impl->listWithOptions(path, options, std::move(callback), std::move(watch_callback));
    return future;
}

std::future<Coordination::ListResponse>
ZooKeeper::asyncTryGetChildren(const std::string & path, Coordination::ListRequestType list_request_type, bool with_stat, bool with_data)
{
    auto promise = std::make_shared<std::promise<Coordination::ListResponse>>();
    auto future = promise->get_future();

    auto callback = [promise, path](const Coordination::ListResponse & response) mutable
    {
        if (response.error != Coordination::Error::ZOK && response.error != Coordination::Error::ZNONODE)
            promise->set_exception(std::make_exception_ptr(KeeperException::fromPath(response.error, path)));
        else
            promise->set_value(response);
    };

    impl->list(path, list_request_type, std::move(callback), {}, with_stat, with_data);
    return future;
}

std::future<Coordination::RemoveResponse> ZooKeeper::asyncRemove(const std::string & path, int32_t version)
{
    auto promise = std::make_shared<std::promise<Coordination::RemoveResponse>>();
    auto future = promise->get_future();

    auto callback = [promise, path](const Coordination::RemoveResponse & response) mutable
    {
        if (response.error != Coordination::Error::ZOK)
            promise->set_exception(std::make_exception_ptr(KeeperException::fromPath(response.error, path)));
        else
            promise->set_value(response);
    };

    impl->remove(path, version, std::move(callback));
    return future;
}

/// Needs to match ZooKeeperWithInjection::asyncTryRemove implementation
std::future<Coordination::RemoveResponse> ZooKeeper::asyncTryRemove(const std::string & path, int32_t version)
{
    auto promise = std::make_shared<std::promise<Coordination::RemoveResponse>>();
    auto future = promise->get_future();

    auto callback = [promise, path](const Coordination::RemoveResponse & response) mutable
    {
        if (response.error != Coordination::Error::ZOK
            && response.error != Coordination::Error::ZNONODE
            && response.error != Coordination::Error::ZBADVERSION
            && response.error != Coordination::Error::ZNOTEMPTY)
        {
            promise->set_exception(std::make_exception_ptr(KeeperException::fromPath(response.error, path)));
        }
        else
            promise->set_value(response);
    };

    impl->remove(path, version, std::move(callback));
    return future;
}

std::future<Coordination::RemoveResponse> ZooKeeper::asyncTryRemoveNoThrow(const std::string & path, int32_t version)
{
    auto promise = std::make_shared<std::promise<Coordination::RemoveResponse>>();
    auto future = promise->get_future();

    auto callback = [promise](const Coordination::RemoveResponse & response) mutable
    {
        promise->set_value(response);
    };

    impl->remove(path, version, std::move(callback));
    return future;
}

std::future<Coordination::MultiResponse> ZooKeeper::asyncTryMultiNoThrow(const Coordination::Requests & ops)
{
    return asyncTryMultiNoThrow(std::span(ops));
}

std::future<Coordination::MultiResponse> ZooKeeper::asyncTryMultiNoThrow(std::span<const Coordination::RequestPtr> ops)
{
    auto promise = std::make_shared<std::promise<Coordination::MultiResponse>>();
    auto future = promise->get_future();

    auto callback = [promise](const Coordination::MultiResponse & response) mutable
    {
        promise->set_value(response);
    };

    impl->multi(ops, std::move(callback));
    return future;
}

std::future<Coordination::MultiResponse> ZooKeeper::asyncMulti(const Coordination::Requests & ops)
{
    auto promise = std::make_shared<std::promise<Coordination::MultiResponse>>();
    auto future = promise->get_future();

    auto callback = [promise](const Coordination::MultiResponse & response) mutable
    {
        if (response.error != Coordination::Error::ZOK)
            promise->set_exception(std::make_exception_ptr(KeeperException(response.error)));
        else
            promise->set_value(response);
    };

    impl->multi(ops, std::move(callback));
    return future;
}

Coordination::Error ZooKeeper::tryMultiNoThrow(const Coordination::Requests & requests, Coordination::Responses & responses, bool check_session_valid)
{
    try
    {
        return multiImpl(requests, responses, check_session_valid).first;
    }
    catch (const Coordination::Exception & e)
    {
        return e.code;
    }
}

std::future<Coordination::SyncResponse> ZooKeeper::asyncTrySyncNoThrow(const std::string & path)
{
    auto promise = std::make_shared<std::promise<Coordination::SyncResponse>>();
    auto future = promise->get_future();

    auto callback = [promise](const Coordination::SyncResponse & response) mutable
    {
        promise->set_value(response);
    };

    impl->sync(path, std::move(callback));
    return future;
}

std::future<Coordination::SyncResponse> ZooKeeper::asyncSync(const std::string & path)
{
    auto promise = std::make_shared<std::promise<Coordination::SyncResponse>>();
    auto future = promise->get_future();

    auto callback = [promise](const Coordination::SyncResponse & response) mutable
    {
        if (response.error != Coordination::Error::ZOK)
            promise->set_exception(std::make_exception_ptr(KeeperException(response.error)));
        else
            promise->set_value(response);
    };

    impl->sync(path, std::move(callback));
    return future;
}

ZooKeeper::FutureGetACL ZooKeeper::asyncTryGetACLNoThrow(const std::string & path)
{
    auto promise = std::make_shared<std::promise<Coordination::GetACLResponse>>();
    auto future = promise->get_future();

    auto callback = [promise](const Coordination::GetACLResponse & response) mutable
    {
        promise->set_value(response);
    };

    impl->getACL(path, std::move(callback));
    return future;
}

ZooKeeper::FutureGetACL ZooKeeper::asyncGetACL(const std::string & path)
{
    auto promise = std::make_shared<std::promise<Coordination::GetACLResponse>>();
    auto future = promise->get_future();

    auto callback = [promise](const Coordination::GetACLResponse & response) mutable
    {
        if (response.error != Coordination::Error::ZOK)
            promise->set_exception(std::make_exception_ptr(KeeperException(response.error)));
        else
            promise->set_value(response);
    };

    impl->getACL(path, std::move(callback));
    return future;
}

std::future<Coordination::ReconfigResponse> ZooKeeper::asyncReconfig(
    const std::string & joining,
    const std::string & leaving,
    const std::string & new_members,
    int32_t version)
{
    auto promise = std::make_shared<std::promise<Coordination::ReconfigResponse>>();
    auto future = promise->get_future();

    auto callback = [promise](const Coordination::ReconfigResponse & response) mutable
    {
        if (response.error != Coordination::Error::ZOK)
            promise->set_exception(std::make_exception_ptr(KeeperException(response.error)));
        else
            promise->set_value(response);
    };

    impl->reconfig(joining, leaving, new_members, version, std::move(callback));
    return future;
}

void ZooKeeper::finalize(const String & reason)
{
    impl->finalize(reason);
}

void ZooKeeper::setServerCompletelyStarted()
{
    if (auto * zk = dynamic_cast<Coordination::ZooKeeper *>(impl.get()))
        zk->setServerCompletelyStarted();
}

std::optional<int8_t> ZooKeeper::getConnectedHostIdx() const
{
    return impl->getConnectedNodeIdx();
}

String ZooKeeper::getConnectedHostPort() const
{
    return impl->getConnectedHostPort();
}

int64_t ZooKeeper::getConnectionXid() const
{
    return impl->getConnectionXid();
}

String ZooKeeper::getConnectedHostAvailabilityZone() const
{
    if (args.implementation != "zookeeper" || !impl)
        return "";
    std::optional<int8_t> idx = impl->getConnectedNodeIdx();
    if (!idx)
        return "";     /// session expired
    return availability_zones.at(*idx);
}

size_t getFailedOpIndex(Coordination::Error exception_code, const Coordination::Responses & responses)
{
    if (responses.empty())
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Responses for multi transaction is empty");

    for (size_t index = 0, size = responses.size(); index < size; ++index)
        if (responses[index]->error != Coordination::Error::ZOK)
            return index;

    if (!Coordination::isUserError(exception_code))
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR,
                            "There are no failed OPs because '{}' is not valid response code for that",
                            exception_code);

    throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "There is no failed OpResult");
}


KeeperMultiException::KeeperMultiException(Coordination::Error exception_code, size_t failed_op_index_, const Coordination::Requests & requests_, const Coordination::Responses & responses_)
        : KeeperException(exception_code, "Transaction failed ({}): Op #{}, path", exception_code, failed_op_index_),
          requests(requests_), responses(responses_), failed_op_index(failed_op_index_)
{
    addMessage(getPathForFirstFailedOp());
}

KeeperMultiException::KeeperMultiException(Coordination::Error exception_code, const Coordination::Requests & requests_, const Coordination::Responses & responses_)
        : KeeperMultiException(exception_code, getFailedOpIndex(exception_code, responses_), requests_, responses_)
{
}


std::string KeeperMultiException::getPathForFirstFailedOp() const
{
    return requests[failed_op_index]->getPath();
}

void KeeperMultiException::check(
    Coordination::Error exception_code, const Coordination::Requests & requests, const Coordination::Responses & responses)
{
    if (exception_code == Coordination::Error::ZOK)
        return;

    if (Coordination::isUserError(exception_code))
        throw KeeperMultiException(exception_code, requests, responses);
    throw KeeperException(exception_code);
}

Coordination::RequestPtr makeCreateRequest(const std::string & path, const std::string & data, int create_mode, bool ignore_if_exists)
{
    auto request = std::make_shared<Coordination::ZooKeeperCreateRequest>();
    request->path = path;
    request->data = data;
    request->is_ephemeral = create_mode == CreateMode::Ephemeral || create_mode == CreateMode::EphemeralSequential;
    request->is_sequential = create_mode == CreateMode::PersistentSequential || create_mode == CreateMode::EphemeralSequential;
    request->not_exists = ignore_if_exists;
    return request;
}

Coordination::RequestPtr makeRemoveRequest(const std::string & path, int version, bool try_remove)
{
    auto request = std::make_shared<Coordination::ZooKeeperRemoveRequest>();
    request->path = path;
    request->version = version;
    request->try_remove = try_remove;
    return request;
}

Coordination::RequestPtr makeRemoveRecursiveRequest(const std::string & path, uint32_t remove_nodes_limit)
{
    auto request = std::make_shared<Coordination::ZooKeeperRemoveRecursiveRequest>();
    request->path = path;
    request->remove_nodes_limit = remove_nodes_limit;
    return request;
}

template <class Client>
Coordination::RequestPtr makeRemoveRecursiveRequest(const Client & client, const std::string & path, uint32_t remove_nodes_limit)
{
    if (!client.isFeatureEnabled(DB::KeeperFeatureFlag::REMOVE_RECURSIVE))
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Trying to use RemoveRecursive request while Keeper doesn't support it or feature flag is disabled");

    return makeRemoveRecursiveRequest(path, remove_nodes_limit);
}

template Coordination::RequestPtr makeRemoveRecursiveRequest<zkutil::ZooKeeper>(const zkutil::ZooKeeper & client, const std::string & path, uint32_t remove_nodes_limit);
template Coordination::RequestPtr makeRemoveRecursiveRequest<DB::ZooKeeperWithFaultInjection>(const DB::ZooKeeperWithFaultInjection & client, const std::string & path, uint32_t remove_nodes_limit);

Coordination::RequestPtr makeListRecursiveRequest(const std::string & path, uint32_t children_nodes_limit)
{
    auto request = std::make_shared<Coordination::ZooKeeperListRecursiveRequest>();
    request->path = path;
    request->children_nodes_limit = children_nodes_limit;
    return request;
}

Coordination::RequestPtr makeListWithOptionsRequest(
    const std::string & path,
    const Coordination::ListOptions & options,
    Coordination::WatchCallbackPtrOrEventPtr watch)
{
    options.validate();
    if (path.empty() || path[0] != '/')
        throw Coordination::Exception::fromMessage(Coordination::Error::ZBADARGUMENTS, "Path must begin with /");
    if (options.recursive && watch)
        throw Coordination::Exception::fromMessage(Coordination::Error::ZBADARGUMENTS, "ListWithOptions does not support recursive watches");

    auto request = std::make_shared<Coordination::ZooKeeperListWithOptionsRequest>();
    request->path = path;
    request->options_version = Coordination::requiredListOptionsVersion(options);
    request->options = options;
    request->watch_callback = watch;
    request->has_watch = static_cast<bool>(watch);
    return request;
}

Coordination::RequestPtr makeSetRequest(const std::string & path, const std::string & data, int version)
{
    auto request = std::make_shared<Coordination::ZooKeeperSetRequest>();
    request->path = path;
    request->data = data;
    request->version = version;
    return request;
}

Coordination::RequestPtr makeIncrementRequest(const std::string & path, const std::string & placeholder, Int64 delta)
{
    if (!placeholder.empty()
        && (placeholder.size() < Coordination::IncrementRequest::MIN_PLACEHOLDER_SIZE
            || placeholder.size() > Coordination::IncrementRequest::MAX_PLACEHOLDER_SIZE))
        throw Coordination::Exception(
            Coordination::Error::ZBADARGUMENTS,
            "The placeholder of an Increment request must be from {} to {} bytes long, got {} bytes",
            Coordination::IncrementRequest::MIN_PLACEHOLDER_SIZE, Coordination::IncrementRequest::MAX_PLACEHOLDER_SIZE, placeholder.size());

    if (delta < 1)
        throw Coordination::Exception(Coordination::Error::ZBADARGUMENTS, "The delta of an Increment request must be at least 1, got {}", delta);

    auto request = std::make_shared<Coordination::ZooKeeperIncrementRequest>();
    request->path = path;
    request->delta = delta;
    request->placeholder = placeholder;
    return request;
}

Coordination::RequestPtr makeCheckRequest(const std::string & path, int version, bool not_exists, std::optional<Coordination::Stat> stat_to_check)
{
    if (not_exists && stat_to_check)
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Check request supports only single extension at a time");

    auto request = std::make_shared<Coordination::ZooKeeperCheckRequest>();
    request->path = path;
    request->version = version;
    request->not_exists = not_exists;
    request->stat_to_check = std::move(stat_to_check);
    return request;
}

Coordination::RequestPtr makeGetRequest(const std::string & path, Coordination::WatchCallbackPtrOrEventPtr watch)
{
    auto request = std::make_shared<Coordination::ZooKeeperGetRequest>();
    request->path = path;
    request->watch_callback = watch;
    request->has_watch = static_cast<bool>(watch);
    return request;
}

Coordination::RequestPtr makeListRequest(const std::string & path, Coordination::ListRequestType list_request_type, Coordination::WatchCallbackPtrOrEventPtr watch)
{
    auto request = std::make_shared<Coordination::ZooKeeperListRequest>();
    request->path = path;
    request->watch_callback = watch;
    request->has_watch = static_cast<bool>(watch);

    if (list_request_type != Coordination::ListRequestType::ALL)
        request->list_request_type = list_request_type;

    return request;
}

Coordination::RequestPtr makeListRequest(const std::string & path, Coordination::ListRequestType list_request_type, bool with_stat, bool with_data, Coordination::WatchCallbackPtrOrEventPtr watch)
{
    if (!with_stat && !with_data)
        return makeListRequest(path, list_request_type, watch);

    auto request = std::make_shared<Coordination::ZooKeeperListRequest>();
    request->path = path;
    request->list_request_type = list_request_type;
    request->with_stat = with_stat;
    request->with_data = with_data;
    request->watch_callback = watch;
    request->has_watch = static_cast<bool>(watch);
    return request;
}

Coordination::RequestPtr makeSimpleListRequest(const std::string & path, Coordination::WatchCallbackPtrOrEventPtr watch)
{
    auto request = std::make_shared<Coordination::ZooKeeperSimpleListRequest>();
    request->path = path;
    request->watch_callback = watch;
    request->has_watch = static_cast<bool>(watch);
    return request;
}

Coordination::RequestPtr makeExistsRequest(const std::string & path, Coordination::WatchCallbackPtrOrEventPtr watch)
{
    auto request = std::make_shared<Coordination::ZooKeeperExistsRequest>();
    request->path = path;
    request->watch_callback = watch;
    request->has_watch = static_cast<bool>(watch);
    return request;
}

String getSequentialNodeName(const String & prefix, UInt64 number)
{
    /// NOTE Sequential counter in ZooKeeper is Int32.
    chassert(number < std::numeric_limits<Int32>::max());
    constexpr size_t seq_node_digits = 10;
    String num_str = std::to_string(number);
    String name = prefix + String(seq_node_digits - num_str.size(), '0') + num_str;
    return name;
}

void validateZooKeeperConfig(const Poco::Util::AbstractConfiguration & config)
{
    if (config.has("zookeeper") && config.has("keeper"))
        throw DB::Exception(DB::ErrorCodes::EXCESSIVE_ELEMENT_IN_CONFIG, "Both ZooKeeper and Keeper are specified");
}

bool hasZooKeeperConfig(const Poco::Util::AbstractConfiguration & config)
{
    return config.has("zookeeper") || config.has("keeper") || (config.has("keeper_server.raft_configuration") && config.getBool("keeper_server.use_cluster", true));
}

String getZooKeeperConfigName(const Poco::Util::AbstractConfiguration & config)
{
    if (config.has("zookeeper"))
        return "zookeeper";

    if (config.has("keeper"))
        return "keeper";

    if (config.has("keeper_server.raft_configuration") && config.getBool("keeper_server.use_cluster", true))
        return "keeper_server";

    throw DB::Exception(DB::ErrorCodes::NO_ELEMENTS_IN_CONFIG, "There is no Zookeeper configuration in server config");
}

template <class Client>
void addCheckNotExistsRequest(Coordination::Requests & requests, const Client & client, const std::string & path)
{
    if (client.isFeatureEnabled(DB::KeeperFeatureFlag::CHECK_NOT_EXISTS))
    {
        auto request = std::make_shared<Coordination::ZooKeeperCheckRequest>();
        request->path = path;
        request->not_exists = true;
        requests.push_back(std::move(request));
        return;
    }

    requests.push_back(makeCreateRequest(path, "", zkutil::CreateMode::Persistent));
    requests.push_back(makeRemoveRequest(path, -1));
}

template void addCheckNotExistsRequest<zkutil::ZooKeeper>(Coordination::Requests & requests, const zkutil::ZooKeeper & client, const std::string & path);
template void addCheckNotExistsRequest<DB::ZooKeeperWithFaultInjection>(Coordination::Requests & requests, const DB::ZooKeeperWithFaultInjection & client, const std::string & path);

template bool ZooKeeper::waitForFutureWithProgress<Coordination::ListResponse>(std::future<Coordination::ListResponse> &) const;
template bool ZooKeeper::waitForFutureWithProgress<Coordination::CreateResponse>(std::future<Coordination::CreateResponse> &) const;
template bool ZooKeeper::waitForFutureWithProgress<Coordination::RemoveResponse>(std::future<Coordination::RemoveResponse> &) const;
template bool ZooKeeper::waitForFutureWithProgress<Coordination::ExistsResponse>(std::future<Coordination::ExistsResponse> &) const;
template bool ZooKeeper::waitForFutureWithProgress<Coordination::GetResponse>(std::future<Coordination::GetResponse> &) const;
template bool ZooKeeper::waitForFutureWithProgress<Coordination::SetResponse>(std::future<Coordination::SetResponse> &) const;
template bool ZooKeeper::waitForFutureWithProgress<Coordination::MultiResponse>(std::future<Coordination::MultiResponse> &) const;
template bool ZooKeeper::waitForFutureWithProgress<Coordination::SyncResponse>(std::future<Coordination::SyncResponse> &) const;
template bool ZooKeeper::waitForFutureWithProgress<Coordination::ReconfigResponse>(std::future<Coordination::ReconfigResponse> &) const;
template bool ZooKeeper::waitForFutureWithProgress<Coordination::RemoveRecursiveResponse>(std::future<Coordination::RemoveRecursiveResponse> &) const;
template bool ZooKeeper::waitForFutureWithProgress<Coordination::ListRecursiveResponse>(std::future<Coordination::ListRecursiveResponse> &) const;
template bool ZooKeeper::waitForFutureWithProgress<Coordination::GetACLResponse>(std::future<Coordination::GetACLResponse> &) const;

}
