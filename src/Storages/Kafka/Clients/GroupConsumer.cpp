#include <Storages/Kafka/Clients/GroupConsumer.h>

#include <Storages/Kafka/Clients/GroupAssignor.h>
#include <Storages/Kafka/Clients/Ops.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>
#include <Storages/Kafka/Clients/Protocol/ConsumerProtocol.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Fetch.h>
#include <Storages/Kafka/Clients/Protocol/Messages/GroupMembership.h>
#include <Storages/Kafka/Clients/Protocol/Messages/OffsetCommit.h>
#include <Storages/Kafka/Clients/Protocol/Records.h>

#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <set>

namespace DB::Kafka
{

using Net::Deadline;

namespace
{

/// The longest pause between the attempts to join the group that fail one after another
/// (it is the default of `reconnect.backoff.max.ms` of librdkafka).
constexpr std::chrono::milliseconds max_join_backoff{10'000};
/// How often the group leader looks whether a subscribed topic that does not exist was created.
constexpr std::chrono::milliseconds missing_topics_check_interval{5'000};
constexpr std::chrono::milliseconds close_timeout{5'000};
constexpr int max_commit_attempts = 3;
/// For a commit that looks for its coordinator while nobody gives it a connection: its time is what ends it.
constexpr int max_commit_coordinator_lookups = 50;

/// Errors of joining the group that are not going to go away by themselves.
bool isFatalForMembership(Int16 code)
{
    using namespace BrokerError;
    return code == INCONSISTENT_GROUP_PROTOCOL || code == INVALID_GROUP_ID || code == INVALID_SESSION_TIMEOUT
        || code == GROUP_AUTHORIZATION_FAILED || code == GROUP_MAX_SIZE_REACHED || code == FENCED_INSTANCE_ID
        || code == TOPIC_AUTHORIZATION_FAILED || code == CLUSTER_AUTHORIZATION_FAILED || code == SASL_AUTHENTICATION_FAILED
        || code == UNSUPPORTED_VERSION;
}

/// Errors of a fetch after which the leader of the partition has to be looked up again.
bool isLeaderStale(Int16 code)
{
    return BrokerError::isMetadataStale(code) || code == BrokerError::REPLICA_NOT_AVAILABLE
        || code == BrokerError::OFFSET_NOT_AVAILABLE;
}

String formatPartitions(const std::vector<TopicPartition> & list)
{
    String res;
    for (const auto & tp : list)
    {
        if (!res.empty())
            res += ", ";
        res += fmt::format("{}[{}]", tp.topic, tp.partition);
    }
    return res;
}

}

const char * GroupConsumer::stateName(State value)
{
    switch (value)
    {
        case State::Unjoined: return "unjoined";
        case State::Joining: return "joining";
        case State::Syncing: return "syncing";
        case State::Stable: return "stable";
    }
    return "unknown";
}

GroupConsumer::GroupConsumer(ClientConfig client_config, GroupConsumerConfig config_, Callbacks callbacks_, TransportFactory factory)
    : config(std::move(config_))
    , callbacks(std::move(callbacks_))
    , cluster(std::move(client_config), std::move(factory))
    , log(cluster.getLogger())
{
    if (config.topics.empty())
        throw Exception(ErrorKind::Config, "A consumer needs at least one topic to subscribe to");
    if (config.assignment_strategies.empty())
        throw Exception(ErrorKind::Config, "A consumer needs at least one partition assignment strategy");
    for (const auto & strategy : config.assignment_strategies)
        if (!isAssignmentStrategySupported(strategy))
            throw Exception(
                ErrorKind::NotSupported,
                "The partition assignment strategy '{}' is not supported; the supported ones are 'range' and 'roundrobin'",
                strategy);
    if (config.heartbeat_interval >= config.session_timeout)
        throw Exception(
            ErrorKind::Config,
            "The heartbeat interval ({} ms) must be less than the session timeout ({} ms)",
            config.heartbeat_interval.count(),
            config.session_timeout.count());

    for (const auto & topic : config.topics)
    {
        if (cluster.isTopicExcluded(topic))
            LOG_WARNING(log, "Group '{}': topic '{}' is in the list of excluded topics (`topic.blacklist`), it is not read", config.group_id, topic);
        else
            subscription.push_back(topic);
    }
    if (subscription.empty())
        throw Exception(ErrorKind::Config, "All topics of the consumer are in the list of excluded topics (`topic.blacklist`)");

    snapshot.state = stateName(State::Unjoined);
    last_poll = Clock::now();
}

GroupConsumer::~GroupConsumer()
{
    try
    {
        close(close_timeout);
    }
    catch (...)
    {
        tryLogCurrentException(log, "While closing a Kafka consumer");
    }
}

Deadline GroupConsumer::connectDeadline() const
{
    return Deadline::after(cluster.getConfig().connect_timeout);
}

Deadline GroupConsumer::requestDeadline() const
{
    return Deadline::after(cluster.getConfig().request_timeout);
}

void GroupConsumer::wakeup()
{
    cluster.wakeup();
}

void GroupConsumer::notify() const
{
    cluster.notify();
}

void GroupConsumer::reportError(const Exception & e) const
{
    LOG_WARNING(log, "Group '{}': {}", config.group_id, e.message());
    if (callbacks.on_error)
        callbacks.on_error(e);
}

void GroupConsumer::waitUntil(const Deadline & deadline)
{
    const auto remaining = deadline.remainingClamped(std::chrono::hours{24});
    if (remaining > std::chrono::milliseconds::zero())
        cluster.backoff(remaining, Deadline::never());
}

bool GroupConsumer::waitReadable(const std::vector<BrokerConnection *> & connections, const Deadline & deadline)
{
    std::vector<Net::Transport *> transports;
    transports.reserve(connections.size());
    for (auto * connection : connections)
        transports.push_back(&connection->getTransport());
    return Net::waitAnyReadable(transports, deadline, &cluster.getWakeupSource());
}

// -- Polling ---------------------------------------------------------------------

std::vector<ConsumedRecord> GroupConsumer::poll(std::chrono::milliseconds timeout, size_t max_records)
{
    std::vector<ConsumedRecord> out;
    if (max_records == 0)
        return out;

    const auto deadline = Deadline::after(timeout);
    try
    {
        for (;;)
        {
            bool revoke = false;
            {
                std::lock_guard lock(coordinator_mutex);
                last_poll = Clock::now();
                revoke = rejoin_needed;
            }
            if (revoke)
            {
                /// Before the generation is left: when the group merely started a rebalance, the
                /// consumer is still a member of it, and `Callbacks::on_revoked` can commit the
                /// offsets of what was processed.
                revokeAssignment();
                std::lock_guard lock(coordinator_mutex);
                rejoin_needed = false;
                if (state == State::Stable)
                    state = State::Unjoined;
            }

            if (state != State::Stable)
            {
                std::optional<PreparedAssignment> assigned;
                {
                    std::unique_lock lock(coordinator_mutex);
                    driveJoin(deadline);
                    if (state != State::Stable)
                        break;
                    assigned = std::move(new_assignment);
                    new_assignment.reset();
                }
                if (assigned)
                    applyAssignment(std::move(*assigned));
            }

            checkSubscribedTopicsChanged();

            serveBuffered(out, max_records);
            if (!out.empty())
                break;

            /// One reading of the clock for the whole pass: what is not sent because its retry
            /// time has not come is exactly what `receiveFetches` waits for. With a reading in
            /// each of them, a retry time between the two would be neither sent nor waited for,
            /// and the call would do nothing until its timeout.
            const auto now = Clock::now();
            resolveFetchOffsets(now, deadline);
            sendFetches(now, deadline);
            if (!receiveFetches(deadline, now) || deadline.expired())
            {
                /// What arrived right at the deadline is returned by this call, not by the next one.
                serveBuffered(out, max_records);
                break;
            }
        }
    }
    catch (...)
    {
        publishSnapshot();
        throw;
    }
    publishSnapshot();
    return out;
}

// -- Membership ------------------------------------------------------------------

void GroupConsumer::driveJoin(const Deadline & deadline)
{
    while (state != State::Stable)
    {
        try
        {
            switch (state.load())
            {
                case State::Unjoined:
                {
                    const auto now = Clock::now();
                    if (now < next_join_attempt)
                    {
                        const auto pause = std::chrono::duration_cast<std::chrono::milliseconds>(next_join_attempt - now)
                            + std::chrono::milliseconds{1};
                        cluster.backoff(deadline.remainingClamped(pause), Deadline::never());
                        if (Clock::now() < next_join_attempt)
                            return;
                    }
                    sendJoinGroup();
                    break;
                }
                case State::Joining:
                {
                    /// The response comes when all members have joined, which can take as long as the rebalance timeout.
                    if (Clock::now() - join_sent_at > config.max_poll_interval + cluster.getConfig().request_timeout)
                        throw Exception(ErrorKind::Connection, "The coordinator did not answer the request to join the group in time");
                    if (!waitReadable({&**join_connection}, deadline))
                        return;
                    const auto pending = *join_pending;
                    const auto response = (*join_connection)->receiveResponse<Protocol::JoinGroupRequest>(pending, requestDeadline());
                    join_pending.reset();
                    onJoinGroupResponse(response);
                    break;
                }
                case State::Syncing:
                {
                    /// The response comes when the leader of the group has sent the assignment,
                    /// which the coordinator awaits for as long as the rebalance timeout.
                    if (Clock::now() - join_sent_at > config.max_poll_interval + cluster.getConfig().request_timeout)
                        throw Exception(ErrorKind::Connection, "The coordinator did not answer the request for the assignment in the group in time");
                    if (!waitReadable({&**join_connection}, deadline))
                        return;
                    const auto pending = *join_pending;
                    const auto response = (*join_connection)->receiveResponse<Protocol::SyncGroupRequest>(pending, requestDeadline());
                    join_pending.reset();
                    /// Back to the pool: heartbeats and commits take it from there.
                    join_connection.reset();
                    onSyncGroupResponse(response);
                    break;
                }
                case State::Stable:
                    break;
            }
        }
        catch (const Exception & e)
        {
            if (failJoin(e))
                throw;
        }
        catch (...)
        {
            /// Not an error of the client (the memory limit, for example). The join cannot be
            /// continued from the middle, so the next call starts it over. It waits before that as after
            /// any other failure, longer every time: when the consumer is the leader of the group, every
            /// join of it makes the whole group rebalance, and a join that fails for the same reason
            /// twice a second would not let the other members read.
            abandonJoin();
            delayNextJoin();
            throw;
        }
    }
}

BrokerConnection & GroupConsumer::joinConnection()
{
    /// The connection of a join is kept from `JoinGroup` to `SyncGroup`, and the coordinator answers the
    /// first of them when all members have joined, which can take as long as the rebalance timeout. A broker
    /// closes a connection when a request arrives after the SASL session of the connection has expired
    /// (KIP-368). The pool replaces such a connection when it is taken or given back, and a join does
    /// neither in between. So the session is looked at before every request of a join: nothing is in flight
    /// on the connection then, and the coordinator knows a member by its id, not by its connection.
    if (join_connection && (*join_connection)->isAuthSessionExpiring())
        join_connection.reset();

    /// The coordinator is found with a request (`FindCoordinator`), and the request has the time of
    /// a request and not the time of a connection setup: a broker that answers the lookup after the time of
    /// a setup would fail every join, and the next one would ask it again with the same time. The setup
    /// of each connection of the step has the time of a setup, as it had.
    if (!join_connection)
        join_connection.emplace(cluster.acquireCoordinatorWithConfiguredTimeouts(config.group_id));
    return **join_connection;
}

void GroupConsumer::sendJoinGroup()
{
    if (config.group_id.empty())
        throw Exception(ErrorKind::Config, "Cannot subscribe to topics: the name of the consumer group is empty");

    auto & connection = joinConnection();

    Protocol::JoinGroupRequest request;
    request.group_id = config.group_id;
    request.session_timeout_ms = static_cast<Int32>(config.session_timeout.count());
    request.rebalance_timeout_ms = static_cast<Int32>(config.max_poll_interval.count());
    request.member_id = member_id;
    request.group_instance_id = config.group_instance_id;
    Protocol::ConsumerSubscription own;
    own.topics.assign(subscription.begin(), subscription.end());
    const Bytes metadata = own.encode();
    for (const auto & strategy : config.assignment_strategies)
        request.protocols.push_back({strategy, metadata});

    join_pending = connection.sendRequest(request, requestDeadline());
    join_sent_at = Clock::now();
    state = State::Joining;
    LOG_DEBUG(log, "Group '{}': joining{}", config.group_id, member_id.empty() ? String{} : " as " + member_id);
}

void GroupConsumer::onJoinGroupResponse(const Protocol::JoinGroupResponse & response)
{
    if (response.error_code == BrokerError::MEMBER_ID_REQUIRED && !response.member_id.empty())
    {
        /// KIP-394: the coordinator hands out the member id first and wants the request repeated with it.
        member_id = response.member_id;
        sendJoinGroup();
        return;
    }
    if (response.error_code != BrokerError::NONE)
        throw Exception(BrokerCode{response.error_code}, "Cannot join the group '{}'", config.group_id);

    member_id = response.member_id;
    generation_id = response.generation_id;
    assignment_strategy = response.protocol_name.value_or("");
    is_leader = response.leader == member_id;

    Protocol::SyncGroupRequest request;
    request.group_id = config.group_id;
    request.generation_id = generation_id;
    request.member_id = member_id;
    request.group_instance_id = config.group_instance_id;
    request.protocol_type = "consumer";
    request.protocol_name = assignment_strategy;
    if (is_leader && !response.skip_assignment)
        request.assignments = assignAsLeader(response);

    join_pending = joinConnection().sendRequest(request, requestDeadline());
    join_sent_at = Clock::now();
    state = State::Syncing;
    LOG_DEBUG(
        log,
        "Group '{}': joined generation {} as {}{}, strategy '{}'",
        config.group_id,
        generation_id,
        member_id,
        is_leader ? " (the leader)" : "",
        assignment_strategy);
}

void GroupConsumer::onSyncGroupResponse(const Protocol::SyncGroupResponse & response)
{
    if (response.error_code != BrokerError::NONE)
        throw Exception(BrokerCode{response.error_code}, "Cannot get an assignment in the group '{}'", config.group_id);

    /// All that the partitions of the assignment take is allocated here, while the join can still be abandoned:
    /// when the limit of memory refuses it, the next call joins the group again. If `poll` allocated it after
    /// the consumer has become a stable member, a refusal would leave the consumer with a part of its
    /// partitions, and nobody would read the rest of them until the next rebalance.
    new_assignment = prepareAssignment(Protocol::ConsumerAssignment::decode(response.assignment).partitions);
    const auto now = Clock::now();
    last_heartbeat = now;
    last_rebalance = now;
    ++rebalances;
    failed_joins = 0;
    state = State::Stable;
}

void GroupConsumer::abandonJoin()
{
    join_pending.reset();
    join_connection.reset();
    new_assignment.reset();
    generation_id = -1;
    is_leader = false;
    state = State::Unjoined;
    next_join_attempt = Clock::now() + config.retry_backoff;
}

void GroupConsumer::delayNextJoin()
{
    static constexpr size_t max_doublings = 16;
    const std::chrono::milliseconds backoff = std::min(max_join_backoff, config.retry_backoff * (Int64{1} << std::min(failed_joins, max_doublings)));
    ++failed_joins;
    next_join_attempt = Clock::now() + backoff;
}

bool GroupConsumer::failJoin(const Exception & e)
{
    /// Interrupted before a single byte of the response arrived: the request is still in
    /// flight and its response can be received later.
    if (e.getKind() == ErrorKind::Wakeup && join_pending && join_connection && !(*join_connection)->isPoisoned())
        return true;

    const Int16 code = e.getKind() == ErrorKind::Broker ? e.getBrokerCode() : BrokerError::NONE;

    abandonJoin();

    if (code == BrokerError::UNKNOWN_MEMBER_ID)
        member_id.clear();
    if (code == BrokerError::UNKNOWN_MEMBER_ID || code == BrokerError::ILLEGAL_GENERATION || code == BrokerError::REBALANCE_IN_PROGRESS)
    {
        /// The usual course of a rebalance, not an error: the group has changed while the consumer
        /// was joining it (another member came or left), and the consumer joins again at once.
        next_join_attempt = Clock::now();
        LOG_DEBUG(log, "Group '{}': {}; joining again", config.group_id, e.message());
        return false;
    }
    if (BrokerError::isCoordinatorStale(code) || e.getKind() == ErrorKind::Connection || e.getKind() == ErrorKind::Timeout)
        cluster.invalidateCoordinator(config.group_id);

    const bool fatal = e.getKind() == ErrorKind::Wakeup || e.getKind() == ErrorKind::Config || e.getKind() == ErrorKind::NotSupported
        || e.getKind() == ErrorKind::Protocol || isFatalForMembership(code);
    if (fatal)
        return true;

    /// Every next attempt after a failure waits twice as long, so that brokers that are down are not
    /// asked, and the same error is not reported, twice a second for hours.
    delayNextJoin();

    if (callbacks.on_rebalance_failed)
        callbacks.on_rebalance_failed();
    reportError(e);
    return false;
}

std::map<String, Int32> GroupConsumer::loadPartitionCounts(const std::vector<String> & topics_)
{
    cluster.refreshMetadata(topics_, config.allow_auto_create_topics, /* tolerate_topic_errors = */ true, requestDeadline());
    std::map<String, Int32> counts;
    for (const auto & topic : topics_)
    {
        const auto metadata = cluster.cachedTopic(topic);
        if (metadata && !metadata->partitions.empty())
            counts[topic] = static_cast<Int32>(metadata->partitions.size());
    }
    return counts;
}

VectorWithMemoryTracking<Protocol::SyncGroupAssignment> GroupConsumer::assignAsLeader(const Protocol::JoinGroupResponse & response)
{
    VectorWithMemoryTracking<GroupMemberSubscription> members;
    SetWithMemoryTracking<String> all_topics;
    members.reserve(response.members.size());
    for (const auto & member : response.members)
    {
        auto member_subscription = Protocol::ConsumerSubscription::decode(member.metadata);
        /// A member with another configuration can ask for a topic that is excluded here. The leader
        /// does not assign it, as it does not assign a topic that does not exist.
        std::erase_if(member_subscription.topics, [&](const String & topic) { return cluster.isTopicExcluded(topic); });
        all_topics.insert(member_subscription.topics.begin(), member_subscription.topics.end());
        members.push_back({member.member_id, member.group_instance_id, std::move(member_subscription.topics)});
    }

    group_topics.assign(all_topics.begin(), all_topics.end());
    assigned_partition_counts = loadPartitionCounts(group_topics);
    partition_counts_checked_at = Clock::now();

    const auto assignment = assignPartitions(assignment_strategy, members, assigned_partition_counts);

    VectorWithMemoryTracking<Protocol::SyncGroupAssignment> res;
    res.reserve(assignment.size());
    for (const auto & [member, member_partitions] : assignment)
        res.push_back({member, Protocol::ConsumerAssignment{member_partitions}.encode()});
    LOG_DEBUG(
        log,
        "Group '{}': assigned the partitions of {} topics to {} members with the strategy '{}'",
        config.group_id,
        assigned_partition_counts.size(),
        members.size(),
        assignment_strategy);
    return res;
}

void GroupConsumer::checkSubscribedTopicsChanged()
{
    {
        std::lock_guard lock(coordinator_mutex);
        if (!is_leader)
            return;
    }

    const auto now = Clock::now();
    const bool has_missing_topics = assigned_partition_counts.size() < group_topics.size();
    const auto interval = has_missing_topics ? missing_topics_check_interval : cluster.getConfig().metadata_max_age;
    if (now - partition_counts_checked_at < interval)
        return;
    partition_counts_checked_at = now;

    try
    {
        if (loadPartitionCounts(group_topics) == assigned_partition_counts)
            return;
    }
    catch (const Exception & e)
    {
        if (e.getKind() == ErrorKind::Wakeup)
            throw;
        reportError(e);
        return;
    }

    LOG_INFO(log, "Group '{}': the partitions of the subscribed topics changed, starting a rebalance", config.group_id);
    std::lock_guard lock(coordinator_mutex);
    if (state == State::Stable)
        rejoin_needed = true;
}

void GroupConsumer::onMembershipError(Int16 code, Int32 for_generation)
{
    /// The answer is about a generation the consumer already left: nothing to do.
    if (state != State::Stable || generation_id != for_generation)
        return;
    rejoin_needed = true;
    if (code == BrokerError::UNKNOWN_MEMBER_ID)
        member_id.clear();
}

void GroupConsumer::leaveGroup(const String & member_id_, const Deadline & deadline)
{
    Protocol::LeaveGroupRequest request;
    request.group_id = config.group_id;
    request.member_id = member_id_;
    request.group_instance_id = config.group_instance_id;
    request.reason = "the consumer is closed";

    auto lease = cluster.acquireCoordinator(config.group_id, deadline);
    const auto response = lease->call(request, deadline);
    Int16 code = response.error_code;
    for (const auto & member : response.members)
        if (code == BrokerError::NONE)
            code = member.error_code;
    if (code == BrokerError::NONE)
    {
        LOG_DEBUG(log, "Group '{}': {} left the group", config.group_id, member_id_);
        return;
    }
    LOG_DEBUG(log, "Group '{}': {} could not leave the group: {} ({})", config.group_id, member_id_, brokerErrorName(code), code);
    /// The broker is not the coordinator anymore: whoever joins next looks the coordinator up.
    if (BrokerError::isCoordinatorStale(code))
        cluster.invalidateCoordinator(config.group_id);
}

void GroupConsumer::close(std::chrono::milliseconds timeout)
{
    /// First, while the consumer is still a member of the group: `Callbacks::on_revoked` can commit offsets.
    revokeAssignment();

    String leaving;
    {
        std::lock_guard lock(coordinator_mutex);
        leaving = member_id;
        join_pending.reset();
        join_connection.reset();
        new_assignment.reset();
        state = State::Unjoined;
        generation_id = -1;
        is_leader = false;
        rejoin_needed = false;
        next_join_attempt = {};
        heartbeat_interrupted = true;
        /// A static member keeps its identity and does not leave: this is the point of static membership.
        if (!config.group_instance_id)
            member_id.clear();
    }

    /// A heartbeat that was sent before, on another thread, looks at the flag now.
    cluster.notify();

    /// Before the request to leave: it changes nothing of what is published, and it can fail with an error
    /// that is not one of the client (the memory limit), which goes to the caller.
    publishSnapshot();

    if (!leaving.empty() && !config.group_instance_id)
    {
        try
        {
            leaveGroup(leaving, Deadline::after(timeout));
        }
        catch (const Exception & e)
        {
            /// The coordinator removes the member by itself when its session times out.
            LOG_DEBUG(log, "Group '{}': {} could not leave the group: {}", config.group_id, leaving, e.message());
            /// A coordinator that gave no answer may be gone: whoever joins next looks it up, and does not wait
            /// for a connection to its address first.
            if (e.getKind() == ErrorKind::Timeout || e.getKind() == ErrorKind::Connection)
                cluster.invalidateCoordinator(config.group_id);
        }
    }
}

void GroupConsumer::rejoin(std::chrono::milliseconds timeout)
{
    close(timeout);
}

std::chrono::milliseconds GroupConsumer::heartbeat()
{
    if (state != State::Stable)
        return config.heartbeat_interval;

    Protocol::HeartbeatRequest request;
    String leaving;
    bool leave = false;
    std::chrono::milliseconds exceeded_by{0};
    {
        std::lock_guard lock(coordinator_mutex);
        if (state != State::Stable)
            return config.heartbeat_interval;
        /// What follows is for the membership that the consumer has now, not for one that it has closed.
        heartbeat_interrupted = false;

        const auto now = Clock::now();
        if (now - last_poll > config.max_poll_interval)
        {
            exceeded_by = std::chrono::duration_cast<std::chrono::milliseconds>(now - last_poll - config.max_poll_interval);
            leave = true;
            leaving = member_id;
            state = State::Unjoined;
            generation_id = -1;
            is_leader = false;
            /// The consuming thread revokes the assignment and joins again when it comes back to `poll`.
            rejoin_needed = true;
            if (!config.group_instance_id)
                member_id.clear();
        }
        else
        {
            const auto since_last = now - last_heartbeat;
            if (since_last < config.heartbeat_interval)
                return std::chrono::duration_cast<std::chrono::milliseconds>(config.heartbeat_interval - since_last)
                    + std::chrono::milliseconds{1};
            /// Set before sending, so that a concurrent call does not send a second one.
            last_heartbeat = now;
            request.group_id = config.group_id;
            request.generation_id = generation_id;
            request.member_id = member_id;
            request.group_instance_id = config.group_instance_id;
        }
    }

    const auto deadline = Deadline::after(std::min(config.session_timeout, cluster.getConfig().request_timeout));
    try
    {
        if (leave)
        {
            reportError(Exception(
                ErrorKind::Timeout,
                "The maximum poll interval ({} ms) is exceeded by {} ms, leaving the group",
                config.max_poll_interval.count(),
                exceeded_by.count()));
            if (!config.group_instance_id)
                leaveGroup(leaving, deadline);
            return config.heartbeat_interval;
        }

        Int16 code = BrokerError::NONE;
        {
            /// Until the consumer is closed, see `heartbeat_interrupted`. It is for the heartbeat only, and not
            /// for the request to leave above: `close` finds no member to ask to leave after it, so nobody else
            /// would tell the group.
            const Net::InterruptionScope interruption(heartbeat_interrupted);
            auto lease = cluster.acquireCoordinator(config.group_id, deadline);
            code = lease->call(request, deadline).error_code;
        }

        std::lock_guard lock(coordinator_mutex);
        ++heartbeats;
        if (code == BrokerError::NONE)
            return config.heartbeat_interval;

        if (BrokerError::isMembershipLost(code))
        {
            LOG_DEBUG(
                log,
                "Group '{}': the heartbeat of generation {} was answered with {}, the consumer is going to rejoin",
                config.group_id,
                request.generation_id,
                brokerErrorName(code));
            onMembershipError(code, request.generation_id);
            return config.heartbeat_interval;
        }

        /// Send the next one without waiting for the whole interval.
        last_heartbeat = {};
        if (BrokerError::isCoordinatorStale(code))
            cluster.invalidateCoordinator(config.group_id);
        else if (code != BrokerError::COORDINATOR_LOAD_IN_PROGRESS)
            reportError(Exception(BrokerCode{code}, "The heartbeat failed"));
    }
    catch (const Exception & e)
    {
        if (e.getKind() != ErrorKind::Wakeup)
        {
            cluster.invalidateCoordinator(config.group_id);
            /// An error of a broker says what it is about by itself.
            if (e.getKind() == ErrorKind::Broker)
                reportError(e);
            else
                reportError(Exception(e.getKind(), "The heartbeat failed: {}", e.message()));
        }
        std::lock_guard lock(coordinator_mutex);
        last_heartbeat = {};
    }
    return std::min(config.heartbeat_interval, config.retry_backoff);
}

// -- Assignment ------------------------------------------------------------------

GroupConsumer::PreparedAssignment
GroupConsumer::prepareAssignment(const MapWithMemoryTracking<String, VectorWithMemoryTracking<Int32>> & assigned)
{
    PreparedAssignment res;
    for (const auto & [topic, topic_partitions] : assigned)
    {
        const auto shared_topic = std::make_shared<const String>(topic);
        for (const Int32 index : topic_partitions)
        {
            TopicPartition tp{topic, index};
            PartitionState partition;
            partition.topic = shared_topic;
            partition.statistics.partition = tp;
            res.partitions.emplace(tp, std::move(partition));
            res.list.push_back(std::move(tp));
        }
    }
    return res;
}

void GroupConsumer::applyAssignment(PreparedAssignment && assigned)
{
    /// The partitions are taken as they were prepared, all of them at once: nothing is allocated for them here.
    fetchers.clear();
    last_served.reset();
    last_offset_reset.reset();
    partitions = std::move(assigned.partitions);
    has_assignment = true;
    publishSnapshot();

    Int32 generation = -1;
    {
        std::lock_guard lock(coordinator_mutex);
        generation = generation_id;
    }
    LOG_INFO(log, "Group '{}': assigned [{}] in generation {}", config.group_id, formatPartitions(assigned.list), generation);
    if (callbacks.on_assigned)
        callbacks.on_assigned(assigned.list);
}

void GroupConsumer::revokeAssignment()
{
    /// The connections with unanswered fetch requests are closed: nobody is going to read the responses.
    fetchers.clear();
    last_served.reset();
    last_offset_reset.reset();
    if (!has_assignment)
        return;

    std::vector<TopicPartition> list;
    list.reserve(partitions.size());
    for (const auto & [tp, partition] : partitions)
    {
        list.push_back(tp);
        consumed_before.first += partition.statistics.records_consumed;
        consumed_before.second += partition.statistics.bytes_consumed;
    }
    partitions.clear();
    has_assignment = false;
    publishSnapshot();

    LOG_INFO(log, "Group '{}': revoked [{}]", config.group_id, formatPartitions(list));
    if (callbacks.on_revoked)
        callbacks.on_revoked(list);
}

void GroupConsumer::seek(const TopicPartitionOffset & offset)
{
    const auto it = partitions.find(offset.topicPartition());
    if (it == partitions.end())
        return;
    auto & partition = it->second;
    partition.fetch_offset = offset.offset;
    partition.use_committed = false;
    partition.offset_reset_failed = false;
    partition.buffer.clear();
    partition.buffer_pos = 0;
    partition.statistics.position = -1;
    ++partition.seek_epoch;
    publishSnapshot();
}

void GroupConsumer::seekToCommitted(const TopicPartition & tp)
{
    const auto it = partitions.find(tp);
    if (it == partitions.end())
        return;
    auto & partition = it->second;
    partition.fetch_offset = -1;
    partition.use_committed = true;
    partition.offset_reset_failed = false;
    partition.buffer.clear();
    partition.buffer_pos = 0;
    partition.statistics.position = -1;
    ++partition.seek_epoch;
    publishSnapshot();
}

// -- Offsets ---------------------------------------------------------------------

void GroupConsumer::commit(const std::vector<TopicPartitionOffset> & offsets, std::chrono::milliseconds timeout)
{
    if (offsets.empty())
        return;
    const auto deadline = Deadline::after(timeout);

    Protocol::OffsetCommitRequest request;
    request.group_id = config.group_id;
    request.group_instance_id = config.group_instance_id;
    {
        std::lock_guard lock(coordinator_mutex);
        if (state != State::Stable)
            throw Exception(
                BrokerCode{BrokerError::REBALANCE_IN_PROGRESS},
                "Cannot commit offsets: the consumer is not a member of a stable generation of the group '{}'",
                config.group_id);
        request.generation_id_or_member_epoch = generation_id;
        request.member_id = member_id;
    }

    std::map<String, Protocol::OffsetCommitTopic> topics;
    for (const auto & offset : offsets)
    {
        Protocol::OffsetCommitPartition partition;
        partition.partition_index = offset.partition;
        partition.committed_offset = offset.offset;
        partition.committed_leader_epoch = offset.leader_epoch;
        partition.committed_metadata = offset.metadata;
        auto & topic = topics[offset.topic];
        topic.name = offset.topic;
        topic.partitions.push_back(std::move(partition));
    }
    for (auto & [name, topic] : topics)
        request.topics.push_back(std::move(topic));

    for (int attempt = 1;; ++attempt)
    {
        /// Whether the commit has got as far as to the request to the coordinator.
        bool connected = false;
        try
        {
            auto lease = cluster.acquireCoordinator(config.group_id, deadline);
            connected = true;
            const auto response = lease->call(request, deadline);
            for (const auto & topic : response.topics)
                for (const auto & partition : topic.partitions)
                    if (partition.error_code != BrokerError::NONE)
                        throw Exception(BrokerCode{partition.error_code}, "Cannot commit the offset of {}[{}] in the group '{}'",
                            topic.name,
                            partition.partition_index,
                            config.group_id);
            break;
        }
        catch (const Exception & e)
        {
            const Int16 code = e.getKind() == ErrorKind::Broker ? e.getBrokerCode() : BrokerError::NONE;
            if (BrokerError::isMembershipLost(code))
            {
                std::lock_guard lock(coordinator_mutex);
                onMembershipError(code, request.generation_id_or_member_epoch);
                throw;
            }
            const bool coordinator_moved = BrokerError::isCoordinatorStale(code) || code == BrokerError::COORDINATOR_LOAD_IN_PROGRESS
                || e.getKind() == ErrorKind::Connection;
            /// A coordinator that did not answer in time is looked up again by whoever asks for it next,
            /// as after a heartbeat that was not answered.
            if (e.getKind() == ErrorKind::Timeout)
                cluster.invalidateCoordinator(config.group_id);
            /// Nobody has given a connection in time, and the commit can have time left (see
            /// `Cluster::acquireControl`). It goes on to look for the coordinator while it has time, as it did
            /// when a broker that does not answer took all of it: whoever commits tries a few times in a row
            /// with no pause between the attempts, so an attempt that ends early makes them give up early.
            const bool no_connection_in_time = e.getKind() == ErrorKind::Timeout && !connected;
            const bool try_again = no_connection_in_time
                ? attempt < max_commit_coordinator_lookups
                : coordinator_moved && attempt < max_commit_attempts;
            if (!try_again || deadline.expired())
                throw;
            LOG_DEBUG(log, "Group '{}': commit attempt {} failed ({}), retrying", config.group_id, attempt, e.message());
            cluster.invalidateCoordinator(config.group_id);
            cluster.backoff(std::chrono::milliseconds{100}, deadline);
        }
    }

    for (const auto & offset : offsets)
    {
        const auto it = partitions.find(offset.topicPartition());
        if (it != partitions.end())
            it->second.statistics.committed_offset = offset.offset;
    }
    {
        std::lock_guard lock(coordinator_mutex);
        ++commits;
    }
    publishSnapshot();
}

std::vector<TopicPartitionOffset> GroupConsumer::committed(const std::vector<TopicPartition> & partitions_, std::chrono::milliseconds timeout)
{
    if (partitions_.empty())
        return {};
    return Ops::fetchCommittedOffsets(cluster, config.group_id, partitions_, Deadline::after(timeout));
}

void GroupConsumer::resolveFetchOffsets(Clock::time_point now, const Deadline & deadline)
{
    PassWaits waits{deadline};

    /// The committed offsets of the group: one request to its coordinator for all partitions that need them.
    std::vector<TopicPartition> need_committed;
    if (now >= offsets_retry_at)
    {
        for (const auto & [tp, partition] : partitions)
            if (partition.fetch_offset < 0 && !partition.offset_reset_failed && partition.use_committed)
                need_committed.push_back(tp);
    }
    if (!need_committed.empty())
    {
        try
        {
            const auto offsets = Ops::fetchCommittedOffsets(cluster, config.group_id, need_committed, requestDeadline());
            for (const auto & offset : offsets)
            {
                auto & partition = partitions.at(offset.topicPartition());
                partition.use_committed = false;
                partition.statistics.committed_offset = offset.offset;
                if (offset.offset >= 0)
                    partition.fetch_offset = offset.offset;
            }
        }
        catch (const Exception & e)
        {
            if (e.getKind() == ErrorKind::Wakeup)
                throw;
            reportError(e);
            waits.onFailure(e);
            offsets_retry_at = Clock::now() + config.retry_backoff;
        }
    }

    /// A partition without a committed offset starts from what the policy says, and it is its leader who
    /// knows where it is. Every partition is asked on its own: a leader that does not answer is the trouble
    /// of its partitions only. The partitions go in a circle that starts after the one that was asked last:
    /// when a leader does not answer and the time of the poll is over, the rest of them is left for the next
    /// poll (see `PassWaits`), and in the same order every time the partition of that leader would be asked
    /// again and again (the pause after a failure is shorter than the timeout of a request), and the ones
    /// after it never.
    auto it = last_offset_reset ? partitions.upper_bound(*last_offset_reset) : partitions.begin();
    for (size_t visited = 0; visited < partitions.size(); ++visited, ++it)
    {
        if (it == partitions.end())
            it = partitions.begin();
        const auto & tp = it->first;
        auto & partition = it->second;
        /// `use_committed`: the committed offset is not known yet, so it is not the time to reset.
        if (partition.fetch_offset >= 0 || partition.offset_reset_failed || partition.use_committed || now < partition.offset_retry_at)
            continue;
        if (!waits.allowed())
            break;

        last_offset_reset = tp;
        try
        {
            resetOffset(tp, partition);
        }
        catch (const Exception & e)
        {
            if (e.getKind() == ErrorKind::Wakeup)
                throw;
            reportError(e);
            waits.onFailure(e);
            /// From the present moment, not from the start of the pass: the request can take long.
            partition.offset_retry_at = Clock::now() + config.retry_backoff;
        }
    }
}

void GroupConsumer::resetOffset(const TopicPartition & tp, PartitionState & partition)
{
    switch (config.auto_offset_reset)
    {
        case OffsetResetPolicy::Earliest:
            partition.fetch_offset = Ops::listOffset(cluster, tp, OffsetSpec::earliest(), requestDeadline());
            LOG_DEBUG(log, "{}[{}]: no valid offset, starting from the earliest one, {}", tp.topic, tp.partition, partition.fetch_offset);
            break;
        case OffsetResetPolicy::Latest:
            partition.fetch_offset = Ops::listOffset(cluster, tp, OffsetSpec::latest(), requestDeadline());
            LOG_DEBUG(log, "{}[{}]: no valid offset, starting from the latest one, {}", tp.topic, tp.partition, partition.fetch_offset);
            break;
        case OffsetResetPolicy::Error:
            /// Reported once; the partition is not consumed until somebody seeks it.
            partition.offset_reset_failed = true;
            reportError(Exception(
                BrokerCode{BrokerError::OFFSET_OUT_OF_RANGE},
                "There is no valid offset for {}[{}] and the policy for resetting offsets is to fail",
                tp.topic,
                tp.partition));
            break;
    }
}

// -- Fetching --------------------------------------------------------------------

void GroupConsumer::serveBuffered(std::vector<ConsumedRecord> & out, size_t max_records)
{
    if (partitions.empty())
        return;

    /// Start after the partition served last, so that one busy partition does not starve the others.
    auto it = last_served ? partitions.upper_bound(*last_served) : partitions.begin();
    for (size_t visited = 0; visited < partitions.size() && out.size() < max_records; ++visited, ++it)
    {
        if (it == partitions.end())
            it = partitions.begin();
        auto & [tp, partition] = *it;
        if (partition.buffer_pos >= partition.buffer.size())
            continue;

        while (partition.buffer_pos < partition.buffer.size() && out.size() < max_records)
        {
            auto & record = partition.buffer[partition.buffer_pos];
            ++partition.buffer_pos;
            partition.statistics.position = record.offset + 1;
            ++partition.statistics.records_consumed;
            partition.statistics.bytes_consumed += (record.key ? record.key->size() : 0) + (record.value ? record.value->size() : 0);
            out.push_back(ConsumedRecord{partition.topic, tp.partition, std::move(record)});
        }
        if (partition.buffer_pos >= partition.buffer.size())
        {
            partition.buffer.clear();
            partition.buffer_pos = 0;
        }
        last_served = tp;
    }
}

void GroupConsumer::sendFetches(Clock::time_point now, const Deadline & deadline)
{
    PassWaits waits{deadline};

    struct Draft
    {
        BrokerAddress address;
        /// The partitions to fetch, in the order of `partitions`: by the topic and by the number.
        std::vector<FetchedPartition> fetched;
        /// What to ask about each of them, and the id of its topic.
        VectorWithMemoryTracking<Protocol::FetchPartition> asked;
        std::vector<TopicID> topic_ids;
    };
    std::map<Int32, Draft> drafts;

    for (auto & [tp, partition] : partitions)
    {
        if (partition.fetch_in_flight || partition.fetch_offset < 0 || partition.buffer_pos < partition.buffer.size()
            || now < partition.retry_at)
            continue;

        if (!partition.leader || now - partition.leader_resolved_at > cluster.getConfig().metadata_max_age)
        {
            /// The lookup asks a broker for the metadata when it is not known, see `PassWaits`. It has no
            /// order of its own to go around: the metadata is the same request for every partition of
            /// a topic, to a broker that the client chooses in turns.
            if (!waits.allowed())
                continue;
            try
            {
                partition.leader = cluster.leaderFor(tp, requestDeadline());
                partition.leader_resolved_at = now;
            }
            catch (const Exception & e)
            {
                if (e.getKind() == ErrorKind::Wakeup)
                    throw;
                reportError(e);
                waits.onFailure(e);
                partition.leader.reset();
                /// From the present moment, not from the start of the pass: the lookup can take long.
                partition.retry_at = Clock::now() + config.retry_backoff;
                continue;
            }
        }
        partition.statistics.leader = partition.leader->node_id;

        if (partition.read_replica && now >= partition.read_replica->expires_at)
            partition.read_replica.reset();
        const Int32 source = partition.read_replica ? partition.read_replica->node_id : partition.leader->node_id;

        const auto fetcher = fetchers.find(source);
        if (fetcher != fetchers.end() && (fetcher->second.pending || now < fetcher->second.retry_at))
            continue;

        auto & draft = drafts[source];
        draft.address = partition.read_replica ? partition.read_replica->address : partition.leader->address;
        Protocol::FetchPartition fetch_partition;
        fetch_partition.partition = tp.partition;
        fetch_partition.current_leader_epoch = partition.leader->leader_epoch;
        fetch_partition.fetch_offset = partition.fetch_offset;
        fetch_partition.partition_max_bytes = config.max_partition_fetch_bytes;
        draft.asked.push_back(fetch_partition);
        draft.topic_ids.push_back(partition.leader->topic_id);
        draft.fetched.push_back({tp, partition.fetch_offset, partition.seek_epoch});
    }

    /// The metadata can give a broker another address under the same id (see `Cluster::acquire`).
    for (auto & [node_id, draft] : drafts)
    {
        /// The partitions of a broker were looked up at different times, and they can have different addresses
        /// of it. The address is the one of the metadata that was read last: with the address of a partition
        /// that was looked up before the change, the request would go to the old address with all of them.
        if (auto address = cluster.brokerAddress(node_id))
            draft.address = std::move(*address);

        /// A fetcher keeps its connection from one poll to another. What is at the old address answers that it
        /// is not the leader, the leader is looked up again, and it is the same id: the fetches would go to
        /// the old address forever. Nothing is in flight on the connection of a fetcher that has a draft.
        ///
        /// The same for a connection whose SASL session is about to expire (KIP-368): the broker closes it
        /// when a request arrives after that. The pool replaces such a connection when it is taken or given
        /// back, and a fetcher does neither while it reads.
        if (const auto fetcher = fetchers.find(node_id); fetcher != fetchers.end() && fetcher->second.lease
            && (!fetcher->second.lease->isTo(draft.address) || (*fetcher->second.lease)->isAuthSessionExpiring()))
            dropFetcher(fetcher->second);
    }

    /// The order of the requests. First the brokers that are connected: a request to them does not wait.
    /// Then the brokers to connect to, starting after the one that was tried last. When a broker does not
    /// answer in time and the time of the poll is over, the rest of them is left for the next poll (see
    /// `PassWaits`), and in the same order every time the brokers that do not answer would be tried again and
    /// again (the pause after a failure is shorter than the timeout of a connection), and the ones after
    /// them never.
    const auto is_connected = [&](Int32 node_id)
    {
        const auto it = fetchers.find(node_id);
        return it != fetchers.end() && it->second.lease;
    };
    VectorWithMemoryTracking<Int32> order;
    order.reserve(drafts.size());
    for (const auto & [node_id, draft] : drafts)
        if (is_connected(node_id))
            order.push_back(node_id);
    const auto connected_count = static_cast<std::ptrdiff_t>(order.size());
    for (const auto & [node_id, draft] : drafts)
        if (!is_connected(node_id))
            order.push_back(node_id);
    if (last_connect_attempt)
        std::rotate(
            order.begin() + connected_count,
            std::upper_bound(order.begin() + connected_count, order.end(), *last_connect_attempt),
            order.end());

    for (const Int32 node_id : order)
    {
        if (!is_connected(node_id) && !waits.allowed())
            continue;

        auto & draft = drafts.at(node_id);
        auto & fetcher = fetchers[node_id];
        try
        {
            if (!fetcher.lease)
            {
                last_connect_attempt = node_id;
                fetcher.lease.emplace(cluster.acquire(node_id, draft.address, connectDeadline()));
            }
            auto & connection = **fetcher.lease;

            Protocol::FetchRequest request;
            request.max_wait_ms = static_cast<Int32>(config.fetch_max_wait.count());
            request.min_bytes = config.fetch_min_bytes;
            request.max_bytes = config.fetch_max_bytes;
            request.isolation_level = cluster.getConfig().isolation_level == IsolationLevel::ReadCommitted ? 1 : 0;
            request.rack_id = config.client_rack;

            /// A broker fills the partitions of a request in their order until the size of the fetch is used up,
            /// and it returns a batch that is larger than the size for a partition only to the first partition
            /// that has data. So a request starts with the partition after the one that the previous request
            /// started with, and goes around all of them, as in librdkafka: every partition is the first one in
            /// its turn, whatever the topics and the numbers of their partitions are. Otherwise the partitions
            /// at the end of the order would wait until the ones at the start have nothing to return, and under
            /// a constant load it is forever.
            size_t start = 0;
            if (fetcher.last_start)
            {
                const auto next = std::find_if(draft.fetched.begin(), draft.fetched.end(),
                    [&](const FetchedPartition & fetched) { return fetched.partition > *fetcher.last_start; });
                if (next != draft.fetched.end())
                    start = static_cast<size_t>(next - draft.fetched.begin());
            }

            /// The partitions of a topic that the start divides are two entries of the request.
            for (size_t i = 0; i < draft.fetched.size(); ++i)
            {
                const size_t index = (start + i) % draft.fetched.size();
                const String & name = draft.fetched[index].partition.topic;
                if (request.topics.empty() || request.topics.back().name != name)
                {
                    auto & topic = request.topics.emplace_back();
                    topic.name = name;
                    topic.topic_id = draft.topic_ids[index];
                }
                request.topics.back().partitions.push_back(draft.asked[index]);
            }

            /// A request of the newest version tells a topic by its id, and the metadata may have none.
            const bool topics_have_ids = std::none_of(
                draft.topic_ids.begin(), draft.topic_ids.end(), [](const TopicID & id) { return id.isZero(); });

            fetcher.pending = connection.sendRequest(request, requestDeadline(), Protocol::FetchRequest::maxVersion(topics_have_ids));
            fetcher.sent_at = Clock::now();
            fetcher.last_start = draft.fetched[start].partition;
            fetcher.fetched = std::move(draft.fetched);
            for (const auto & fetched : fetcher.fetched)
                partitions.at(fetched.partition).fetch_in_flight = true;
            ++fetch_requests;
        }
        catch (const Exception & e)
        {
            if (e.getKind() == ErrorKind::Wakeup)
            {
                /// The one who polls was interrupted while the request was being written: the connection
                /// cannot be used anymore, and the consumer can be (a query that reads from the table was
                /// cancelled, and the next one takes the same consumer).
                dropFetcher(fetcher);
                throw;
            }
            waits.onFailure(e);
            failFetcher(node_id, fetcher, e);
        }
    }
}

std::optional<GroupConsumer::Clock::time_point> GroupConsumer::nextRetryTime(Clock::time_point now) const
{
    std::optional<Clock::time_point> res;
    auto consider = [&](Clock::time_point at)
    {
        if (at > now && (!res || at < *res))
            res = at;
    };
    for (const auto & [tp, partition] : partitions)
    {
        consider(partition.retry_at);
        consider(partition.offset_retry_at);
    }
    for (const auto & [node_id, fetcher] : fetchers)
        consider(fetcher.retry_at);
    consider(offsets_retry_at);
    return res;
}

void GroupConsumer::expireFetches()
{
    /// A poll waits for the responses only as long as its own timeout, and the next poll waits
    /// again, so nothing else measures how long a request is in flight. The broker holds a fetch
    /// for at most `fetch_max_wait`; with the time for a request on top of it the answer is late.
    const auto timeout = config.fetch_max_wait + cluster.getConfig().request_timeout;
    const auto now = Clock::now();
    for (auto & [node_id, fetcher] : fetchers)
    {
        if (!fetcher.pending || now - fetcher.sent_at <= timeout)
            continue;
        /// The response has come while nobody polled the consumer: it is read as usual.
        if ((*fetcher.lease)->responseAvailable())
            continue;
        /// The connection is closed, and the partitions are fetched again over a new one.
        failFetcher(
            node_id,
            fetcher,
            Exception(ErrorKind::Timeout, "The broker {} did not answer a fetch request in {} ms", node_id, timeout.count()));
    }
}

bool GroupConsumer::receiveFetches(const Deadline & deadline, Clock::time_point now)
{
    expireFetches();

    std::vector<BrokerConnection *> waiting;
    for (auto & [node_id, fetcher] : fetchers)
        if (fetcher.pending)
            waiting.push_back(&**fetcher.lease);

    if (waiting.empty())
    {
        /// Nothing is in flight: no assignment, or everything waits for a retry after an error.
        /// `now` is the time that the pass compared the retry times with, see `poll`.
        const auto retry_at = nextRetryTime(now);
        if (!retry_at)
        {
            waitUntil(deadline);
            return false;
        }
        /// Rounded up, so that the retry time has come when the wait is over.
        const auto pause = std::chrono::ceil<std::chrono::milliseconds>(*retry_at - Clock::now());
        waitUntil(Deadline::after(deadline.remainingClamped(std::max(pause, std::chrono::milliseconds{1}))));
        return true;
    }

    if (!waitReadable(waiting, deadline))
        return false;

    /// The brokers whose responses have started to come. A connection is readable from the first byte of
    /// a response, and a response is read whole: a broker that has sent a part of it and does not send
    /// the rest is waited for as long as a request takes. Every such broker in one pass is as many times
    /// that, so the rule of the other parts of a pass is the rule of this one too (see `PassWaits`): when
    /// a response did not come whole in time and the time of the poll is over, the pass waits for no other
    /// response. What it has not read stays in its connection for the next poll, which starts with
    /// the broker after the one whose response did not come whole last: in the same order every time,
    /// the brokers that stop in the middle would be waited for again and again, and the ones after them
    /// never. A response that was read does not move the turn: after it, a broker that stops in the middle
    /// could be the next one, ahead of the brokers whose responses have come whole.
    VectorWithMemoryTracking<Int32> order;
    order.reserve(waiting.size());
    for (auto & [node_id, fetcher] : fetchers)
        if (fetcher.pending && (*fetcher.lease)->responseAvailable())
            order.push_back(node_id);
    if (last_receive_timeout)
        std::rotate(order.begin(), std::upper_bound(order.begin(), order.end(), *last_receive_timeout), order.end());

    PassWaits waits{deadline};
    for (const Int32 node_id : order)
    {
        if (!waits.allowed())
            break;

        auto & fetcher = fetchers.at(node_id);
        try
        {
            const auto pending = *fetcher.pending;
            /// The response is on its way; do not abandon it in the middle because the caller's timeout is short.
            const auto response = (*fetcher.lease)->receiveResponse<Protocol::FetchRequest>(pending, requestDeadline());
            fetcher.pending.reset();
            onFetchResponse(node_id, fetcher, response, pending.api_version);
        }
        catch (const Exception & e)
        {
            if (e.getKind() == ErrorKind::Wakeup)
            {
                /// The one who polls was interrupted in the middle of the response: the rest of it is not
                /// going to be read, so the connection cannot be used anymore, and the consumer can be
                /// (a query that reads from the table was cancelled, and the next one takes the same
                /// consumer). With the request left in flight, every poll would see that the connection
                /// has data, would not get a response out of it, and would look again at once, until
                /// the request is given up as not answered.
                dropFetcher(fetcher);
                throw;
            }
            waits.onFailure(e);
            if (e.getKind() == ErrorKind::Timeout)
                last_receive_timeout = node_id;
            failFetcher(node_id, fetcher, e);
        }
        catch (...)
        {
            /// An exception that is not of the client: there is no memory for the records of the response
            /// (the memory limit of the one who polls), or a callback has thrown. It is for the caller to
            /// see, and the consumer stays usable after it, so the request is forgotten. A response that
            /// was read whole is gone, and the partitions that were not taken out of it are fetched again.
            /// A response that was read in part has left a connection that cannot be used: with its
            /// request left in flight, the next polls would wait for it until the timeout.
            dropFetcher(fetcher);
            throw;
        }
    }
    return true;
}

void GroupConsumer::dropFetcher(Fetcher & fetcher)
{
    for (const auto & fetched : fetcher.fetched)
        if (const auto it = partitions.find(fetched.partition); it != partitions.end())
            it->second.fetch_in_flight = false;

    fetcher.pending.reset();
    fetcher.lease.reset();
    fetcher.fetched.clear();
}

void GroupConsumer::failFetcher(Int32 node_id, Fetcher & fetcher, const Exception & e)
{
    reportError(e);
    ++fetch_errors;

    const auto retry_at = Clock::now() + config.retry_backoff;
    std::set<String> topics_to_invalidate;
    for (auto & [tp, partition] : partitions)
    {
        if (!partition.leader)
            continue;
        if (partition.read_replica)
        {
            /// Back to the leader, which is still fine.
            if (partition.read_replica->node_id != node_id)
                continue;
            partition.read_replica.reset();
        }
        else
        {
            if (partition.leader->node_id != node_id)
                continue;
            partition.leader.reset();
            topics_to_invalidate.insert(tp.topic);
        }
        partition.fetch_in_flight = false;
        partition.retry_at = retry_at;
    }
    for (const auto & topic : topics_to_invalidate)
        cluster.invalidateTopic(topic);

    fetcher.pending.reset();
    fetcher.lease.reset();
    fetcher.fetched.clear();
    fetcher.retry_at = retry_at;
}

void GroupConsumer::onFetchResponse(Int32 node_id, Fetcher & fetcher, const Protocol::FetchResponse & response, Int16 version)
{
    const bool by_id = Protocol::FetchRequest::usesTopicIds(version);
    const bool read_committed = cluster.getConfig().isolation_level == IsolationLevel::ReadCommitted;
    const auto retry_at = Clock::now() + config.retry_backoff;

    const auto fetched_partitions = std::move(fetcher.fetched);
    fetcher.fetched.clear();

    /// The request is not in flight anymore for any partition of it, whatever happens to the response
    /// below. The records of a partition can be more than the memory limit of the one who polls lets in,
    /// and that is thrown out of here as it is: the partitions after that one are as they were before
    /// the fetch, and the next poll fetches them again. With the mark left on them, nothing would.
    for (const auto & fetched : fetched_partitions)
        if (const auto it = partitions.find(fetched.partition); it != partitions.end())
            it->second.fetch_in_flight = false;

    if (response.error_code != BrokerError::NONE)
    {
        ++fetch_errors;
        reportError(Exception(BrokerCode{response.error_code}, "A fetch request failed"));
    }

    for (const auto & fetched : fetched_partitions)
    {
        const auto it = partitions.find(fetched.partition);
        if (it == partitions.end())
            continue;
        const auto & tp = it->first;
        auto & partition = it->second;
        /// The position was changed while the request was in flight: the response is about the old one.
        if (partition.seek_epoch != fetched.seek_epoch || !partition.leader)
            continue;
        if (response.error_code != BrokerError::NONE)
        {
            partition.read_replica.reset();
            partition.retry_at = retry_at;
            continue;
        }

        const Protocol::FetchPartitionResponse * found = nullptr;
        for (const auto & topic : response.responses)
            if (by_id ? topic.topic_id == partition.leader->topic_id : topic.name == tp.topic)
                for (const auto & candidate : topic.partitions)
                    if (candidate.partition_index == tp.partition)
                        found = &candidate;
        if (!found)
        {
            ++fetch_errors;
            reportError(Exception(ErrorKind::Protocol, "The fetch response has nothing about {}[{}]", tp.topic, tp.partition));
            partition.read_replica.reset();
            partition.retry_at = retry_at;
            continue;
        }

        if (found->error_code != BrokerError::NONE && partition.read_replica)
        {
            /// The replica cannot serve the fetch (it is behind, or not a replica anymore). The
            /// leader knows better, also whether the offset is really out of range.
            LOG_DEBUG(
                log,
                "{}[{}]: the fetch from the replica {} was answered with {}, going back to the leader",
                tp.topic,
                tp.partition,
                partition.read_replica->node_id,
                brokerErrorName(found->error_code));
            partition.read_replica.reset();
            partition.retry_at = retry_at;
            continue;
        }
        if (found->error_code == BrokerError::OFFSET_OUT_OF_RANGE)
        {
            LOG_WARNING(
                log,
                "{}[{}]: the offset {} is out of range, resetting it according to the policy",
                tp.topic,
                tp.partition,
                partition.fetch_offset);
            partition.fetch_offset = -1;
            partition.use_committed = false;
            continue;
        }
        if (isLeaderStale(found->error_code))
        {
            LOG_DEBUG(
                log,
                "{}[{}]: the fetch was answered with {}, looking up the leader again",
                tp.topic,
                tp.partition,
                brokerErrorName(found->error_code));
            partition.leader.reset();
            partition.retry_at = retry_at;
            cluster.invalidateTopic(tp.topic);
            continue;
        }
        if (found->error_code != BrokerError::NONE)
        {
            ++fetch_errors;
            reportError(Exception(BrokerCode{found->error_code}, "Cannot fetch from {}[{}]", tp.topic, tp.partition));
            partition.retry_at = retry_at;
            continue;
        }

        partition.statistics.high_watermark = found->high_watermark;
        partition.statistics.last_stable_offset = found->last_stable_offset;
        partition.statistics.log_start_offset = found->log_start_offset;

        if (found->preferred_read_replica >= 0 && found->preferred_read_replica != node_id)
        {
            /// KIP-392: the leader sends no data and names the replica to fetch from instead.
            const auto known = cluster.knownBrokers();
            std::optional<BrokerAddress> address;
            for (const auto & broker : known.brokers)
                if (broker.node_id == found->preferred_read_replica)
                    address = BrokerAddress{broker.host, static_cast<UInt16>(broker.port)};
            if (address)
            {
                LOG_DEBUG(
                    log,
                    "{}[{}]: the leader prefers the fetches to go to the replica {}",
                    tp.topic,
                    tp.partition,
                    found->preferred_read_replica);
                partition.read_replica
                    = ReadReplica{found->preferred_read_replica, *address, Clock::now() + cluster.getConfig().metadata_max_age};
            }
            else
            {
                /// The replica is not in the metadata: refresh it and ask the leader again.
                partition.leader.reset();
                partition.retry_at = retry_at;
                cluster.invalidateTopic(tp.topic);
            }
            continue;
        }

        if (!found->records || found->records->empty())
            continue;

        try
        {
            VectorWithMemoryTracking<Protocol::AbortedTransactionRange> aborted;
            if (read_committed && found->aborted_transactions)
                for (const auto & transaction : *found->aborted_transactions)
                    aborted.push_back({transaction.producer_id, transaction.first_offset});
            auto assembled = Protocol::assembleFetchedRecords(*found->records, partition.fetch_offset, read_committed, std::move(aborted));
            partition.buffer = std::move(assembled.records);
            partition.buffer_pos = 0;
            partition.fetch_offset = assembled.next_offset;
        }
        catch (const Exception & e)
        {
            /// A batch that cannot be decoded. The other partitions of the response are fine.
            ++fetch_errors;
            reportError(e);
            partition.retry_at = retry_at;
        }
    }
}

// -- Observability ---------------------------------------------------------------

void GroupConsumer::publishSnapshot()
{
    std::scoped_lock lock(coordinator_mutex, snapshot_mutex);
    snapshot.state = stateName(state);
    snapshot.member_id = member_id;
    snapshot.generation_id = generation_id;
    snapshot.assignment_strategy = assignment_strategy;
    snapshot.rebalances = rebalances;
    snapshot.rebalance_age_ms = last_rebalance
        ? std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - *last_rebalance).count()
        : -1;
    snapshot.fetch_requests = fetch_requests;
    snapshot.fetch_errors = fetch_errors;
    snapshot.commits = commits;
    snapshot.heartbeats = heartbeats;

    /// The names are copied only when the assignment changes.
    if (snapshot.partitions.size() != partitions.size())
        snapshot.partitions.assign(partitions.size(), {});
    snapshot.records_consumed = consumed_before.first;
    snapshot.bytes_consumed = consumed_before.second;
    auto dst = snapshot.partitions.begin();
    for (const auto & [tp, partition] : partitions)
    {
        if (dst->partition != tp)
            dst->partition = tp;
        dst->position = partition.statistics.position;
        dst->fetch_offset = partition.fetch_offset;
        dst->committed_offset = partition.statistics.committed_offset;
        dst->high_watermark = partition.statistics.high_watermark;
        dst->last_stable_offset = partition.statistics.last_stable_offset;
        dst->log_start_offset = partition.statistics.log_start_offset;
        dst->leader = partition.statistics.leader;
        dst->records_consumed = partition.statistics.records_consumed;
        dst->bytes_consumed = partition.statistics.bytes_consumed;
        dst->records_buffered = partition.buffer.size() - partition.buffer_pos;
        snapshot.records_consumed += partition.statistics.records_consumed;
        snapshot.bytes_consumed += partition.statistics.bytes_consumed;
        ++dst;
    }
}

std::vector<TopicPartition> GroupConsumer::getAssignment() const
{
    std::lock_guard lock(snapshot_mutex);
    std::vector<TopicPartition> res;
    res.reserve(snapshot.partitions.size());
    for (const auto & partition : snapshot.partitions)
        res.push_back(partition.partition);
    return res;
}

std::vector<TopicPartitionOffset> GroupConsumer::getPositions() const
{
    std::lock_guard lock(snapshot_mutex);
    std::vector<TopicPartitionOffset> res;
    res.reserve(snapshot.partitions.size());
    for (const auto & partition : snapshot.partitions)
    {
        TopicPartitionOffset offset;
        offset.topic = partition.partition.topic;
        offset.partition = partition.partition.partition;
        offset.offset = partition.position;
        res.push_back(std::move(offset));
    }
    return res;
}

String GroupConsumer::getMemberID() const
{
    std::lock_guard lock(snapshot_mutex);
    return snapshot.member_id;
}

GroupConsumer::Statistics GroupConsumer::getStatistics() const
{
    std::lock_guard lock(snapshot_mutex);
    return snapshot;
}

}
