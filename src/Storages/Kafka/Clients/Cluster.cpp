#include <Storages/Kafka/Clients/Cluster.h>

#include <Storages/Kafka/Clients/Net/TCPTransport.h>
#include <Storages/Kafka/Clients/Net/TLSTransport.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>
#include <Storages/Kafka/Clients/Protocol/Messages/FindCoordinator.h>
#include <Storages/Kafka/Clients/SASLAuthentication.h>

#include "config.h"

#include <Common/logger_useful.h>
#include <Common/re2.h>

#include <algorithm>
#include <charconv>

#include <poll.h>

namespace DB::Kafka
{

namespace
{

/// The addresses of the configuration have pseudo node ids from this one down, see `Cluster::controlCandidates`.
constexpr Int32 first_bootstrap_node_id = -1000;

/// The address is compared as it was given to the connection, which is how the metadata has it.
bool isConnectedTo(const BrokerConnection & connection, const BrokerAddress & address)
{
    return connection.getHost() == address.host && connection.getPort() == address.port;
}

}

BrokerAddress parseBrokerAddress(const String & entry)
{
    static constexpr UInt16 default_port = 9092;

    String host;
    std::string_view port_str;
    if (entry.starts_with('['))
    {
        /// An IPv6 literal. The brackets separate the address, which has colons, from the port. The host is the
        /// address alone: with the brackets it is neither a name nor an address of a TLS certificate, and it is
        /// not the host of a Kerberos principal.
        const auto closing = entry.find(']');
        if (closing == String::npos)
            throw Exception(ErrorKind::Config, "Invalid broker address '{}'", entry);
        host = entry.substr(1, closing - 1);
        const std::string_view rest = std::string_view(entry).substr(closing + 1);
        if (rest.empty() && !host.empty())
            return {host, default_port};
        if (!rest.starts_with(':'))
            throw Exception(ErrorKind::Config, "Invalid broker address '{}'", entry);
        port_str = rest.substr(1);
    }
    else
    {
        const auto colon = entry.rfind(':');
        if (colon == String::npos)
            return {entry, default_port};
        host = entry.substr(0, colon);
        port_str = std::string_view(entry).substr(colon + 1);
    }

    UInt16 port = 0;
    const auto [parsed_end, error] = std::from_chars(port_str.data(), port_str.data() + port_str.size(), port);
    if (error != std::errc() || parsed_end != port_str.data() + port_str.size() || host.empty() || port == 0)
        throw Exception(ErrorKind::Config, "Invalid broker address '{}'", entry);
    return {host, port};
}

Cluster::Cluster(ClientConfig config_, TransportFactory factory_)
    : config(std::move(config_))
    , wakeup_source(std::make_shared<Net::WakeupSource>())
    , factory(std::move(factory_))
    , log(config.log)
{
    if (config.bootstrap_brokers.empty())
        throw Exception(ErrorKind::Config, "The bootstrap_brokers list must not be empty");
    for (const auto & entry : config.bootstrap_brokers)
        bootstrap.push_back(parseBrokerAddress(entry));

    for (const auto & pattern : config.excluded_topics)
    {
        auto expression = std::make_shared<const re2::RE2>(pattern, re2::RE2::Quiet);
        if (!expression->ok())
            throw Exception(
                ErrorKind::Config, "Invalid regular expression '{}' in the list of excluded topics: {}", pattern, expression->error());
        excluded_topics.push_back(std::move(expression));
    }

    /// Fail close on inconsistent security settings instead of silently
    /// downgrading (an ignored credential or TLS block hides a misconfiguration).
    if (usesSASL(config.security_protocol) && !config.sasl)
        throw Exception(
            ErrorKind::Config, "The security protocol '{}' requires SASL credentials", securityProtocolName(config.security_protocol));
    if (!usesSASL(config.security_protocol) && config.sasl)
        throw Exception(
            ErrorKind::Config,
            "SASL credentials are set, but the security protocol '{}' does not use SASL",
            securityProtocolName(config.security_protocol));
    /// Catch mechanisms this build cannot speak (SCRAM without SSL, GSSAPI
    /// without krb5) and incomplete credentials at construction, not at the
    /// first connect.
    if (config.sasl)
        checkSASLMechanismSupported(*config.sasl);
    if (!usesTLS(config.security_protocol) && config.tls)
        throw Exception(
            ErrorKind::Config,
            "TLS settings are set, but the security protocol '{}' does not use TLS",
            securityProtocolName(config.security_protocol));
#if !USE_SSL
    if (usesTLS(config.security_protocol))
        throw Exception(
            ErrorKind::NotSupported,
            "The security protocol '{}' requires a build with SSL support",
            securityProtocolName(config.security_protocol));
#endif

    if (!factory)
    {
        auto wakeup = std::shared_ptr<const Net::WakeupSource>(wakeup_source);
        /// Shared by all connections of the client: a connection is made anew for every attempt, and the attempts
        /// to a host name with several addresses have to get to every address.
        auto rotation = std::make_shared<Net::AddressRotation>();
        if (usesTLS(config.security_protocol))
        {
#if USE_SSL
            factory = [wakeup, rotation, tls = config.tls.value_or(TLSConfig{})]() -> std::unique_ptr<Net::Transport>
            { return std::make_unique<Net::TLSTransport>(wakeup, tls, rotation); };
#endif
        }
        else
        {
            factory = [wakeup, rotation]() -> std::unique_ptr<Net::Transport>
            { return std::make_unique<Net::TCPTransport>(wakeup, rotation); };
        }
    }
}

Cluster::~Cluster() = default;

std::unique_ptr<BrokerConnection> Cluster::makeConnection() const
{
    ConnectionOptions options;
    options.client_id = config.client_id;
    options.sasl = config.sasl;
    options.receive_message_max_bytes = config.receive_message_max_bytes;
    options.log = config.log;
    return std::make_unique<BrokerConnection>(factory(), std::move(options));
}

// -- Lease ---------------------------------------------------------------------

Cluster::Lease::Lease(Cluster & cluster_, Int32 node_id_, std::unique_ptr<BrokerConnection> connection_, bool pooled_)
    : cluster(&cluster_)
    , node_id(node_id_)
    , connection(std::move(connection_))
    , pooled(pooled_)
{
}

Cluster::Lease::Lease(Lease && other) noexcept
    : cluster(other.cluster)
    , node_id(other.node_id)
    , connection(std::move(other.connection))
    , pooled(other.pooled)
{
    other.cluster = nullptr;
}

Cluster::Lease::~Lease()
{
    if (cluster && connection)
        cluster->releaseConnection(node_id, std::move(connection), pooled);
}

bool Cluster::Lease::isTo(const BrokerAddress & address) const
{
    return isConnectedTo(*connection, address);
}

void Cluster::releaseConnection(Int32 node_id, std::unique_ptr<BrokerConnection> connection, bool pooled)
{
    std::lock_guard lock(pools_mutex);
    auto & pool = pools[node_id];
    if (!pooled)
        return; // ephemeral: drop silently
    /// A connection with pipelined responses still in flight must never serve
    /// another caller — drop it with the socket. The same for connections whose
    /// SASL session is about to expire (KIP-368): the broker will kill them.
    if (connection->isOpen() && !connection->isPoisoned() && connection->getOutstanding() == 0 && !connection->isAuthSessionExpiring())
        pool.idle.push_back(std::move(connection));
    else
        --pool.total;
}

Cluster::Lease Cluster::acquire(Int32 node_id, const BrokerAddress & address, const Net::Deadline & deadline)
{
    bool pooled = false;
    {
        std::lock_guard lock(pools_mutex);
        auto & pool = pools[node_id];
        while (!pool.idle.empty())
        {
            auto connection = std::move(pool.idle.back());
            pool.idle.pop_back();
            /// Drop pooled connections whose SASL session is about to expire (KIP-368).
            if (connection->isAuthSessionExpiring())
            {
                --pool.total;
                continue;
            }
            /// The broker has another address now. What is at the old one, if anything, answers that it is not
            /// the leader or the coordinator, the connection stays clean and comes back here, and the one who
            /// asks for the broker would get it again and again, whatever the metadata says.
            if (!isConnectedTo(*connection, address))
            {
                LOG_DEBUG(
                    log,
                    "The broker {} is at {}:{} now: the connection to {}:{} is dropped",
                    node_id,
                    address.host,
                    address.port,
                    connection->getHost(),
                    connection->getPort());
                --pool.total;
                continue;
            }
            return Lease(*this, node_id, std::move(connection), true);
        }
        if (pool.total < config.max_connections_per_broker)
        {
            ++pool.total;
            pooled = true;
        }
    }
    std::unique_ptr<BrokerConnection> connection;
    try
    {
        /// Before the transport exists: an address that is refused gets no connection and no credentials.
        if (config.connection_validator)
            config.connection_validator(address.host, address.port);
        connection = makeConnection();
        connection->open(address.host, address.port, deadline);
    }
    catch (...)
    {
        if (pooled)
        {
            std::lock_guard lock(pools_mutex);
            --pools[node_id].total;
        }
        throw;
    }
    {
        /// The address has set up a connection, for whoever needed one: see `control_unanswered`. An idle
        /// connection of the pool, above, tells nothing about what its address does now.
        std::lock_guard lock(pools_mutex);
        control_unanswered.erase(std::pair{address.host, address.port});
    }
    return Lease(*this, node_id, std::move(connection), pooled);
}

Cluster::ControlCandidates Cluster::controlCandidates()
{
    ControlCandidates candidates;
    {
        std::lock_guard lock(cache_mutex);
        for (const auto & [node_id, broker] : brokers)
            candidates.emplace_back(node_id, BrokerAddress{broker.host, static_cast<UInt16>(broker.port)});
    }
    const size_t known = candidates.size();

    /// The addresses of the configuration. The client starts with them, and it comes back to them when
    /// the brokers that it has learned do not give a connection: all of them can get other addresses at once
    /// (the only broker of a cluster is started again under another name), and then nothing but
    /// the configuration tells where the cluster is. librdkafka does the same (`rd_kafka_rebootstrap`).
    if (known == 0 || config.rebootstrap)
    {
        for (size_t i = 0; i < bootstrap.size(); ++i)
        {
            /// An address of the configuration that is the address of a known broker is the same candidate.
            const auto has_the_address = [&](const auto & candidate)
            {
                return candidate.second.host == bootstrap[i].host && candidate.second.port == bootstrap[i].port;
            };
            if (std::any_of(candidates.begin(), candidates.begin() + static_cast<ptrdiff_t>(known), has_the_address))
                continue;
            /// They get stable pseudo node ids from -1000 down, so that they pool separately from real brokers.
            candidates.emplace_back(first_bootstrap_node_id - static_cast<Int32>(i), bootstrap[i]);
        }
    }

    std::lock_guard lock(pools_mutex);

    /// What is not a candidate anymore is forgotten: the old address of a broker that has moved.
    std::erase_if(control_unanswered, [&](const auto & unanswered)
    {
        return std::ranges::none_of(candidates, [&](const auto & candidate)
        {
            return candidate.second.host == unanswered.first.first && candidate.second.port == unanswered.first.second;
        });
    });

    /// A candidate that did not answer when it was asked last is asked after the ones that did, and the one
    /// that was asked longest ago is the first of such candidates. So a candidate that drops the packets takes
    /// the time of one connection, and not of every call, and when no candidate answers, each of them has its
    /// turn, also in the calls that have the time for one candidate only. This is by address, and whoever
    /// asks marks the address in the same way: the callers of several threads do not make each other skip
    /// a candidate.
    ControlCandidates answering_known;
    ControlCandidates answering_configured;
    VectorWithMemoryTracking<std::pair<UInt64, size_t>> unanswered;
    for (size_t i = 0; i < candidates.size(); ++i)
    {
        const auto it = control_unanswered.find(std::pair{candidates[i].second.host, candidates[i].second.port});
        if (it != control_unanswered.end())
            unanswered.emplace_back(it->second, i);
        else if (i < known)
            answering_known.push_back(std::move(candidates[i]));
        else
            answering_configured.push_back(std::move(candidates[i]));
    }

    /// The known brokers that answer in a circle, and the addresses of the configuration after them, in a circle
    /// too: a call gets to them when no known broker gives a connection. The circle is of the ones that answer:
    /// with the others in it, the broker after one that does not answer would be the first twice as often.
    const size_t start = control_round_robin;
    ++control_round_robin;
    const auto rotate = [&](ControlCandidates & list)
    {
        if (!list.empty())
            std::rotate(list.begin(), list.begin() + static_cast<ptrdiff_t>(start % list.size()), list.end());
    };
    rotate(answering_known);
    rotate(answering_configured);
    std::sort(unanswered.begin(), unanswered.end());

    ControlCandidates result;
    result.reserve(candidates.size());
    result.insert(result.end(), answering_known.begin(), answering_known.end());
    result.insert(result.end(), answering_configured.begin(), answering_configured.end());
    for (const auto & [_, i] : unanswered)
        result.push_back(std::move(candidates[i]));
    return result;
}

Cluster::Lease Cluster::acquireControl(const Net::Deadline & deadline)
{
    const auto candidates = controlCandidates();
    const bool brokers_are_known
        = std::ranges::any_of(candidates, [](const auto & candidate) { return candidate.first > first_bootstrap_node_id; });

    std::exception_ptr timeout;
    std::exception_ptr last_error;
    for (const auto & [node_id, address] : candidates)
    {
        /// A candidate has the time of the setup of one connection, also when the call has more: a candidate
        /// that drops the packets must not take the time of the ones after it.
        const auto time_for_setup = deadline.remainingClamped(config.connect_timeout);
        try
        {
            auto lease = acquire(node_id, address, Net::Deadline::after(time_for_setup));
            if (brokers_are_known && node_id <= first_bootstrap_node_id)
                LOG_INFO(
                    log,
                    "{}:{} of the configured list of brokers is asked: the brokers of the metadata have not given a connection",
                    address.host,
                    address.port);
            return lease;
        }
        catch (const Exception & e)
        {
            if (e.getKind() == ErrorKind::Wakeup)
                throw;
            if (e.getKind() == ErrorKind::Timeout)
            {
                /// The candidate is remembered when it had its time: the whole time of a setup, or all the time
                /// that the call had, when no candidate before it has taken a part of that time by not
                /// answering. One that got what such a candidate had left is not remembered: its number would
                /// be the larger of the two, so it would be asked after that candidate again, and with calls
                /// whose time is a little longer than the time of a setup it would never get the time that it
                /// needs. A candidate that had no time at all was not asked.
                const bool had_its_time = time_for_setup == config.connect_timeout || !timeout;
                if (had_its_time && time_for_setup.count() > 0)
                {
                    std::lock_guard lock(pools_mutex);
                    ++control_unanswered_attempts;
                    control_unanswered[std::pair{address.host, address.port}] = control_unanswered_attempts;
                }
                /// The time of the call is over, and not only the time of the candidate.
                if (deadline.expired())
                    throw;
                if (!timeout)
                    timeout = std::current_exception();
            }
            last_error = std::current_exception();
            LOG_DEBUG(log, "Control connection to {}:{} failed: {}", address.host, address.port, e.message());
        }
    }
    /// The call has waited for a candidate that did not answer: whoever called has to know that it took
    /// the time, whatever the candidates after that one have said.
    if (timeout)
        std::rethrow_exception(timeout);
    if (last_error)
        std::rethrow_exception(last_error);
    throw Exception(ErrorKind::Connection, "No brokers reachable");
}

// -- Metadata cache --------------------------------------------------------------

bool Cluster::isTopicExcluded(const String & topic) const
{
    return std::ranges::any_of(excluded_topics, [&](const auto & expression) { return re2::RE2::PartialMatch(topic, *expression); });
}

void Cluster::refreshMetadata(
    const std::vector<String> & topics_, bool allow_auto_create, bool tolerate_topic_errors, const Net::Deadline & deadline)
{
    Protocol::MetadataRequest request;
    request.topics.emplace();
    for (const auto & topic : topics_)
    {
        /// An excluded topic does not exist for the client. It is not asked from the brokers
        /// either, so that the request does not create it.
        if (isTopicExcluded(topic))
        {
            if (!tolerate_topic_errors)
                throw Exception(
                    BrokerCode{BrokerError::UNKNOWN_TOPIC_OR_PARTITION},
                    "Topic '{}' is in the list of excluded topics (`topic.blacklist`), which makes it unknown to the client",
                    topic);
            continue;
        }
        Protocol::MetadataRequestTopic entry;
        entry.name = topic;
        request.topics->push_back(std::move(entry));
    }
    request.allow_auto_topic_creation = allow_auto_create;

    auto lease = acquireControl(deadline);
    auto response = lease->call(request, deadline);

    /// Allocated before the cache is changed: the brokers of the cache are the ones of one response, all of
    /// them or none of them, also when the limit of memory refuses a part of them.
    MapWithMemoryTracking<Int32, BrokerMetadata> new_brokers;
    for (const auto & broker : response.brokers)
        new_brokers[broker.node_id] = BrokerMetadata{broker.node_id, broker.host, broker.port, broker.rack};

    std::lock_guard lock(cache_mutex);
    brokers = std::move(new_brokers);
    cluster_id = response.cluster_id;
    controller_id = response.controller_id;

    /// A topic is cached whole or stays as it was, so what is thrown in the middle (an error of a topic, the
    /// limit of memory) leaves the cache as a refresh of the topics before it would.
    const auto now = std::chrono::steady_clock::now();
    for (auto & topic : response.topics)
    {
        if (!topic.name || isTopicExcluded(*topic.name))
            continue;
        if (topic.error_code != BrokerError::NONE && topic.error_code != BrokerError::LEADER_NOT_AVAILABLE)
        {
            topics.erase(*topic.name);
            if (tolerate_topic_errors)
                continue;
            throw Exception(BrokerCode{topic.error_code}, "Metadata for topic '{}' failed", *topic.name);
        }
        /// The name stays in what is cached.
        const String name = *topic.name;
        topics.insert_or_assign(name, CachedTopic{std::move(topic), now});
    }
    LOG_DEBUG(log, "Metadata refreshed: {} brokers, {} topics", response.brokers.size(), response.topics.size());
}

Protocol::MetadataTopic Cluster::topicMetadata(const String & topic, const Net::Deadline & deadline, bool force_refresh)
{
    if (!force_refresh)
    {
        std::lock_guard lock(cache_mutex);
        const auto it = topics.find(topic);
        if (it != topics.end())
        {
            const auto age = std::chrono::steady_clock::now() - it->second.fetched_at;
            if (age < config.metadata_max_age)
                return it->second.raw;
        }
    }
    refreshMetadata({topic}, false, false, deadline);
    std::lock_guard lock(cache_mutex);
    const auto it = topics.find(topic);
    if (it == topics.end())
        throw Exception(BrokerCode{BrokerError::UNKNOWN_TOPIC_OR_PARTITION}, "Topic '{}' missing from metadata response", topic);
    return it->second.raw;
}

std::optional<Protocol::MetadataTopic> Cluster::cachedTopic(const String & topic) const
{
    std::lock_guard lock(cache_mutex);
    const auto it = topics.find(topic);
    if (it == topics.end())
        return std::nullopt;
    return it->second.raw;
}

LeaderRef Cluster::leaderFor(const TopicPartition & tp, const Net::Deadline & deadline)
{
    for (int attempt = 0; attempt < 2; ++attempt)
    {
        const bool force = attempt > 0;
        const auto topic = topicMetadata(tp.topic, deadline, force);
        const Protocol::MetadataPartition * partition = nullptr;
        for (const auto & p : topic.partitions)
            if (p.partition_index == tp.partition)
                partition = &p;
        if (!partition)
        {
            if (!force)
                continue;
            throw Exception(BrokerCode{BrokerError::UNKNOWN_TOPIC_OR_PARTITION}, "Partition {} of topic '{}' does not exist",
                tp.partition,
                tp.topic);
        }
        if (partition->leader_id < 0)
        {
            if (!force)
                continue;
            throw Exception(BrokerCode{BrokerError::LEADER_NOT_AVAILABLE}, "No leader for {}[{}]", tp.topic, tp.partition);
        }
        std::lock_guard lock(cache_mutex);
        const auto broker = brokers.find(partition->leader_id);
        if (broker == brokers.end())
        {
            if (!force)
                continue;
            throw Exception(BrokerCode{BrokerError::BROKER_NOT_AVAILABLE}, "Leader node {} not in broker list",
                partition->leader_id);
        }
        LeaderRef ref;
        ref.node_id = partition->leader_id;
        ref.leader_epoch = partition->leader_epoch;
        ref.topic_id = topic.topic_id;
        ref.address = {broker->second.host, static_cast<UInt16>(broker->second.port)};
        return ref;
    }
    throw Exception(BrokerCode{BrokerError::LEADER_NOT_AVAILABLE}, "Leader resolution failed for {}", tp.topic);
}

void Cluster::invalidateTopic(const String & topic)
{
    std::lock_guard lock(cache_mutex);
    topics.erase(topic);
}

Cluster::Lease Cluster::acquireCoordinator(const String & group, const Net::Deadline & deadline)
{
    return acquireCoordinatorImpl(group, &deadline);
}

Cluster::Lease Cluster::acquireCoordinatorWithConfiguredTimeouts(const String & group)
{
    return acquireCoordinatorImpl(group, nullptr);
}

Cluster::Lease Cluster::acquireCoordinatorImpl(const String & group, const Net::Deadline * deadline)
{
    /// Without a deadline of the caller, each step has the time that the configuration gives it, from
    /// the moment when the step starts.
    const auto setup_deadline = [&]() -> Net::Deadline
    {
        return deadline ? *deadline : Net::Deadline::after(config.connect_timeout);
    };
    const auto request_deadline = [&]() -> Net::Deadline
    {
        return deadline ? *deadline : Net::Deadline::after(config.request_timeout);
    };

    std::optional<std::pair<Int32, BrokerAddress>> cached;
    {
        std::lock_guard lock(cache_mutex);
        const auto it = coordinators.find(group);
        if (it != coordinators.end())
        {
            cached = it->second;
            /// A broker has one address at a time, the one that was learned last (see below). With the address
            /// of the lookup here and another one of the metadata for the fetches, each of the two would take
            /// the connections of the broker away from the other (see `acquire`).
            if (const auto broker = brokers.find(cached->first); broker != brokers.end())
                cached->second = BrokerAddress{broker->second.host, static_cast<UInt16>(broker->second.port)};
        }
    }
    /// Not under the lock: it can open a connection, and the other threads need the cache meanwhile.
    if (cached)
        return acquire(cached->first, cached->second, setup_deadline());

    Protocol::FindCoordinatorRequest request;
    request.key_type = Protocol::coordinator_type_group;
    request.coordinator_keys = {group};
    Protocol::FindCoordinatorResponse response;
    {
        auto lease = acquireControl(setup_deadline());
        response = lease->call(request, request_deadline());
    }
    const Protocol::Coordinator * coordinator = nullptr;
    for (const auto & c : response.coordinators)
        if (c.key == group)
            coordinator = &c;
    /// FindCoordinator v1-v3 responses carry one coordinator without echoing
    /// the key; accept the single entry.
    if (!coordinator && response.coordinators.size() == 1 && response.coordinators.front().key.empty())
        coordinator = &response.coordinators.front();
    if (!coordinator)
        throw Exception(ErrorKind::Protocol, "FindCoordinator response misses group '{}'", group);
    if (coordinator->error_code != BrokerError::NONE)
        throw Exception(BrokerCode{coordinator->error_code}, "Coordinator lookup for group '{}' failed{}",
            group,
            coordinator->error_message ? ": " + *coordinator->error_message : String{});

    const BrokerAddress address{coordinator->host, static_cast<UInt16>(coordinator->port)};
    {
        std::lock_guard lock(cache_mutex);
        coordinators[group] = {coordinator->node_id, address};
        /// The response is newer than the metadata. If it has another address for the broker, the broker has
        /// moved, and the metadata that will be read next will say the same (librdkafka updates a broker from
        /// both responses as well, `rd_kafka_broker_update`).
        if (const auto broker = brokers.find(coordinator->node_id); broker != brokers.end())
        {
            broker->second.host = coordinator->host;
            broker->second.port = coordinator->port;
        }
    }
    LOG_DEBUG(log, "Coordinator for group '{}' is node {}", group, coordinator->node_id);
    return acquire(coordinator->node_id, address, setup_deadline());
}

void Cluster::invalidateCoordinator(const String & group)
{
    std::lock_guard lock(cache_mutex);
    coordinators.erase(group);
}

Cluster::BrokersSnapshot Cluster::knownBrokers() const
{
    std::lock_guard lock(cache_mutex);
    BrokersSnapshot snapshot;
    for (const auto & [id, broker] : brokers)
        snapshot.brokers.push_back(broker);
    snapshot.cluster_id = cluster_id;
    snapshot.controller_id = controller_id;
    return snapshot;
}

std::optional<BrokerAddress> Cluster::brokerAddress(Int32 node_id) const
{
    std::lock_guard lock(cache_mutex);
    const auto it = brokers.find(node_id);
    if (it == brokers.end())
        return std::nullopt;
    return BrokerAddress{it->second.host, static_cast<UInt16>(it->second.port)};
}

void Cluster::backoff(std::chrono::milliseconds duration, const Net::Deadline & deadline) const
{
    const auto until = Net::Deadline::after(duration);
    const UInt64 start_generation = wakeup_source->getGeneration();
    for (;;)
    {
        if (wakeup_source->getGeneration() != start_generation)
        {
            wakeup_source->drain();
            throw Exception(ErrorKind::Wakeup, "Backoff interrupted by wakeup()");
        }
        Net::InterruptionScope::throwIfRequested("Backoff");
        if (deadline.expired())
            throw Exception(ErrorKind::Timeout, "Operation timed out during retry backoff");
        if (until.expired())
            return;
        pollfd fd{wakeup_source->getFd(), POLLIN, 0};
        const auto slice = std::min(until.remainingClamped(std::chrono::milliseconds{50}),
                                    deadline.remainingClamped(std::chrono::milliseconds{50}));
        ::poll(&fd, 1, static_cast<int>(slice.count()));
        if ((fd.revents & POLLIN) != 0)
            wakeup_source->drain();
    }
}

}
