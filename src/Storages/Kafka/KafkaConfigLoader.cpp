#include <Storages/Kafka/KafkaConfigLoader.h>

#include "config.h"

#include <Access/Common/SQLSecurityDefs.h>
#include <Access/KerberosInit.h>
#include <Storages/Kafka/AWSMSKIAMAuth.h>
#include <Storages/Kafka/Clients/Error.h>
#include <Storages/Kafka/Clients/Partitioner.h>
#include <Storages/Kafka/KafkaOAuthBearerOIDC.h>
#include <Storages/Kafka/KafkaSettings.h>
#include <Storages/Kafka/StorageKafka.h>
#include <Storages/Kafka/StorageKafka2.h>
#include <Storages/Kafka/StorageKafkaUtils.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Interpreters/Context.h>
#include <IO/ReadHelpers.h>
#include <IO/S3/getAvailabilityZone.h>
#include <IO/WriteHelpers.h>
#include <Common/Exception.h>
#include <Common/HiddenSecret.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Common/RemoteHostFilter.h>
#include <Common/StringUtils.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/re2.h>
#include <base/EnumReflection.h>

#include <Poco/URI.h>
#include <boost/algorithm/string/predicate.hpp>
#include <boost/algorithm/string/replace.hpp>
#include <fmt/ranges.h>

#include <algorithm>
#include <charconv>
#include <cmath>
#include <limits>
#include <map>
#include <unordered_map>
#include <unordered_set>

namespace DB
{

namespace KafkaSetting
{
    extern const KafkaSettingsString kafka_security_protocol;
    extern const KafkaSettingsString kafka_sasl_mechanism;
    extern const KafkaSettingsString kafka_sasl_username;
    extern const KafkaSettingsSecretString kafka_sasl_password;
    extern const KafkaSettingsString kafka_compression_codec;
    extern const KafkaSettingsInt64 kafka_compression_level;
    extern const KafkaSettingsString kafka_autodetect_client_rack;
    extern const KafkaSettingsString kafka_aws_region;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

enum class ClientRole : UInt8
{
    Consumer,
    Producer,
};

std::string_view clientRoleName(ClientRole role)
{
    return role == ClientRole::Consumer ? "Consumer" : "Producer";
}

/// The clients a property is for: the `C/P` column of `CONFIGURATION.md` of librdkafka.
enum class PropertyScope : UInt8
{
    Any,
    Consumer,
    Producer,
};

enum class PropertyType : UInt8
{
    String,
    Boolean,
    Integer,
    Float,
    /// One of the values of `PropertyInfo::values`.
    Enum,
    /// A list of the values of `PropertyInfo::values`.
    Flags,
    /// A property of the Java client that librdkafka knew only to refuse it. `PropertyInfo::values` is the explanation.
    Invalid,
};

enum class PropertyUse : UInt8
{
    /// The configuration of the client depends on the property: it is mapped to an option of the client,
    /// or the client cannot do what some of its values ask for, and these values are refused.
    Mapped,
    /// The property tunes a mechanism of librdkafka that the client does not have, such as its queues,
    /// threads and sockets. The value is checked, and then it is not used.
    Ignored,
};

struct PropertyInfo
{
    std::string_view name;
    PropertyScope scope;
    PropertyType type;
    PropertyUse use;
    /// The range of a number.
    Int64 min = 0;
    Int64 max = 0;
    /// Separated by commas.
    std::string_view values = {};
    /// A property of a topic, not of a client: librdkafka accepted it also with the `topic.` prefix.
    bool topic_scope = false;
};

/// Every property that librdkafka accepted by its name: the ones of `CONFIGURATION.md` and the hidden
/// ones of `rd_kafka_properties` in `rdkafka_conf.c`, with the types, the ranges and the values from there.
/// A configuration that worked with librdkafka has to work in the same way or to fail with an explanation,
/// so a name that is not here is an error, as it was, and a name that is here is never skipped silently.
///
/// What is not here:
/// - the properties that could be set only with a function of the library, such as the callbacks;
/// - the properties with `_` in the name, except `log_level`: `_` in a name of the configuration is `.`;
/// - the `test.*` properties, which are refused before this table is consulted.
///
/// The properties of a topic that have the name of a property of a client are here with the `topic.`
/// prefix: librdkafka looked a name up among the properties of a client first, so the property of
/// a topic could be reached only with the prefix.
constexpr PropertyInfo property_table[] = {
    {"builtin.features", PropertyScope::Any, PropertyType::String, PropertyUse::Ignored},
    {"client.id", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"metadata.broker.list", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"message.max.bytes", PropertyScope::Any, PropertyType::Integer, PropertyUse::Mapped, 1000, 1000000000},
    {"message.copy.max.bytes", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 0, 1000000000},
    {"receive.message.max.bytes", PropertyScope::Any, PropertyType::Integer, PropertyUse::Mapped, 1000, 2147483647},
    {"max.in.flight.requests.per.connection", PropertyScope::Any, PropertyType::Integer, PropertyUse::Mapped, 1, 1000000},
    {"metadata.recovery.strategy", PropertyScope::Any, PropertyType::Enum, PropertyUse::Mapped, 0, 0, "none,rebootstrap"},
    {"metadata.recovery.rebootstrap.trigger.ms", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 0, 2147483647},
    {"topic.metadata.refresh.interval.ms", PropertyScope::Any, PropertyType::Integer, PropertyUse::Mapped, -1, 3600000},
    {"metadata.max.age.ms", PropertyScope::Any, PropertyType::Integer, PropertyUse::Mapped, 1, 86400000},
    {"topic.metadata.refresh.fast.interval.ms", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 1, 60000},
    {"topic.metadata.refresh.fast.cnt", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 0, 1000},
    {"topic.metadata.refresh.sparse", PropertyScope::Any, PropertyType::Boolean, PropertyUse::Ignored},
    {"topic.metadata.propagation.max.ms", PropertyScope::Any, PropertyType::Integer, PropertyUse::Mapped, 0, 3600000},
    {"topic.blacklist", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"debug", PropertyScope::Any, PropertyType::Flags, PropertyUse::Ignored, 0, 0, "generic,broker,topic,metadata,feature,queue,msg,protocol,cgrp,security,fetch,interceptor,plugin,consumer,admin,eos,mock,assignor,conf,telemetry,all"},
    {"socket.timeout.ms", PropertyScope::Any, PropertyType::Integer, PropertyUse::Mapped, 10, 300000},
    {"socket.blocking.max.ms", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 1, 60000},
    {"socket.send.buffer.bytes", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 0, 100000000},
    {"socket.receive.buffer.bytes", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 0, 100000000},
    {"socket.keepalive.enable", PropertyScope::Any, PropertyType::Boolean, PropertyUse::Ignored},
    {"socket.nagle.disable", PropertyScope::Any, PropertyType::Boolean, PropertyUse::Ignored},
    {"socket.max.fails", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 0, 1000000},
    {"broker.address.ttl", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 0, 86400000},
    {"broker.address.family", PropertyScope::Any, PropertyType::Enum, PropertyUse::Ignored, 0, 0, "any,v4,v6"},
    {"socket.connection.setup.timeout.ms", PropertyScope::Any, PropertyType::Integer, PropertyUse::Mapped, 1000, 2147483647},
    {"connections.max.idle.ms", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 0, 2147483647},
    {"reconnect.backoff.jitter.ms", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 0, 3600000},
    {"reconnect.backoff.ms", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 0, 3600000},
    {"reconnect.backoff.max.ms", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 0, 3600000},
    {"statistics.interval.ms", PropertyScope::Any, PropertyType::Integer, PropertyUse::Mapped, 0, 86400000},
    {"log_level", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 0, 7},
    {"log.queue", PropertyScope::Any, PropertyType::Boolean, PropertyUse::Ignored},
    {"log.thread.name", PropertyScope::Any, PropertyType::Boolean, PropertyUse::Ignored},
    {"enable.random.seed", PropertyScope::Any, PropertyType::Boolean, PropertyUse::Ignored},
    {"log.connection.close", PropertyScope::Any, PropertyType::Boolean, PropertyUse::Ignored},
    {"internal.termination.signal", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 0, 128},
    {"api.version.request", PropertyScope::Any, PropertyType::Boolean, PropertyUse::Ignored},
    {"api.version.request.timeout.ms", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 1, 300000},
    {"api.version.fallback.ms", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 0, 604800000},
    {"broker.version.fallback", PropertyScope::Any, PropertyType::String, PropertyUse::Ignored},
    {"allow.auto.create.topics", PropertyScope::Any, PropertyType::Boolean, PropertyUse::Mapped},
    {"security.protocol", PropertyScope::Any, PropertyType::Enum, PropertyUse::Mapped, 0, 0, "plaintext,ssl,sasl_plaintext,sasl_ssl"},
    {"ssl.cipher.suites", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"ssl.curves.list", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"ssl.sigalgs.list", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"ssl.key.location", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"ssl.key.password", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"ssl.key.pem", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"ssl.certificate.location", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"ssl.certificate.pem", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"ssl.ca.location", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"https.ca.location", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"https.ca.pem", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"ssl.ca.pem", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"ssl.ca.certificate.stores", PropertyScope::Any, PropertyType::String, PropertyUse::Ignored},
    {"ssl.crl.location", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"ssl.keystore.location", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"ssl.keystore.password", PropertyScope::Any, PropertyType::String, PropertyUse::Ignored},
    {"ssl.providers", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"ssl.engine.location", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"ssl.engine.id", PropertyScope::Any, PropertyType::String, PropertyUse::Ignored},
    {"enable.ssl.certificate.verification", PropertyScope::Any, PropertyType::Boolean, PropertyUse::Mapped},
    {"ssl.endpoint.identification.algorithm", PropertyScope::Any, PropertyType::Enum, PropertyUse::Mapped, 0, 0, "none,https"},
    {"sasl.mechanisms", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"sasl.kerberos.service.name", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"sasl.kerberos.principal", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"sasl.kerberos.kinit.cmd", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"sasl.kerberos.keytab", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"sasl.kerberos.min.time.before.relogin", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 0, 86400000},
    {"sasl.username", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"sasl.password", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"sasl.oauthbearer.config", PropertyScope::Any, PropertyType::String, PropertyUse::Ignored},
    {"enable.sasl.oauthbearer.unsecure.jwt", PropertyScope::Any, PropertyType::Boolean, PropertyUse::Mapped},
    {"sasl.oauthbearer.method", PropertyScope::Any, PropertyType::Enum, PropertyUse::Mapped, 0, 0, "default,oidc"},
    {"sasl.oauthbearer.client.id", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"sasl.oauthbearer.client.secret", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"sasl.oauthbearer.scope", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"sasl.oauthbearer.extensions", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"sasl.oauthbearer.token.endpoint.url", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"sasl.oauthbearer.sub.claim.name", PropertyScope::Any, PropertyType::String, PropertyUse::Ignored},
    {"sasl.oauthbearer.grant.type", PropertyScope::Any, PropertyType::Enum, PropertyUse::Mapped, 0, 0, "client_credentials,urn:ietf:params:oauth:grant-type:jwt-bearer"},
    {"sasl.oauthbearer.assertion.algorithm", PropertyScope::Any, PropertyType::Enum, PropertyUse::Ignored, 0, 0, "RS256,ES256"},
    {"sasl.oauthbearer.assertion.private.key.file", PropertyScope::Any, PropertyType::String, PropertyUse::Ignored},
    {"sasl.oauthbearer.assertion.private.key.passphrase", PropertyScope::Any, PropertyType::String, PropertyUse::Ignored},
    {"sasl.oauthbearer.assertion.private.key.pem", PropertyScope::Any, PropertyType::String, PropertyUse::Ignored},
    {"sasl.oauthbearer.assertion.file", PropertyScope::Any, PropertyType::String, PropertyUse::Ignored},
    {"sasl.oauthbearer.assertion.claim.aud", PropertyScope::Any, PropertyType::String, PropertyUse::Ignored},
    {"sasl.oauthbearer.assertion.claim.exp.seconds", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 1, 2147483647},
    {"sasl.oauthbearer.assertion.claim.iss", PropertyScope::Any, PropertyType::String, PropertyUse::Ignored},
    {"sasl.oauthbearer.assertion.claim.jti.include", PropertyScope::Any, PropertyType::Boolean, PropertyUse::Ignored},
    {"sasl.oauthbearer.assertion.claim.nbf.seconds", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 0, 2147483647},
    {"sasl.oauthbearer.assertion.claim.sub", PropertyScope::Any, PropertyType::String, PropertyUse::Ignored},
    {"sasl.oauthbearer.assertion.jwt.template.file", PropertyScope::Any, PropertyType::String, PropertyUse::Ignored},
    {"sasl.oauthbearer.metadata.authentication.type", PropertyScope::Any, PropertyType::Enum, PropertyUse::Mapped, 0, 0, "none,azure_imds,aws_iam"},
    {"plugin.library.paths", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"group.id", PropertyScope::Consumer, PropertyType::String, PropertyUse::Mapped},
    {"group.instance.id", PropertyScope::Consumer, PropertyType::String, PropertyUse::Mapped},
    {"partition.assignment.strategy", PropertyScope::Consumer, PropertyType::String, PropertyUse::Mapped},
    {"session.timeout.ms", PropertyScope::Consumer, PropertyType::Integer, PropertyUse::Mapped, 1, 3600000},
    {"heartbeat.interval.ms", PropertyScope::Consumer, PropertyType::Integer, PropertyUse::Mapped, 1, 3600000},
    {"group.protocol.type", PropertyScope::Consumer, PropertyType::String, PropertyUse::Mapped},
    {"group.protocol", PropertyScope::Consumer, PropertyType::Enum, PropertyUse::Mapped, 0, 0, "classic,consumer"},
    {"group.remote.assignor", PropertyScope::Consumer, PropertyType::String, PropertyUse::Ignored},
    {"coordinator.query.interval.ms", PropertyScope::Consumer, PropertyType::Integer, PropertyUse::Ignored, 1, 3600000},
    {"max.poll.interval.ms", PropertyScope::Consumer, PropertyType::Integer, PropertyUse::Mapped, 1, 86400000},
    {"enable.auto.commit", PropertyScope::Consumer, PropertyType::Boolean, PropertyUse::Mapped},
    {"auto.commit.interval.ms", PropertyScope::Consumer, PropertyType::Integer, PropertyUse::Ignored, 0, 86400000},
    {"enable.auto.offset.store", PropertyScope::Consumer, PropertyType::Boolean, PropertyUse::Mapped},
    {"queued.min.messages", PropertyScope::Consumer, PropertyType::Integer, PropertyUse::Ignored, 1, 10000000},
    {"queued.max.messages.kbytes", PropertyScope::Consumer, PropertyType::Integer, PropertyUse::Mapped, 1, 2097151},
    {"fetch.wait.max.ms", PropertyScope::Consumer, PropertyType::Integer, PropertyUse::Mapped, 0, 300000},
    {"fetch.queue.backoff.ms", PropertyScope::Consumer, PropertyType::Integer, PropertyUse::Ignored, 0, 300000},
    {"fetch.message.max.bytes", PropertyScope::Consumer, PropertyType::Integer, PropertyUse::Mapped, 1, 1000000000},
    {"fetch.max.bytes", PropertyScope::Consumer, PropertyType::Integer, PropertyUse::Mapped, 0, 2147483135},
    {"fetch.min.bytes", PropertyScope::Consumer, PropertyType::Integer, PropertyUse::Mapped, 0, 2147483647},
    {"fetch.error.backoff.ms", PropertyScope::Consumer, PropertyType::Integer, PropertyUse::Ignored, 0, 300000},
    {"offset.store.method", PropertyScope::Consumer, PropertyType::Enum, PropertyUse::Mapped, 0, 0, "none,file,broker"},
    {"isolation.level", PropertyScope::Consumer, PropertyType::Enum, PropertyUse::Mapped, 0, 0, "read_uncommitted,read_committed"},
    {"enable.partition.eof", PropertyScope::Consumer, PropertyType::Boolean, PropertyUse::Mapped},
    {"check.crcs", PropertyScope::Consumer, PropertyType::Boolean, PropertyUse::Ignored},
    {"client.rack", PropertyScope::Any, PropertyType::String, PropertyUse::Mapped},
    {"max.poll.records", PropertyScope::Consumer, PropertyType::Integer, PropertyUse::Ignored, 1, 2147483647},
    {"share.acknowledgement.mode", PropertyScope::Consumer, PropertyType::String, PropertyUse::Ignored},
    {"transactional.id", PropertyScope::Producer, PropertyType::String, PropertyUse::Mapped},
    {"transaction.timeout.ms", PropertyScope::Producer, PropertyType::Integer, PropertyUse::Ignored, 1000, 2147483647},
    {"enable.idempotence", PropertyScope::Producer, PropertyType::Boolean, PropertyUse::Mapped},
    {"enable.gapless.guarantee", PropertyScope::Producer, PropertyType::Boolean, PropertyUse::Mapped},
    {"queue.buffering.max.messages", PropertyScope::Producer, PropertyType::Integer, PropertyUse::Ignored, 0, 2147483647},
    {"queue.buffering.max.kbytes", PropertyScope::Producer, PropertyType::Integer, PropertyUse::Ignored, 1, 2147483647},
    {"queue.buffering.max.ms", PropertyScope::Producer, PropertyType::Float, PropertyUse::Mapped, 0, 900000},
    {"message.send.max.retries", PropertyScope::Producer, PropertyType::Integer, PropertyUse::Mapped, 0, 2147483647},
    {"retry.backoff.ms", PropertyScope::Any, PropertyType::Integer, PropertyUse::Mapped, 1, 300000},
    {"retry.backoff.max.ms", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 1, 300000},
    {"queue.buffering.backpressure.threshold", PropertyScope::Producer, PropertyType::Integer, PropertyUse::Ignored, 1, 1000000},
    {"compression.codec", PropertyScope::Producer, PropertyType::Enum, PropertyUse::Mapped, 0, 0, "none,gzip,snappy,lz4,zstd"},
    {"batch.num.messages", PropertyScope::Producer, PropertyType::Integer, PropertyUse::Mapped, 1, 1000000},
    {"batch.size", PropertyScope::Producer, PropertyType::Integer, PropertyUse::Mapped, 1, 2147483647},
    {"delivery.report.only.error", PropertyScope::Producer, PropertyType::Boolean, PropertyUse::Ignored},
    {"sticky.partitioning.linger.ms", PropertyScope::Producer, PropertyType::Integer, PropertyUse::Ignored, 0, 900000},
    {"client.dns.lookup", PropertyScope::Any, PropertyType::Enum, PropertyUse::Ignored, 0, 0, "use_all_dns_ips,resolve_canonical_bootstrap_servers_only"},
    {"enable.metrics.push", PropertyScope::Any, PropertyType::Boolean, PropertyUse::Ignored},
    {"request.required.acks", PropertyScope::Producer, PropertyType::Integer, PropertyUse::Mapped, -1, 1000, {}, true},
    {"request.timeout.ms", PropertyScope::Producer, PropertyType::Integer, PropertyUse::Mapped, 1, 900000, {}, true},
    {"message.timeout.ms", PropertyScope::Producer, PropertyType::Integer, PropertyUse::Mapped, 0, 2147483647, {}, true},
    {"queuing.strategy", PropertyScope::Producer, PropertyType::Enum, PropertyUse::Ignored, 0, 0, "fifo,lifo", true},
    {"produce.offset.report", PropertyScope::Producer, PropertyType::Boolean, PropertyUse::Ignored, 0, 0, {}, true},
    {"partitioner", PropertyScope::Producer, PropertyType::String, PropertyUse::Mapped, 0, 0, {}, true},
    {"topic.compression.codec", PropertyScope::Producer, PropertyType::Enum, PropertyUse::Mapped, 0, 0, "none,gzip,snappy,lz4,zstd,inherit"},
    {"compression.level", PropertyScope::Producer, PropertyType::Integer, PropertyUse::Mapped, -1, 12, {}, true},
    {"auto.commit.enable", PropertyScope::Consumer, PropertyType::Boolean, PropertyUse::Ignored, 0, 0, {}, true},
    {"topic.auto.commit.interval.ms", PropertyScope::Consumer, PropertyType::Integer, PropertyUse::Ignored, 10, 86400000},
    {"auto.offset.reset", PropertyScope::Consumer, PropertyType::Enum, PropertyUse::Mapped, 0, 0, "smallest,earliest,beginning,largest,latest,end,error", true},
    {"offset.store.path", PropertyScope::Consumer, PropertyType::String, PropertyUse::Ignored, 0, 0, {}, true},
    {"offset.store.sync.interval.ms", PropertyScope::Consumer, PropertyType::Integer, PropertyUse::Ignored, -1, 86400000, {}, true},
    {"topic.offset.store.method", PropertyScope::Consumer, PropertyType::Enum, PropertyUse::Mapped, 0, 0, "file,broker"},
    {"consume.callback.max.messages", PropertyScope::Consumer, PropertyType::Integer, PropertyUse::Ignored, 0, 1000000, {}, true},
    {"client.software.name", PropertyScope::Any, PropertyType::String, PropertyUse::Ignored},
    {"client.software.version", PropertyScope::Any, PropertyType::String, PropertyUse::Ignored},
    {"metadata.request.timeout.ms", PropertyScope::Any, PropertyType::Integer, PropertyUse::Ignored, 10, 900000},
    {"enable.sparse.connections", PropertyScope::Any, PropertyType::Boolean, PropertyUse::Ignored},
    {"ssl.truststore.location", PropertyScope::Any, PropertyType::Invalid, PropertyUse::Mapped, 0, 0,
        "Java TrustStores are not supported, use `ssl.ca.location` and a file with the certificates instead"},
    {"sasl.jaas.config", PropertyScope::Any, PropertyType::Invalid, PropertyUse::Mapped, 0, 0,
        "Java JAAS configuration is not supported, use `sasl.mechanism`, `sasl.username` and `sasl.password` instead"},
};

/// The other names of the properties.
constexpr std::pair<std::string_view, std::string_view> property_aliases[] = {
    {"acks", "request.required.acks"},
    {"bootstrap.servers", "metadata.broker.list"},
    {"compression.type", "compression.codec"},
    {"delivery.timeout.ms", "message.timeout.ms"},
    {"linger.ms", "queue.buffering.max.ms"},
    {"max.in.flight", "max.in.flight.requests.per.connection"},
    {"max.partition.fetch.bytes", "fetch.message.max.bytes"},
    {"retries", "message.send.max.retries"},
    {"sasl.mechanism", "sasl.mechanisms"},
    {"sasl.oauthbearer.client.credentials.client.id", "sasl.oauthbearer.client.id"},
    {"sasl.oauthbearer.client.credentials.client.secret", "sasl.oauthbearer.client.secret"},
    {"topic.compression.type", "topic.compression.codec"},
    {"topic.enable.auto.commit", "auto.commit.enable"},
};

const PropertyInfo * findCanonicalProperty(std::string_view name)
{
    static const std::unordered_map<std::string_view, const PropertyInfo *> index = []
    {
        std::unordered_map<std::string_view, const PropertyInfo *> res;
        for (const auto & info : property_table)
        {
            const bool inserted = res.emplace(info.name, &info).second;
            chassert(inserted);
        }
        return res;
    }();

    const auto it = index.find(name);
    return it == index.end() ? nullptr : it->second;
}

std::string_view resolvePropertyAlias(std::string_view name)
{
    for (const auto & [alias, canonical] : property_aliases)
        if (name == alias)
            return canonical;
    return name;
}

/// Finds a property by a name as it is written in the configuration.
/// librdkafka looked the name up among the properties of a client, and if it was not there,
/// among the properties of a topic, where the name can have the `topic.` prefix.
const PropertyInfo * findProperty(std::string_view name)
{
    if (const auto * info = findCanonicalProperty(resolvePropertyAlias(name)))
        return info;

    static constexpr std::string_view topic_prefix = "topic.";
    if (name.starts_with(topic_prefix))
    {
        name.remove_prefix(topic_prefix.size());
        if (const auto * info = findCanonicalProperty(resolvePropertyAlias(name)); info && info->topic_scope)
            return info;
    }
    return nullptr;
}

/// The items of a list separated by commas, without the whitespace around them and without the empty ones.
std::vector<std::string_view> splitList(std::string_view list)
{
    std::vector<std::string_view> res;
    while (true)
    {
        const auto comma = list.find(',');
        if (const auto item = trimWhitespace(list.substr(0, comma)); !item.empty())
            res.push_back(item);
        if (comma == std::string_view::npos)
            break;
        list.remove_prefix(comma + 1);
    }
    return res;
}

/// The regular expressions of `topic.blacklist`. They are separated by commas, and a comma that is
/// a part of an expression is written twice, as in librdkafka.
std::vector<String> parseExcludedTopics(std::string_view list)
{
    std::vector<String> res;
    String current;
    auto finish = [&]
    {
        const auto pattern = trimWhitespace(current);
        if (!pattern.empty())
        {
            const re2::RE2 expression(pattern, re2::RE2::Quiet);
            if (!expression.ok())
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Invalid regular expression `{}` in Kafka property `topic.blacklist`: {}",
                    pattern,
                    expression.error());
            res.emplace_back(pattern);
        }
        current.clear();
    };

    for (size_t i = 0; i < list.size(); ++i)
    {
        if (list[i] != ',')
            current += list[i];
        else if (i + 1 < list.size() && list[i + 1] == ',')
        {
            current += ',';
            ++i;
        }
        else
            finish();
    }
    finish();
    return res;
}

bool tryParseDecimal(std::string_view text, Int64 & res)
{
    if (text.starts_with('+'))
    {
        text.remove_prefix(1);
        if (text.starts_with('-'))
            return false;
    }

    /// librdkafka read a number with `strtol` with the base 0: `010` was 8 and `0x10` was 16.
    /// Such a number is refused instead of being read as another one.
    const std::string_view digits = text.starts_with('-') ? text.substr(1) : text;
    if (digits.empty() || (digits.size() > 1 && digits.front() == '0'))
        return false;

    const char * begin = text.data();
    const char * end = begin + text.size();
    const auto [pos, error] = std::from_chars(begin, end, res);
    return error == std::errc() && pos == end;
}

/// Checks a value in the way librdkafka did when the property was set, and returns it in the form
/// librdkafka printed it in. The properties of the type `String` are not checked here, so a value
/// that is printed in a message of an exception is never a secret.
String normalizePropertyValue(const PropertyInfo & info, const String & raw_value)
{
    if (info.type == PropertyType::String)
        return raw_value;

    const std::string_view value = trimWhitespace(raw_value);
    switch (info.type)
    {
        case PropertyType::Boolean:
        {
            if (boost::iequals(value, "true") || boost::iequals(value, "t") || value == "1")
                return "true";
            if (boost::iequals(value, "false") || boost::iequals(value, "f") || value == "0")
                return "false";
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Kafka property `{}` must be `true` or `false`, got `{}`", info.name, value);
        }
        case PropertyType::Integer:
        {
            /// The only number that has a name.
            if (info.name == "request.required.acks" && boost::iequals(value, "all"))
                return "-1";

            Int64 parsed = 0;
            if (!tryParseDecimal(value, parsed) || parsed < info.min || parsed > info.max)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Kafka property `{}` must be an integer between {} and {}, got `{}`",
                    info.name,
                    info.min,
                    info.max,
                    value);
            return toString(parsed);
        }
        case PropertyType::Float:
        {
            Float64 parsed = 0;
            if (!tryParse(parsed, value.data(), value.size()) || !std::isfinite(parsed)
                || parsed < static_cast<Float64>(info.min) || parsed > static_cast<Float64>(info.max))
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Kafka property `{}` must be a number between {} and {}, got `{}`",
                    info.name,
                    info.min,
                    info.max,
                    value);
            return String(value);
        }
        case PropertyType::Enum:
        {
            for (const auto allowed : splitList(info.values))
                if (boost::iequals(value, allowed))
                    return String(allowed);
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Kafka property `{}` must be one of `{}`, got `{}`", info.name, info.values, value);
        }
        case PropertyType::Flags:
        {
            /// `-` before a flag removes it. The flags are printed in the order of their definition.
            const auto all_flags = splitList(info.values);
            std::vector<bool> enabled(all_flags.size());
            for (auto item : splitList(value))
            {
                bool enable = true;
                if (item.starts_with('+') || item.starts_with('-'))
                {
                    enable = item.front() == '+';
                    item = trimWhitespace(item.substr(1));
                }
                const auto it = std::ranges::find_if(all_flags, [&](std::string_view flag) { return boost::iequals(item, flag); });
                if (it == all_flags.end())
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS, "Kafka property `{}` must be a list of `{}`, got `{}`", info.name, info.values, value);
                enabled[static_cast<size_t>(it - all_flags.begin())] = enable;
            }

            String res;
            for (size_t i = 0; i < all_flags.size(); ++i)
            {
                if (!enabled[i])
                    continue;
                if (!res.empty())
                    res += ',';
                res += all_flags[i];
            }
            return res;
        }
        case PropertyType::String:
        case PropertyType::Invalid:
            break;
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Kafka property `{}` has a type without values", info.name);
}

/// The properties of one client, under their canonical names: a property set under an alias or
/// with the `topic.` prefix and the same property set under its own name are one property, and
/// the value that is set last wins, as in librdkafka.
class KafkaProperties
{
public:
    void set(const String & name, const String & value)
    {
        const auto * info = findProperty(name);
        if (!info)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown Kafka property `{}`", name);
        if (info->type == PropertyType::Invalid)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Kafka property `{}` is not supported: {}", info->name, info->values);

        /// An empty value resets a property to its default, as in librdkafka.
        String normalized = value.empty() ? String{} : normalizePropertyValue(*info, value);
        if (normalized.empty())
            values.erase(info->name);
        else
            values.insert_or_assign(info->name, std::move(normalized));
    }

    [[nodiscard]] bool has(std::string_view name) const { return tryGet(name) != nullptr; }

    [[nodiscard]] const String * tryGet(std::string_view name) const
    {
        chassert(findCanonicalProperty(name));
        const auto it = values.find(name);
        return it == values.end() ? nullptr : &it->second;
    }

    [[nodiscard]] String getString(std::string_view name, std::string_view default_value = {}) const
    {
        const auto * value = tryGet(name);
        return value ? *value : String(default_value);
    }

    [[nodiscard]] Int64 getInt(std::string_view name, Int64 default_value) const
    {
        const auto * value = tryGet(name);
        return value ? parse<Int64>(*value) : default_value;
    }

    [[nodiscard]] bool getBool(std::string_view name, bool default_value) const
    {
        const auto * value = tryGet(name);
        return value ? *value == "true" : default_value;
    }

    /// In the order of the names, so the log is the same every time.
    [[nodiscard]] const std::map<std::string_view, String> & getAll() const { return values; }

private:
    /// The names are the ones of `property_table`.
    std::map<std::string_view, String> values;
};

/// The name of a property is the name of an element of the configuration, and it is printed in logs
/// and in messages of exceptions as a line of text.
void checkKafkaPropertyName(const String & key)
{
    if (key.contains('\0'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Kafka property name {} contains a null character", backQuote(key));
}

String normalizeKafkaPropertyName(const String & key)
{
    return (key == "log_level") ? key : boost::replace_all_copy(key, "_", ".");
}

String toKafkaPropertyName(const String & key)
{
    checkKafkaPropertyName(key);
    const String name = normalizeKafkaPropertyName(key);
    /// The `test.*` properties of librdkafka started a mock cluster inside the server.
    if (name.starts_with("test."))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Kafka property {} is not allowed", name);
    return name;
}

/// Rejects the values of the allowed properties that are valid but that are not safe to use from SQL.
void checkSQLKafkaPropertyValue(const String & name, const String & value)
{
    if (name != "sasl.oauthbearer.token.endpoint.url")
        return;

    /// An empty value resets the property.
    if (value.empty())
        return;

    /// The server sends the token request to this URL, so the host is checked in the same way as the brokers.
    Poco::URI uri;
    try
    {
        if (!value.contains('\0'))
            uri = Poco::URI(value);
    }
    catch (const Poco::SyntaxException &) // NOLINT(bugprone-empty-catch)
    {
        /// `uri` stays empty, and the check of the scheme rejects it.
    }

    /// The value is not printed: a URL can carry credentials.
    if (uri.getScheme() != "http" && uri.getScheme() != "https")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Kafka property `{}` must be an HTTP or HTTPS URL", name);

    Context::getGlobalContextInstance()->getRemoteHostFilter().checkURL(uri);
}

/// Only properties reviewed for use without access to server-local resources may be set from SQL.
/// The name is matched as it is written, including any `topic.` prefix.
///
/// The list has every property of `property_table`, under all its names, with the `topic.` spelling of
/// the topic properties. A harmless property is not left out, even if it is deprecated or has no effect
/// in ClickHouse: a named collection that sets it must continue to work.
/// The Java properties `ssl.truststore.location` and `sasl.jaas.config` are in the list too: they are
/// refused when the configuration of a client is loaded, with an explanation of what to use instead.
/// The exceptions are:
/// - the paths of files, libraries and commands: `ssl.key.location`, `ssl.certificate.location`, `ssl.ca.location`,
///   `ssl.crl.location`, `ssl.keystore.location`, `https.ca.location`, `ssl.engine.location`, `ssl.providers`,
///   `plugin.library.paths`, `sasl.kerberos.keytab`, `sasl.kerberos.kinit.cmd`, `sasl.oauthbearer.assertion.file`,
///   `sasl.oauthbearer.assertion.private.key.file`, `sasl.oauthbearer.assertion.jwt.template.file`,
///   `offset.store.path`, and `offset.store.method`, which selected the offset store in a local file
///   (`ssl.engine.id` is in the list: it had a meaning only together with `ssl.engine.location`);
/// - `sasl.oauthbearer.metadata.authentication.type`, which asked to send the token of the cloud instance
///   of the server to a broker chosen in SQL;
/// - `internal.termination.signal` and `log.queue`, which changed the state of the whole process in librdkafka;
/// - the `test.*` properties.
/// When a property is added to `property_table`, review it and add it here if it is not of these kinds.
void checkSQLKafkaProperty(const String & name, const String & value)
{
    static constexpr std::string_view allowed_properties[] = {
        "acks",
        "allow.auto.create.topics",
        "api.version.fallback.ms",
        "api.version.request",
        "api.version.request.timeout.ms",
        "auto.commit.enable",
        "auto.commit.interval.ms",
        "auto.offset.reset",
        "batch.num.messages",
        "batch.size",
        "bootstrap.servers",
        "broker.address.family",
        "broker.address.ttl",
        "broker.version.fallback",
        "builtin.features",
        "check.crcs",
        "client.dns.lookup",
        "client.id",
        "client.rack",
        "client.software.name",
        "client.software.version",
        "compression.codec",
        "compression.level",
        "compression.type",
        "connections.max.idle.ms",
        "consume.callback.max.messages",
        "coordinator.query.interval.ms",
        "debug",
        "delivery.report.only.error",
        "delivery.timeout.ms",
        "enable.auto.commit",
        "enable.auto.offset.store",
        "enable.gapless.guarantee",
        "enable.idempotence",
        "enable.metrics.push",
        "enable.partition.eof",
        "enable.random.seed",
        "enable.sasl.oauthbearer.unsecure.jwt",
        "enable.sparse.connections",
        "enable.ssl.certificate.verification",
        "fetch.error.backoff.ms",
        "fetch.max.bytes",
        "fetch.message.max.bytes",
        "fetch.min.bytes",
        "fetch.queue.backoff.ms",
        "fetch.wait.max.ms",
        "group.id",
        "group.instance.id",
        "group.protocol",
        "group.protocol.type",
        "group.remote.assignor",
        "heartbeat.interval.ms",
        "https.ca.pem",
        "isolation.level",
        "linger.ms",
        "log.connection.close",
        "log.thread.name",
        "log_level",
        "max.in.flight",
        "max.in.flight.requests.per.connection",
        "max.partition.fetch.bytes",
        "max.poll.interval.ms",
        "max.poll.records",
        "message.copy.max.bytes",
        "message.max.bytes",
        "message.send.max.retries",
        "message.timeout.ms",
        "metadata.broker.list",
        "metadata.max.age.ms",
        "metadata.recovery.rebootstrap.trigger.ms",
        "metadata.recovery.strategy",
        "metadata.request.timeout.ms",
        "offset.store.sync.interval.ms",
        "partition.assignment.strategy",
        "partitioner",
        "produce.offset.report",
        "queue.buffering.backpressure.threshold",
        "queue.buffering.max.kbytes",
        "queue.buffering.max.messages",
        "queue.buffering.max.ms",
        "queued.max.messages.kbytes",
        "queued.min.messages",
        "queuing.strategy",
        "receive.message.max.bytes",
        "reconnect.backoff.jitter.ms",
        "reconnect.backoff.max.ms",
        "reconnect.backoff.ms",
        "request.required.acks",
        "request.timeout.ms",
        "retries",
        "retry.backoff.max.ms",
        "retry.backoff.ms",
        "sasl.jaas.config",
        "sasl.kerberos.min.time.before.relogin",
        "sasl.kerberos.principal",
        "sasl.kerberos.service.name",
        "sasl.mechanism",
        "sasl.mechanisms",
        "sasl.oauthbearer.assertion.algorithm",
        "sasl.oauthbearer.assertion.claim.aud",
        "sasl.oauthbearer.assertion.claim.exp.seconds",
        "sasl.oauthbearer.assertion.claim.iss",
        "sasl.oauthbearer.assertion.claim.jti.include",
        "sasl.oauthbearer.assertion.claim.nbf.seconds",
        "sasl.oauthbearer.assertion.claim.sub",
        "sasl.oauthbearer.assertion.private.key.passphrase",
        "sasl.oauthbearer.assertion.private.key.pem",
        "sasl.oauthbearer.client.credentials.client.id",
        "sasl.oauthbearer.client.credentials.client.secret",
        "sasl.oauthbearer.client.id",
        "sasl.oauthbearer.client.secret",
        "sasl.oauthbearer.config",
        "sasl.oauthbearer.extensions",
        "sasl.oauthbearer.grant.type",
        "sasl.oauthbearer.method",
        "sasl.oauthbearer.scope",
        "sasl.oauthbearer.sub.claim.name",
        "sasl.oauthbearer.token.endpoint.url",
        "sasl.password",
        "sasl.username",
        "security.protocol",
        "session.timeout.ms",
        "share.acknowledgement.mode",
        "socket.blocking.max.ms",
        "socket.connection.setup.timeout.ms",
        "socket.keepalive.enable",
        "socket.max.fails",
        "socket.nagle.disable",
        "socket.receive.buffer.bytes",
        "socket.send.buffer.bytes",
        "socket.timeout.ms",
        "ssl.ca.certificate.stores",
        "ssl.ca.pem",
        "ssl.certificate.pem",
        "ssl.cipher.suites",
        "ssl.curves.list",
        "ssl.endpoint.identification.algorithm",
        "ssl.engine.id",
        "ssl.key.password",
        "ssl.key.pem",
        "ssl.keystore.password",
        "ssl.sigalgs.list",
        "ssl.truststore.location",
        "statistics.interval.ms",
        "sticky.partitioning.linger.ms",
        "topic.acks",
        "topic.auto.commit.enable",
        "topic.auto.commit.interval.ms",
        "topic.auto.offset.reset",
        "topic.blacklist",
        "topic.compression.codec",
        "topic.compression.level",
        "topic.compression.type",
        "topic.consume.callback.max.messages",
        "topic.delivery.timeout.ms",
        "topic.enable.auto.commit",
        "topic.message.timeout.ms",
        "topic.metadata.propagation.max.ms",
        "topic.metadata.refresh.fast.cnt",
        "topic.metadata.refresh.fast.interval.ms",
        "topic.metadata.refresh.interval.ms",
        "topic.metadata.refresh.sparse",
        "topic.offset.store.sync.interval.ms",
        "topic.partitioner",
        "topic.produce.offset.report",
        "topic.queuing.strategy",
        "topic.request.required.acks",
        "topic.request.timeout.ms",
        "transaction.timeout.ms",
        "transactional.id",
    };
    static_assert(std::ranges::is_sorted(allowed_properties));
    if (std::ranges::binary_search(allowed_properties, std::string_view(name)))
    {
        checkSQLKafkaPropertyValue(name, value);
        return;
    }

    /// `probe` is not a path: it asks for the standard locations of the CA certificates.
    if (value == "probe" && (name == "ssl.ca.location" || name == "https.ca.location"))
        return;

    static constexpr std::pair<std::string_view, std::string_view> pem_alternatives[] = {
        {"ssl.key.location", "ssl.key.pem"},
        {"ssl.certificate.location", "ssl.certificate.pem"},
        {"ssl.ca.location", "ssl.ca.pem"},
        {"https.ca.location", "https.ca.pem"},
        {"sasl.oauthbearer.assertion.private.key.file", "sasl.oauthbearer.assertion.private.key.pem"},
    };
    for (const auto & [path_property, pem_property] : pem_alternatives)
        if (name == path_property)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Kafka property `{}` can only be specified in a named collection defined in the server configuration file. "
                "Pass the contents of the file in the property `{}` instead",
                name,
                pem_property);

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Kafka property `{}` can only be specified in a named collection defined in the server configuration file",
        name);
}

void setKafkaConfigValue(KafkaProperties & properties, const String & key, const String & value, bool from_sql_collection)
{
    const String name = toKafkaPropertyName(key);
    if (from_sql_collection)
        checkSQLKafkaProperty(name, value);

    /// ClickHouse-specific keys that live under `<kafka>` in the server configuration but are not properties of a client.
    static const std::unordered_set<String> clickhouse_only_kafka_config_keys
        = {"use_environment_credentials"}; /// AWS MSK IAM: controls AWS credentials provider selection
    if (clickhouse_only_kafka_config_keys.contains(key))
        return;

    properties.set(name, value);
}

void loadConfigProperty(
    KafkaProperties & properties, const Poco::Util::AbstractConfiguration & config, const String & config_prefix, const String & tag)
{
    const String property_path = config_prefix + "." + tag;
    const String property_value = config.getString(property_path);

    setKafkaConfigValue(properties, tag, property_value, /*from_sql_collection=*/ false);
}

bool isNamedTopicSection(std::string_view tag)
{
    return tag == KafkaConfigLoader::CONFIG_KAFKA_TOPIC_TAG || tag.starts_with("kafka_topic[");
}

/// Return the key within its configuration section. Dots in the property itself are significant.
std::string_view namedCollectionPropertyKey(std::string_view key)
{
    static constexpr std::string_view prefix = "kafka.";
    if (!key.starts_with(prefix))
        return {}; /// The collection has no properties below `kafka`.
    key.remove_prefix(prefix.size());
    if (key.starts_with("consumer.") || key.starts_with("producer."))
        key.remove_prefix(key.find('.') + 1);

    /// Both `kafka_<topic>` and `kafka_topic` (possibly indexed) are topic sections.
    if (const auto dot = key.find('.'); dot != std::string_view::npos && key.starts_with("kafka_"))
    {
        const auto section = key.substr(0, dot);
        key.remove_prefix(dot + 1);
        if (isNamedTopicSection(section) && key == KafkaConfigLoader::CONFIG_NAME_TAG)
            return {}; /// Topic selector, not a property.
    }
    return key;
}

/// The current state of a named collection with the overrides of a table applied to it.
struct EffectiveNamedCollection
{
    NamedCollectionPtr collection;
    /// The keys below `kafka` that have another value than in the stored collection, as the collection lists them.
    NamedCollection::Keys overridden_keys;

    /// A value from the server configuration is trusted. A value from the definition of a table never is.
    bool isSetFromSQL(const String & key) const
    {
        return collection->getSourceId() != NamedCollection::SourceId::CONFIG || overridden_keys.contains(key);
    }
};

/// The brokers, the group and the client id have table settings, which are checked when the table is created
/// and are shown in the system tables. A nested key must not replace them behind the back of these checks.
void checkOverriddenKafkaProperty(const String & name)
{
    static constexpr std::pair<std::string_view, std::string_view> table_settings[] = {
        {"metadata.broker.list", "kafka_broker_list"},
        {"group.id", "kafka_group_name"},
        {"client.id", "kafka_client_id"},
    };

    const auto * info = findProperty(name);
    if (!info)
        return;

    for (const auto & [property, setting] : table_settings)
        if (info->name == property)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Kafka property `{}` cannot override a named collection in the definition of a table, use `{}` instead",
                name,
                setting);
}

EffectiveNamedCollection getEffectiveNamedCollection(
    const String & collection_name, const KafkaConfigLoader::NamedCollectionOverrides & overrides, const ContextPtr & context)
{
    const auto stored = NamedCollectionFactory::instance().get(collection_name, context);
    if (overrides.empty())
        return {stored, {}};

    auto collection = stored->duplicate();
    for (const auto & [key, value] : overrides)
    {
        /// The collection could have been changed since the table was created.
        checkNamedCollectionOverrideLock(*stored, key);
        collection->setOrUpdate<String>(key, value, {});
    }

    /// The same key can be spelled in many ways (`kafka[0].x`, `.kafka.x`), so compare what the collection contains
    /// rather than the spelling of the overrides.
    NamedCollection::Keys overridden_keys;
    for (const auto & key : collection->getKeys(-1, KafkaConfigLoader::CONFIG_KAFKA_TAG))
    {
        if (stored->has(key) && stored->get<String>(key) == collection->get<String>(key))
            continue;
        overridden_keys.insert(key);
        if (const auto property_key = namedCollectionPropertyKey(key); !property_key.empty())
            checkOverriddenKafkaProperty(toKafkaPropertyName(String(property_key)));
    }
    return {std::move(collection), std::move(overridden_keys)};
}

void loadNamedCollectionConfig(KafkaProperties & properties, const EffectiveNamedCollection & effective, const String & config_prefix)
{
    const auto & collection = *effective.collection;
    const auto keys = collection.getKeys(-1, config_prefix);

    /// The overrides go last: the collection can store the same property under another name (`acks` and `request_required_acks`).
    for (const bool load_overridden : {false, true})
    {
        for (const auto & key : keys)
        {
            if (effective.overridden_keys.contains(key) != load_overridden)
                continue;
            const auto property_key = namedCollectionPropertyKey(key);
            if (property_key.empty() || key.size() != config_prefix.size() + 1 + property_key.size())
                continue; /// Subsections are loaded separately.
            const String param_name(property_key);
            const auto value = collection.get<String>(key);
            /// The check when the table is created or loaded is not sufficient: the collection is read again here,
            /// and `ALTER NAMED COLLECTION` can add a property while the table exists.
            setKafkaConfigValue(properties, param_name, value, effective.isSetFromSQL(key));
        }
    }
}

void loadLegacyTopicConfig(KafkaProperties & properties, const KafkaConfigLoader::LoadConfigParams & params, const String & config_prefix)
{
    if (!params.collection_name.empty())
    {
        const auto effective = getEffectiveNamedCollection(params.collection_name, params.collection_overrides, params.context);
        /// For a topic called `topic`, the legacy section is also called `kafka_topic`.
        /// If it has a `name`, the topic selector must be matched by `loadFromConfig`.
        if (config_prefix == "kafka.kafka_topic" && effective.collection->has(config_prefix + ".name"))
            return;
        loadNamedCollectionConfig(properties, effective, config_prefix);
        return;
    }

    Poco::Util::AbstractConfiguration::Keys tags;
    params.config.keys(config_prefix, tags);

    for (const auto & tag : tags)
        loadConfigProperty(properties, params.config, config_prefix, tag);
}

/// Read a matching per-topic section of the server configuration.
void loadTopicConfig(KafkaProperties & properties, const Poco::Util::AbstractConfiguration & config, const String & config_prefix)
{
    Poco::Util::AbstractConfiguration::Keys tags;
    config.keys(config_prefix, tags);
    for (const auto & tag : tags)
    {
        if (tag != KafkaConfigLoader::CONFIG_NAME_TAG)
            loadConfigProperty(properties, config, config_prefix, tag);
    }
}

/// Read the properties of a section, used by global configuration and by legacy per-topic configuration.
void loadFromConfig(KafkaProperties & properties, const KafkaConfigLoader::LoadConfigParams & params, const String & config_prefix)
{
    if (!params.collection_name.empty())
    {
        const auto effective = getEffectiveNamedCollection(params.collection_name, params.collection_overrides, params.context);
        const auto & collection = effective.collection;
        loadNamedCollectionConfig(properties, effective, config_prefix);
        for (const auto & key : collection->getKeys(0, config_prefix))
        {
            if (key.size() <= config_prefix.size() || !isNamedTopicSection(std::string_view(key).substr(config_prefix.size() + 1)))
                continue;
            const String name_key = key + "." + KafkaConfigLoader::CONFIG_NAME_TAG;
            if (collection->has(name_key) && std::ranges::contains(params.topics, collection->get<String>(name_key)))
                loadNamedCollectionConfig(properties, effective, key);
        }
        return;
    }

    /// Read all tags one level below <kafka>
    Poco::Util::AbstractConfiguration::Keys tags;
    params.config.keys(config_prefix, tags);

    for (const auto & tag : tags)
    {
        if (tag == KafkaConfigLoader::CONFIG_KAFKA_PRODUCER_TAG || tag == KafkaConfigLoader::CONFIG_KAFKA_CONSUMER_TAG)
            /// Do not load consumer/producer properties, since they should be separated by different configuration objects.
            continue;

        if (tag.starts_with(
                KafkaConfigLoader::CONFIG_KAFKA_TOPIC_TAG)) /// multiple occurrences given as "kafka_topic", "kafka_topic[1]", etc.
        {
            // Update consumer topic-specific configuration (new syntax). Example with topics "football" and "baseball":
            //     <kafka>
            //         <kafka_topic>
            //             <name>football</name>
            //             <retry_backoff_ms>250</retry_backoff_ms>
            //             <fetch_min_bytes>5000</fetch_min_bytes>
            //         </kafka_topic>
            //         <kafka_topic>
            //             <name>baseball</name>
            //             <retry_backoff_ms>300</retry_backoff_ms>
            //             <fetch_min_bytes>2000</fetch_min_bytes>
            //         </kafka_topic>
            //     </kafka>
            // Advantages: The period restriction no longer applies (e.g. <name>sports.football</name> will work), everything
            // Kafka-related is below <kafka>.
            for (const auto & topic : params.topics)
            {
                /// Read topic name between <name>...</name>
                const String kafka_topic_path = config_prefix + "." + tag;
                const String kafka_topic_name_path = kafka_topic_path + "." + KafkaConfigLoader::CONFIG_NAME_TAG;
                const String topic_name = params.config.getString(kafka_topic_name_path);

                if (topic_name != topic)
                    continue;
                loadTopicConfig(properties, params.config, kafka_topic_path);
            }
            continue;
        }
        if (tag.starts_with(KafkaConfigLoader::CONFIG_KAFKA_TAG))
            /// skip legacy configuration per topic e.g. <kafka_TOPIC_NAME>.
            /// it will be processed is a separate function
            continue;
        // Update configuration from the configuration. Example:
        //     <kafka>
        //         <retry_backoff_ms>250</retry_backoff_ms>
        //         <fetch_min_bytes>100000</fetch_min_bytes>
        //     </kafka>
        loadConfigProperty(properties, params.config, config_prefix, tag);
    }
}

void loadLegacyConfigSyntax(KafkaProperties & properties, const KafkaConfigLoader::LoadConfigParams & params)
{
    for (const auto & topic : params.topics)
    {
        const String kafka_topic_path = KafkaConfigLoader::CONFIG_KAFKA_TAG + "." + KafkaConfigLoader::CONFIG_KAFKA_TAG + "_" + topic;
        loadLegacyTopicConfig(properties, params, kafka_topic_path);
    }
}

void loadConsumerConfig(KafkaProperties & properties, const KafkaConfigLoader::LoadConfigParams & params)
{
    const String consumer_path = KafkaConfigLoader::CONFIG_KAFKA_TAG + "." + KafkaConfigLoader::CONFIG_KAFKA_CONSUMER_TAG;
    loadLegacyConfigSyntax(properties, params);
    // A new syntax has higher priority
    loadFromConfig(properties, params, consumer_path);
}

void loadProducerConfig(KafkaProperties & properties, const KafkaConfigLoader::LoadConfigParams & params)
{
    const String producer_path = KafkaConfigLoader::CONFIG_KAFKA_TAG + "." + KafkaConfigLoader::CONFIG_KAFKA_PRODUCER_TAG;
    loadLegacyConfigSyntax(properties, params);
    // A new syntax has higher priority
    loadFromConfig(properties, params, producer_path);
}

/// The brokers set by the sections of the server configuration that this client reads, if any.
std::optional<String> configuredBrokers(const KafkaConfigLoader::LoadConfigParams & params, ClientRole role)
{
    KafkaProperties properties;
    loadFromConfig(properties, params, KafkaConfigLoader::CONFIG_KAFKA_TAG);
    if (role == ClientRole::Consumer)
        loadConsumerConfig(properties, params);
    else
        loadProducerConfig(properties, params);
    if (const auto * brokers = properties.tryGet("metadata.broker.list"))
        return *brokers;
    return std::nullopt;
}

/// Sensitive properties must not be logged in cleartext: the log records can reach not only the
/// server log, but also clients that set `send_logs_level`.
bool isSensitiveProperty(std::string_view name)
{
    /// The properties that librdkafka marked as sensitive, plus a safety net by a part of the name.
    static constexpr std::string_view sensitive_properties[] = {
        "sasl.oauthbearer.assertion.private.key.file",
        "sasl.oauthbearer.assertion.private.key.passphrase",
        "sasl.oauthbearer.assertion.private.key.pem",
        "sasl.oauthbearer.client.secret",
        "sasl.oauthbearer.config",
        "sasl.password",
        "sasl.username",
        "ssl.ca.pem",
        "ssl.key.location",
        "ssl.key.password",
        "ssl.key.pem",
        "ssl.keystore.password",
    };
    static_assert(std::ranges::is_sorted(sensitive_properties));

    /// The endpoint URL can contain credentials in its userinfo or query string.
    /// `sasl.jaas.config` can contain credentials even though the property is refused.
    return std::ranges::binary_search(sensitive_properties, name) || name.contains("password") || name.contains("secret")
        || name == "sasl.jaas.config" || name == "sasl.oauthbearer.token.endpoint.url";
}

bool appliesTo(PropertyScope scope, ClientRole role)
{
    switch (scope)
    {
        case PropertyScope::Any:
            return true;
        case PropertyScope::Consumer:
            return role == ClientRole::Consumer;
        case PropertyScope::Producer:
            return role == ClientRole::Producer;
    }
    UNREACHABLE();
}

/// Logs all properties of a client, replacing the values of sensitive properties, e.g. `sasl.password`
/// or `sasl.oauthbearer.client.secret`, with `[HIDDEN]`, and tells which of them have no effect.
void logProperties(const KafkaProperties & properties, ClientRole role, const LoggerPtr & log)
{
    const auto client_type = clientRoleName(role);
    std::vector<std::string_view> ignored;
    for (const auto & [name, value] : properties.getAll())
    {
        LOG_TRACE(log, "{} set property {}:{}", client_type, name, isSensitiveProperty(name) ? HIDDEN_SECRET : std::string_view(value));

        const auto * info = findCanonicalProperty(name);
        /// The legacy sections of a topic are for consumers and producers at once, so a property of
        /// the other kind of client is expected there.
        if (!appliesTo(info->scope, role))
            LOG_TRACE(
                log,
                "{} skips property {}: it applies to {} only",
                client_type,
                name,
                role == ClientRole::Consumer ? "producers" : "consumers");
        else if (info->use == PropertyUse::Ignored)
            ignored.push_back(name);
    }

    if (!ignored.empty())
        LOG_DEBUG(
            log,
            "{} accepts and does not use the properties that tune the internals of librdkafka: {}",
            client_type,
            fmt::join(ignored, ", "));
}

/// The settings of a table have a higher priority than the configuration.
void applyTableSettings(KafkaProperties & properties, const KafkaSettings & kafka_settings)
{
    if (!kafka_settings[KafkaSetting::kafka_security_protocol].value.empty())
        properties.set("security.protocol", kafka_settings[KafkaSetting::kafka_security_protocol].value);
    if (!kafka_settings[KafkaSetting::kafka_sasl_mechanism].value.empty()
        && !boost::iequals(kafka_settings[KafkaSetting::kafka_sasl_mechanism].value, "AWS_MSK_IAM"))
        properties.set("sasl.mechanism", kafka_settings[KafkaSetting::kafka_sasl_mechanism].value);
    if (!kafka_settings[KafkaSetting::kafka_sasl_username].value.empty())
        properties.set("sasl.username", kafka_settings[KafkaSetting::kafka_sasl_username].value);
    if (!kafka_settings[KafkaSetting::kafka_sasl_password].value.empty())
        properties.set("sasl.password", String(kafka_settings[KafkaSetting::kafka_sasl_password].value));
    if (!kafka_settings[KafkaSetting::kafka_compression_codec].value.empty())
        properties.set("compression.codec", kafka_settings[KafkaSetting::kafka_compression_codec].value);
    if (kafka_settings[KafkaSetting::kafka_compression_level].changed)
        properties.set("compression.level", kafka_settings[KafkaSetting::kafka_compression_level].toString());
}

void autodetectClientRack(KafkaProperties & properties, const KafkaSettings & kafka_settings, const LoggerPtr & log)
{
    const String & autodetect_rack = kafka_settings[KafkaSetting::kafka_autodetect_client_rack].value;
    if (autodetect_rack.empty())
        return;

    if (!magic_enum::enum_contains<S3::AZFacilities>(autodetect_rack))
    {
        LOG_ERROR(
            log,
            "Unknown kafka_autodetect_client_rack facility  {}. "
            "Expected one of AWS_ZONE_ID, AWS_ZONE_NAME, GCP_ZONE, CLICKHOUSE, AWS_ZONE_NAME_THEN_GCP_ZONE.",
            autodetect_rack);
        return;
    }

    const std::string rack = S3::tryGetRunningAvailabilityZone(magic_enum::enum_cast<S3::AZFacilities>(autodetect_rack).value());
    if (rack.empty())
    {
        LOG_ERROR(log, "Failed to determine client.rack via facility {}.", autodetect_rack);
        return;
    }

    properties.set("client.rack", rack);
    LOG_TRACE(log, "client.rack set to {}.", rack);
}

/// `AWS_MSK_IAM` is a mechanism of ClickHouse, not of Kafka: it is `OAUTHBEARER` over TLS with a token
/// that is signed with the credentials of AWS. Returns whether it is used.
bool resolveMSKIAM(KafkaProperties & properties, const KafkaSettings & kafka_settings, [[maybe_unused]] const LoggerPtr & log)
{
    /// The setting of the table has a higher priority than the configuration.
    String sasl_mechanism = kafka_settings[KafkaSetting::kafka_sasl_mechanism].value;
    if (sasl_mechanism.empty())
        sasl_mechanism = properties.getString("sasl.mechanisms");

    if (!boost::iequals(sasl_mechanism, "AWS_MSK_IAM"))
        return false;

#if USE_AWS_S3
    if (const auto * protocol = properties.tryGet("security.protocol"); protocol && *protocol != "sasl_ssl")
        LOG_WARNING(log, "kafka_security_protocol='{}' will be overridden to 'SASL_SSL' - AWS MSK IAM requires SASL_SSL.", *protocol);

    properties.set("security.protocol", "sasl_ssl");
    properties.set("sasl.mechanisms", "OAUTHBEARER");
    return true;
#else
    throw Exception(
        ErrorCodes::SUPPORT_IS_DISABLED,
        "AWS MSK IAM authentication is not supported in this build. ClickHouse must be built with USE_AWS_S3=1");
#endif
}

/// The part of loading the properties that is the same for a consumer and for a producer.
/// It is done after the sections of the configuration are read. Returns whether AWS MSK IAM is used.
template <typename TKafkaStorage>
bool finishLoadingProperties(
    KafkaProperties & properties, TKafkaStorage & storage, const KafkaConfigLoader::LoadConfigParams & params, const String & engine_brokers)
{
    const auto & kafka_settings = storage.getKafkaSettings();
    applyTableSettings(properties, kafka_settings);
    autodetectClientRack(properties, kafka_settings, params.log);
    const bool is_msk_iam = resolveMSKIAM(properties, kafka_settings, params.log);

    /// The statistics are refreshed every 3 seconds by default. Zero disables them.
    if (!properties.has("statistics.interval.ms"))
        properties.set("statistics.interval.ms", "3000");

    /// The broker list of the engine is validated when the table is created.
    /// Validate it again if the configuration has changed it.
    if (const auto merged_broker_list = properties.getString("metadata.broker.list"); merged_broker_list != engine_brokers)
        properties.set("metadata.broker.list", StorageKafkaUtils::validateBrokerList(merged_broker_list, params.context));

    return is_msk_iam;
}

[[noreturn]] void throwNotSupported(std::string_view name, std::string_view reason)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Kafka property `{}` is not supported: {}", name, reason);
}

/// For a property that asks for something that cannot be done, whatever its value is.
void checkNotSet(const KafkaProperties & properties, std::string_view name, std::string_view reason)
{
    if (properties.has(name))
        throwNotSupported(name, reason);
}

Kafka::SecurityProtocol parseSecurityProtocol(std::string_view name)
{
    if (name == "plaintext")
        return Kafka::SecurityProtocol::Plaintext;
    if (name == "ssl")
        return Kafka::SecurityProtocol::SSL;
    if (name == "sasl_plaintext")
        return Kafka::SecurityProtocol::SASLPlaintext;
    if (name == "sasl_ssl")
        return Kafka::SecurityProtocol::SASLSSL;
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected Kafka security protocol `{}`", name);
}

Kafka::Compression parseCompressionCodec(std::string_view name)
{
    if (name == "none")
        return Kafka::Compression::None;
    if (name == "gzip")
        return Kafka::Compression::Gzip;
    if (name == "snappy")
        return Kafka::Compression::Snappy;
    if (name == "lz4")
        return Kafka::Compression::Lz4;
    if (name == "zstd")
        return Kafka::Compression::Zstd;
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected Kafka compression codec `{}`", name);
}

/// An entry of the broker list is `[protocol://]host:port`. In librdkafka the protocol of an entry
/// replaced `security.protocol` for the connection to this broker, and the client has one protocol
/// for all brokers.
std::vector<String> splitBrokerList(const String & broker_list, std::string_view security_protocol)
{
    std::vector<String> res;
    for (auto broker : splitList(broker_list))
    {
        static constexpr std::string_view separator = "://";
        if (const auto scheme_end = broker.find(separator); scheme_end != std::string_view::npos)
        {
            const auto scheme = broker.substr(0, scheme_end);
            if (!boost::iequals(scheme, security_protocol))
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Kafka broker `{}` has the protocol `{}`, and Kafka property `security.protocol` is `{}`: "
                    "a protocol that is different for a broker is not supported",
                    broker,
                    scheme,
                    security_protocol);
            broker.remove_prefix(scheme_end + separator.size());
        }
        res.emplace_back(broker);
    }
    return res;
}

/// The client reads the metadata of the topics again when its copy is older than this.
std::chrono::milliseconds getMetadataMaxAge(const KafkaProperties & properties)
{
    /// librdkafka refreshed the metadata every 5 minutes by default. The `Kafka2` engine has been using
    /// one minute with this client: new partitions of a topic are noticed sooner, for the price of one
    /// request a minute.
    std::chrono::milliseconds res = std::chrono::minutes(1);

    if (properties.has("topic.metadata.refresh.interval.ms"))
    {
        const Int64 refresh_interval = properties.getInt("topic.metadata.refresh.interval.ms", 0);
        /// Without the periodic refresh the metadata lived for `metadata.max.age.ms`, 15 minutes by default.
        res = refresh_interval > 0 ? std::chrono::milliseconds(refresh_interval) : std::chrono::minutes(15);
    }

    if (properties.has("metadata.max.age.ms"))
        res = std::min(res, std::chrono::milliseconds(properties.getInt("metadata.max.age.ms", 0)));

    return res;
}

/// The properties of TLS. They are read only when `security.protocol` uses TLS, as in librdkafka.
Kafka::TLSConfig makeTLSConfig(const KafkaProperties & properties)
{
    Kafka::TLSConfig tls;

    /// `probe` asked librdkafka to search the standard locations of the CA certificates,
    /// which is what the client does when no location is given.
    if (const auto * ca_location = properties.tryGet("ssl.ca.location"); ca_location && *ca_location != "probe")
        tls.ca_location = *ca_location;
    tls.ca_pem = properties.getString("ssl.ca.pem");

    /// A certificate or a key as a text replaced the one of a file in librdkafka.
    tls.certificate_pem = properties.getString("ssl.certificate.pem");
    if (tls.certificate_pem.empty())
        tls.certificate_location = properties.getString("ssl.certificate.location");
    tls.key_pem = properties.getString("ssl.key.pem");
    if (tls.key_pem.empty())
        tls.key_location = properties.getString("ssl.key.location");
    tls.key_password = properties.getString("ssl.key.password");

    tls.verify = properties.getBool("enable.ssl.certificate.verification", true);
    /// `none` keeps the verification of the certificate chain and does not compare the host name.
    tls.verify_hostname = properties.getString("ssl.endpoint.identification.algorithm", "https") != "none";

    /// What the client cannot do. Ignoring any of these would weaken the connection without a notice.
    checkNotSet(
        properties,
        "ssl.keystore.location",
        "pass the certificate and the key in PEM files with `ssl.certificate.location` and `ssl.key.location`");
    checkNotSet(properties, "ssl.cipher.suites", "the cipher suites of a connection to Kafka cannot be chosen");
    checkNotSet(properties, "ssl.curves.list", "the curves of a connection to Kafka cannot be chosen");
    checkNotSet(properties, "ssl.sigalgs.list", "the signature algorithms of a connection to Kafka cannot be chosen");
    checkNotSet(properties, "ssl.crl.location", "certificate revocation lists are not checked");
    checkNotSet(properties, "ssl.engine.location", "OpenSSL engines cannot be loaded");
    checkNotSet(properties, "ssl.providers", "OpenSSL providers cannot be loaded");

    return tls;
}

void initKerberos(const KafkaProperties & properties, const LoggerPtr & log)
{
#if USE_KRB5
    if (properties.has("sasl.kerberos.kinit.cmd"))
        LOG_WARNING(log, "sasl.kerberos.kinit.cmd configuration parameter is ignored.");

    if (properties.has("sasl.kerberos.keytab") && properties.has("sasl.kerberos.principal"))
    {
        const String keytab = properties.getString("sasl.kerberos.keytab");
        const String principal = properties.getString("sasl.kerberos.principal");
        LOG_DEBUG(log, "Running KerberosInit");
        try
        {
            kerberosInit(keytab, principal);
        }
        catch (Exception & e)
        {
            LOG_ERROR(log, "KerberosInit failure: {}", getExceptionMessageForLogging(e, false));
        }
        LOG_DEBUG(log, "Finished KerberosInit");
    }
#else
    if (properties.has("sasl.kerberos.keytab") || properties.has("sasl.kerberos.principal"))
        LOG_WARNING(log, "Ignoring Kerberos-related parameters because ClickHouse was built without krb5 library support.");
#endif
}

/// `OAUTHBEARER` with a token of an OAuth 2.0 token endpoint.
Kafka::SASLConfig makeOAuthBearerConfig(const KafkaProperties & properties, const LoggerPtr & log)
{
    /// The other way of librdkafka was a callback of the application, or, without it, an unsigned token
    /// made from `sasl.oauthbearer.config`, which is only for testing.
    if (properties.getString("sasl.oauthbearer.method", "default") != "oidc")
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "The SASL mechanism OAUTHBEARER is supported with Kafka property `sasl.oauthbearer.method` set to `oidc`, "
            "or as the mechanism AWS_MSK_IAM");
    if (properties.getBool("enable.sasl.oauthbearer.unsecure.jwt", false))
        throwNotSupported("enable.sasl.oauthbearer.unsecure.jwt", "unsigned tokens are not made");
    if (properties.getString("sasl.oauthbearer.grant.type", "client_credentials") != "client_credentials")
        throwNotSupported("sasl.oauthbearer.grant.type", "the only supported grant type is `client_credentials`");
    if (properties.getString("sasl.oauthbearer.metadata.authentication.type", "none") != "none")
        throwNotSupported("sasl.oauthbearer.metadata.authentication.type", "the token of a cloud instance is not used");

    /// `name=value` pairs separated by commas.
    std::vector<std::pair<String, String>> extensions;
    const String extension_list = properties.getString("sasl.oauthbearer.extensions");
    for (const auto extension : splitList(extension_list))
    {
        const auto separator = extension.find('=');
        if (separator == std::string_view::npos)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Kafka property `sasl.oauthbearer.extensions` must be a list of `name=value` pairs separated by commas, got `{}`",
                extension);
        extensions.emplace_back(extension.substr(0, separator), extension.substr(separator + 1));
    }

    KafkaOAuthBearerOIDCConfig config;
    config.token_endpoint_url = properties.getString("sasl.oauthbearer.token.endpoint.url");
    config.client_id = properties.getString("sasl.oauthbearer.client.id");
    config.client_secret = properties.getString("sasl.oauthbearer.client.secret");
    config.scope = properties.getString("sasl.oauthbearer.scope");
    config.ca_location = properties.getString("https.ca.location");
    config.ca_pem = properties.getString("https.ca.pem");
    config.log = log;
    return Kafka::SASLOAuthBearerConfig{
        .token_provider = createKafkaOIDCTokenProvider(std::move(config)), .extensions = std::move(extensions)};
}

/// The properties of SASL. They are read only when `security.protocol` uses SASL, as in librdkafka.
template <typename TKafkaStorage>
Kafka::SASLConfig makeSASLConfig(
    const KafkaProperties & properties,
    TKafkaStorage & storage,
    const KafkaConfigLoader::LoadConfigParams & params,
    bool is_msk_iam,
    bool use_server_credentials)
{
    if (is_msk_iam)
    {
#if USE_AWS_S3
        const String aws_region = storage.getKafkaSettings()[KafkaSetting::kafka_aws_region].value;
        const String broker_list = properties.getString("metadata.broker.list");

        std::shared_ptr<AWSMSKIAMAuth::OAuthBearerTokenRefreshContext> candidate;
        auto token_provider = AWSMSKIAMAuth::createTokenProvider(params.config, aws_region, broker_list, params.log, candidate);
        /// The consumers and the producers of one table share the context.
        auto shared_context = storage.ensureOAuthContext(candidate);
        if (shared_context != candidate)
            token_provider = AWSMSKIAMAuth::createTokenProvider(params.config, aws_region, broker_list, params.log, shared_context);
        return Kafka::SASLOAuthBearerConfig{.token_provider = std::move(token_provider), .extensions = {}};
#else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "AWS MSK IAM authentication is used in a build without it");
#endif
    }

    if (!properties.has("sasl.mechanisms"))
        LOG_WARNING(params.log, "No SASL mechanism is configured; defaulting to GSSAPI, like librdkafka");
    const String mechanism = properties.getString("sasl.mechanisms", "GSSAPI");

    const bool is_plain = boost::iequals(mechanism, "PLAIN");
    const bool is_scram_sha_256 = boost::iequals(mechanism, "SCRAM-SHA-256");
    const bool is_scram_sha_512 = boost::iequals(mechanism, "SCRAM-SHA-512");
    if (is_plain || is_scram_sha_256 || is_scram_sha_512)
    {
        const auto * username = properties.tryGet("sasl.username");
        const auto * password = properties.tryGet("sasl.password");
        if (!username || !password)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Kafka properties `sasl.username` and `sasl.password` are required for the SASL mechanism {}",
                mechanism);

        const auto & kafka_settings = storage.getKafkaSettings();
        if (!use_server_credentials
            && (kafka_settings[KafkaSetting::kafka_sasl_username].value.empty()
                || kafka_settings[KafkaSetting::kafka_sasl_password].value.empty()))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The SASL username and password of the `<kafka>` section of the server configuration are used only for the "
                "brokers that the server configuration sets. Set `kafka_sasl_username` and `kafka_sasl_password` in the table, "
                "set the brokers in the `<kafka>` section (`bootstrap_servers`), or use a named collection defined in the "
                "server configuration");

        if (is_plain)
            return Kafka::SASLPlainConfig{.username = *username, .password = *password, .authorization_id = {}};
        return Kafka::SASLSCRAMConfig{
            .algorithm = is_scram_sha_256 ? Kafka::SASLSCRAMConfig::Algorithm::SHA256 : Kafka::SASLSCRAMConfig::Algorithm::SHA512,
            .username = *username,
            .password = *password};
    }

    if (boost::iequals(mechanism, "GSSAPI"))
    {
        initKerberos(properties, params.log);
        /// Without `sasl.kerberos.principal` the default principal of the credential cache is used.
        return Kafka::SASLGSSAPIConfig{
            .service_name = properties.getString("sasl.kerberos.service.name", "kafka"),
            .principal = properties.getString("sasl.kerberos.principal")};
    }

    if (boost::iequals(mechanism, "OAUTHBEARER"))
    {
        if (!use_server_credentials)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The OAUTHBEARER credentials of the `<kafka>` section of the server configuration are used only for the "
                "brokers that the server configuration sets. Set the brokers in the `<kafka>` section (`bootstrap_servers`), "
                "or use a named collection defined in the server configuration");
        return makeOAuthBearerConfig(properties, params.log);
    }

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Unsupported SASL mechanism `{}` in Kafka property `sasl.mechanism`. "
        "Supported: GSSAPI, PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER, AWS_MSK_IAM",
        mechanism);
}

/// The part of the configuration that is the same for a consumer and for a producer.
template <typename TKafkaStorage>
void fillClientConfig(
    Kafka::ClientConfig & client,
    const KafkaProperties & properties,
    TKafkaStorage & storage,
    const KafkaConfigLoader::LoadConfigParams & params,
    bool is_msk_iam,
    bool use_server_credentials)
{
    checkNotSet(properties, "plugin.library.paths", "plugins of librdkafka cannot be loaded");

    const String protocol_name = properties.getString("security.protocol", "plaintext");
    const auto protocol = parseSecurityProtocol(protocol_name);

    client.bootstrap_brokers = splitBrokerList(properties.getString("metadata.broker.list"), protocol_name);
    if (const auto * client_id = properties.tryGet("client.id"))
        client.client_id = *client_id;
    client.log = params.log;
    client.security_protocol = protocol;

    if (properties.getString("isolation.level", "read_committed") == "read_uncommitted")
        client.isolation_level = Kafka::IsolationLevel::ReadUncommitted;

    /// The defaults of the client are shorter than the ones of librdkafka (30 instead of 60 seconds for
    /// a request and 10 instead of 30 seconds for a connection): the client waits on the thread that
    /// uses it, so a broker that does not answer has to be noticed sooner.
    if (properties.has("socket.timeout.ms"))
        client.request_timeout = std::chrono::milliseconds(properties.getInt("socket.timeout.ms", 0));
    if (properties.has("socket.connection.setup.timeout.ms"))
        client.connect_timeout = std::chrono::milliseconds(properties.getInt("socket.connection.setup.timeout.ms", 0));
    client.metadata_max_age = getMetadataMaxAge(properties);
    /// The client goes back to the list of brokers in the call in which none of the brokers of the metadata
    /// gives a connection (a broker that does not answer has `socket.connection.setup.timeout.ms` first).
    /// It does not wait for `metadata.recovery.rebootstrap.trigger.ms` without the metadata.
    client.rebootstrap = properties.getString("metadata.recovery.strategy", "rebootstrap") != "none";
    client.excluded_topics = parseExcludedTopics(properties.getString("topic.blacklist"));
    /// The list of brokers is checked against `remote_url_allow_hosts` when the table is created, but the client
    /// also connects to the brokers that the cluster names in its metadata, so every address is checked again
    /// before its connection. The error is one of the configuration for the client: a refused broker of
    /// the metadata is skipped for the metadata itself, as one that does not answer is, and a refused leader
    /// or coordinator fails the operation instead of being retried.
    client.connection_validator = [](const String & host, UInt16 port)
    {
        try
        {
            StorageKafkaUtils::checkBrokerAddress(Context::getGlobalContextInstance()->getRemoteHostFilter(), host, port);
        }
        catch (const Exception & e)
        {
            throw Kafka::Exception(
                Kafka::ErrorKind::Config, "The connection to the Kafka broker at {}:{} is refused: {}", host, port, e.message());
        }
    };
    /// A consumer makes room in it for its fetches, see `getConsumerConfiguration`.
    client.receive_message_max_bytes
        = static_cast<Int32>(properties.getInt("receive.message.max.bytes", client.receive_message_max_bytes));

    /// The client refuses a configuration of TLS or of SASL together with a protocol that does not use it.
    /// In the configuration of a table it is common: the properties of the `<kafka>` section are for
    /// all tables, and a table chooses the protocol.
    if (Kafka::usesTLS(protocol))
        client.tls = makeTLSConfig(properties);

    if (Kafka::usesSASL(protocol))
        client.sasl = makeSASLConfig(properties, storage, params, is_msk_iam, use_server_credentials);
    else if (properties.has("sasl.mechanisms") || properties.has("sasl.username") || properties.has("sasl.password"))
        LOG_WARNING(
            params.log,
            "The SASL mechanism and credentials are not used, because Kafka property `security.protocol` is `{}`",
            protocol_name);
}

std::vector<String> parseAssignmentStrategies(const String & value)
{
    std::vector<String> res;
    for (const auto strategy : splitList(value))
    {
        if (strategy == "cooperative-sticky")
            throwNotSupported(
                "partition.assignment.strategy", "the strategy `cooperative-sticky` is not implemented, use `range` or `roundrobin`");
        if (strategy != "range" && strategy != "roundrobin")
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Kafka property `partition.assignment.strategy` has an unknown strategy `{}`. Supported: `range`, `roundrobin`",
                strategy);
        res.emplace_back(strategy);
    }
    if (res.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Kafka property `partition.assignment.strategy` has no strategies");
    return res;
}

Kafka::OffsetResetPolicy parseOffsetResetPolicy(std::string_view name)
{
    if (name == "smallest" || name == "earliest" || name == "beginning")
        return Kafka::OffsetResetPolicy::Earliest;
    if (name == "largest" || name == "latest" || name == "end")
        return Kafka::OffsetResetPolicy::Latest;
    if (name == "error")
        return Kafka::OffsetResetPolicy::Error;
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected value `{}` of Kafka property `auto.offset.reset`", name);
}

void setMilliseconds(std::chrono::milliseconds & res, const KafkaProperties & properties, std::string_view name)
{
    if (properties.has(name))
        res = std::chrono::milliseconds(properties.getInt(name, 0));
}

/// librdkafka adjusted a level that the codec does not have instead of refusing it.
int adjustCompressionLevel(Kafka::Compression codec, Int64 level)
{
    switch (codec)
    {
        case Kafka::Compression::Gzip:
            return static_cast<int>(std::min<Int64>(level, 9));
        case Kafka::Compression::Lz4:
        case Kafka::Compression::Zstd:
            return static_cast<int>(level);
        case Kafka::Compression::None:
        case Kafka::Compression::Snappy:
            /// The level has no effect.
            return -1;
    }
    UNREACHABLE();
}

}

template <typename TKafkaStorage>
KafkaConfigLoader::ConsumerConfiguration
KafkaConfigLoader::getConsumerConfiguration(TKafkaStorage & storage, const ConsumerConfigParams & params)
{
    /// What the engine sets is set first, so that the configuration can change it.
    KafkaProperties properties;
    properties.set("metadata.broker.list", params.brokers);
    properties.set("group.id", params.group);
    if (params.multiple_consumers)
        properties.set("client.id", fmt::format("{}-{}", params.client_id, params.consumer_number));
    else
        properties.set("client.id", params.client_id);
    /// If no offset is stored for this group, read all messages from the start.
    properties.set("auto.offset.reset", "earliest");

    loadFromConfig(properties, params, CONFIG_KAFKA_TAG);
    loadConsumerConfig(properties, params);
    /// Compared with the client's own list, because the configuration can be reloaded between the two reads.
    const auto configured_brokers = configuredBrokers(params, ClientRole::Consumer);
    const bool use_server_credentials = !params.collection_name.empty()
        || (configured_brokers && *configured_brokers == properties.getString("metadata.broker.list"));

    /// A table that parses the data it consumes as its definer must take the broker list from its own definition,
    /// so that the definer's grants are only ever applied to the broker the definer chose. A SQL named collection
    /// can override the broker list through a librdkafka property (`kafka.bootstrap_servers`, which librdkafka
    /// aliases to `metadata.broker.list`, or `kafka.metadata_broker_list`). The create-time check does not see such
    /// a property, and the collection is read again here every time a consumer is built, so `ALTER NAMED COLLECTION`
    /// could point the table at another broker whose messages would then be parsed with the definer's grants.
    /// Refuse to build the consumer rather than connect to a broker the definer did not choose. A collection defined
    /// in the server configuration is immutable from SQL, so it is trusted the same as the server configuration.
    if (const auto merged_broker_list = properties.getString("metadata.broker.list"); merged_broker_list != params.brokers)
    {
        const auto metadata_snapshot = storage.getInMemoryMetadataPtr(params.context, /*bypass_metadata_cache=*/ false);
        if (metadata_snapshot->sql_security_type == SQLSecurityType::DEFINER && !params.collection_name.empty()
            && NamedCollectionFactory::instance().tryGetSourceId(params.collection_name) != NamedCollection::SourceId::CONFIG)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The named collection `{}` sets the Kafka broker list, but the table parses the data it consumes as its "
                "definer (SQL SECURITY DEFINER). Set the broker list in the table definition instead of the named "
                "collection, or parse the data without a user with SQL SECURITY INVOKER.",
                params.collection_name);
    }

    const bool is_msk_iam = finishLoadingProperties(properties, storage, params, params.brokers);

    /// These cannot be changed: the engine commits the offsets itself, after a block is written.
    properties.set("enable.auto.commit", "false");
    properties.set("enable.auto.offset.store", "false");
    properties.set("enable.partition.eof", "false");

    logProperties(properties, ClientRole::Consumer, params.log);

    ConsumerConfiguration res;
    fillClientConfig(res.client, properties, storage, params, is_msk_iam, use_server_credentials);

    if (properties.getString("group.protocol", "classic") != "classic")
        throwNotSupported("group.protocol", "the only supported protocol of consumer groups is `classic`");
    if (properties.getString("group.protocol.type", "consumer") != "consumer")
        throwNotSupported("group.protocol.type", "the only supported type is `consumer`");
    if (properties.getString("offset.store.method", "broker") != "broker"
        || properties.getString("topic.offset.store.method", "broker") != "broker")
        throwNotSupported("offset.store.method", "the offsets are stored only in the brokers");

    auto & group = res.group;
    group.group_id = properties.getString("group.id");
    group.topics = params.topics;
    for (const auto & topic : group.topics)
        if (topic.starts_with('^'))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Kafka topic `{}` is a regular expression: a subscription to the topics that match a pattern is not supported",
                topic);

    /// Every consumer of a table is a member of the group, and a static member needs an identifier of its own.
    if (const auto * instance_id = properties.tryGet("group.instance.id"))
        group.group_instance_id = params.multiple_consumers ? fmt::format("{}-{}", *instance_id, params.consumer_number) : *instance_id;

    if (const auto * strategies = properties.tryGet("partition.assignment.strategy"))
        group.assignment_strategies = parseAssignmentStrategies(*strategies);

    setMilliseconds(group.session_timeout, properties, "session.timeout.ms");
    setMilliseconds(group.heartbeat_interval, properties, "heartbeat.interval.ms");
    setMilliseconds(group.max_poll_interval, properties, "max.poll.interval.ms");
    if (group.max_poll_interval < group.session_timeout)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Kafka property `max.poll.interval.ms` ({}) must not be less than `session.timeout.ms` ({})",
            group.max_poll_interval.count(),
            group.session_timeout.count());

    group.auto_offset_reset = parseOffsetResetPolicy(properties.getString("auto.offset.reset", "largest"));

    setMilliseconds(group.fetch_max_wait, properties, "fetch.wait.max.ms");
    /// The range that librdkafka required for a consumer. With zero a broker answers a fetch at once also when
    /// it has nothing to return, and the consumer asks again without a pause.
    const Int64 fetch_min_bytes = properties.getInt("fetch.min.bytes", group.fetch_min_bytes);
    if (fetch_min_bytes < 1 || fetch_min_bytes > 100'000'000)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Kafka property `fetch.min.bytes` of a consumer must be between 1 and 100000000, got {}",
            fetch_min_bytes);
    group.fetch_min_bytes = static_cast<Int32>(fetch_min_bytes);
    group.max_partition_fetch_bytes = static_cast<Int32>(properties.getInt("fetch.message.max.bytes", group.max_partition_fetch_bytes));

    /// The size of a fetch and the limit of a response depend on other properties, with the rules of librdkafka.
    ///
    /// A fetch (`fetch.max.bytes`) that is not set is at most the queue of a consumer of librdkafka
    /// (`queued.max.messages.kbytes`, the bound of the memory of a consumer there) and at least a message of the
    /// maximum size (`message.max.bytes`). A fetch that is set and is below `message.max.bytes` is refused.
    const Int64 message_max_bytes = properties.getInt("message.max.bytes", 1'000'000);
    res.queued_max_bytes = properties.getInt("queued.max.messages.kbytes", res.queued_max_bytes / 1024) * 1024;
    Int64 fetch_max_bytes = properties.getInt("fetch.max.bytes", group.fetch_max_bytes);
    if (!properties.has("fetch.max.bytes"))
        fetch_max_bytes = std::max(std::min(fetch_max_bytes, res.queued_max_bytes), message_max_bytes);
    else if (fetch_max_bytes < message_max_bytes)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Kafka property `fetch.max.bytes` ({}) must not be less than `message.max.bytes` ({})",
            fetch_max_bytes,
            message_max_bytes);
    group.fetch_max_bytes = static_cast<Int32>(fetch_max_bytes);

    /// The client refuses a response above `receive.message.max.bytes`, so a response to a fetch has to fit
    /// there, with the 512 bytes that librdkafka adds to `fetch.max.bytes` for the rest of the response. The
    /// limit grows by itself if it is not set, and a limit that is set and is too low is refused: otherwise
    /// the fetch that the configuration asks for would end with a protocol error when a broker answers it in
    /// full. `fetch.message.max.bytes`, the size for one partition, is not a part of it: `fetch.max.bytes` is
    /// the bound for all partitions of a fetch together.
    static constexpr Int64 response_overhead = 512;
    const Int64 largest_fetch_response = fetch_max_bytes + response_overhead;
    if (!properties.has("receive.message.max.bytes"))
        res.client.receive_message_max_bytes
            = static_cast<Int32>(std::max<Int64>(res.client.receive_message_max_bytes, largest_fetch_response));
    else if (res.client.receive_message_max_bytes < largest_fetch_response)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Kafka property `receive.message.max.bytes` ({}) must be at least {}: `fetch.max.bytes` ({}) plus {} bytes"
            " for the rest of a response",
            res.client.receive_message_max_bytes,
            largest_fetch_response,
            fetch_max_bytes,
            response_overhead);
    LOG_DEBUG(
        params.log,
        "Consumer fetches up to {} bytes at once, up to {} bytes of a partition, and takes a response of up to {} bytes",
        group.fetch_max_bytes,
        group.max_partition_fetch_bytes,
        res.client.receive_message_max_bytes);

    group.client_rack = properties.getString("client.rack");
    /// The engine that keeps the offsets in Keeper reads without a consumer group, with this part of the configuration.
    res.client.client_rack = group.client_rack;
    group.allow_auto_create_topics = properties.getBool("allow.auto.create.topics", false);

    res.statistics_interval = std::chrono::milliseconds(properties.getInt("statistics.interval.ms", 0));

    return res;
}

template KafkaConfigLoader::ConsumerConfiguration
KafkaConfigLoader::getConsumerConfiguration<StorageKafka>(StorageKafka & storage, const ConsumerConfigParams & params);
template KafkaConfigLoader::ConsumerConfiguration
KafkaConfigLoader::getConsumerConfiguration<StorageKafka2>(StorageKafka2 & storage, const ConsumerConfigParams & params);

template <typename TKafkaStorage>
KafkaConfigLoader::ProducerConfiguration
KafkaConfigLoader::getProducerConfiguration(TKafkaStorage & storage, const ProducerConfigParams & params)
{
    KafkaProperties properties;
    properties.set("metadata.broker.list", params.brokers);
    properties.set("client.id", params.client_id);
    /// The default is set, so that the codec of a producer is always in the log, as it was.
    properties.set("compression.codec", "none");

    loadFromConfig(properties, params, CONFIG_KAFKA_TAG);
    loadProducerConfig(properties, params);
    /// Compared with the client's own list, because the configuration can be reloaded between the two reads.
    const auto configured_brokers = configuredBrokers(params, ClientRole::Producer);
    const bool use_server_credentials = !params.collection_name.empty()
        || (configured_brokers && *configured_brokers == properties.getString("metadata.broker.list"));
    const bool is_msk_iam = finishLoadingProperties(properties, storage, params, params.brokers);

    logProperties(properties, ClientRole::Producer, params.log);

    ProducerConfiguration res;
    fillClientConfig(res.client, properties, storage, params, is_msk_iam, use_server_credentials);

    /// A producer without these gives weaker guarantees, so they are not ignored.
    checkNotSet(properties, "transactional.id", "transactions are not implemented");
    if (properties.getBool("enable.idempotence", false))
        throwNotSupported("enable.idempotence", "the idempotent producer is not implemented");
    if (properties.getBool("enable.gapless.guarantee", false))
        throwNotSupported("enable.gapless.guarantee", "the idempotent producer is not implemented");

    auto & options = res.options;
    /// Without it a message is sent again until it is acknowledged or until `message.timeout.ms` passes.
    if (properties.has("message.send.max.retries"))
        options.max_retries = static_cast<size_t>(properties.getInt("message.send.max.retries", 0));

    options.acks = static_cast<Int16>(properties.getInt("request.required.acks", options.acks));
    options.max_in_flight
        = static_cast<size_t>(properties.getInt("max.in.flight.requests.per.connection", static_cast<Int64>(options.max_in_flight)));

    /// A produce request with a batch has to fit into `message.max.bytes` of the brokers,
    /// and `message.max.bytes` of a client was the estimate of it.
    options.max_batch_bytes = static_cast<size_t>(properties.getInt("batch.size", static_cast<Int64>(options.max_batch_bytes)));
    if (properties.has("message.max.bytes"))
        options.max_batch_bytes = std::min(options.max_batch_bytes, static_cast<size_t>(properties.getInt("message.max.bytes", 0)));
    /// It is also the limit of one message, set or not. The limit of a batch above does not do it: a batch
    /// has at least one message, whatever the size of the message is.
    res.message_max_bytes = static_cast<size_t>(properties.getInt("message.max.bytes", static_cast<Int64>(res.message_max_bytes)));

    /// The codec of a topic has a higher priority, and `inherit` there is the codec of the client.
    String codec = properties.getString("topic.compression.codec", "inherit");
    if (codec == "inherit")
        codec = properties.getString("compression.codec", "none");
    options.compression = parseCompressionCodec(codec);
    options.compression_level = adjustCompressionLevel(options.compression, properties.getInt("compression.level", -1));

    /// The default of librdkafka, not the one of the client: the messages with the same key have to
    /// go to the same partition as before.
    const String partitioner = properties.getString("partitioner", "consistent_random");
    const auto partitioner_type = Kafka::tryParsePartitionerType(partitioner);
    if (!partitioner_type)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Kafka property `partitioner` has an unknown value `{}`. "
            "Supported: consistent_random, consistent, murmur2_random, murmur2, fnv1a_random, fnv1a, random",
            partitioner);
    options.partitioner = *partitioner_type;

    if (properties.has("message.timeout.ms"))
    {
        const Int64 message_timeout = properties.getInt("message.timeout.ms", 0);
        /// Zero is no limit.
        if (message_timeout)
            options.delivery_timeout = std::chrono::milliseconds(message_timeout);
        else
            options.delivery_timeout.reset();
    }
    setMilliseconds(options.retry_backoff, properties, "retry.backoff.ms");
    /// How long a broker waits for the acknowledgements of the replicas.
    if (properties.has("request.timeout.ms"))
        options.ack_timeout = std::chrono::milliseconds(properties.getInt("request.timeout.ms", 0));
    /// A producer of librdkafka asked the brokers to create a topic that does not exist, unless it was told not to.
    options.allow_auto_create_topics = properties.getBool("allow.auto.create.topics", true);
    /// How long the messages wait for a topic that the brokers do not know.
    setMilliseconds(options.topic_propagation_timeout, properties, "topic.metadata.propagation.max.ms");

    res.batch_num_messages = static_cast<size_t>(properties.getInt("batch.num.messages", static_cast<Int64>(res.batch_num_messages)));
    if (const auto * linger = properties.tryGet("queue.buffering.max.ms"))
        res.linger = std::chrono::milliseconds(static_cast<Int64>(std::ceil(parse<Float64>(*linger))));

    return res;
}

template KafkaConfigLoader::ProducerConfiguration
KafkaConfigLoader::getProducerConfiguration<StorageKafka>(StorageKafka & storage, const ProducerConfigParams & params);
template KafkaConfigLoader::ProducerConfiguration
KafkaConfigLoader::getProducerConfiguration<StorageKafka2>(StorageKafka2 & storage, const ProducerConfigParams & params);

KafkaConfigLoader::NamedCollectionOverrides KafkaConfigLoader::getNamedCollectionOverrides(const NamedCollection & collection)
{
    NamedCollectionOverrides overrides;
    for (const auto & key : collection.getKeys())
        if (collection.isQueryOverridden(key) && normalizeNamedCollectionKey(key).starts_with(CONFIG_KAFKA_TAG + "."))
            overrides.emplace(key, collection.get<String>(key));
    return overrides;
}

void KafkaConfigLoader::checkNamedCollection(
    const String & collection_name, const NamedCollectionOverrides & overrides, const ContextPtr & context)
{
    const auto effective = getEffectiveNamedCollection(collection_name, overrides, context);
    const auto & collection = *effective.collection;

    for (const auto & key : collection.getKeys(-1, CONFIG_KAFKA_TAG))
    {
        if (!effective.isSetFromSQL(key))
            continue;
        checkKafkaPropertyName(key);
        const auto property_key = namedCollectionPropertyKey(key);
        if (!property_key.empty())
            checkSQLKafkaProperty(toKafkaPropertyName(String(property_key)), collection.get<String>(key));
    }
}

bool KafkaConfigLoader::isSensitiveNamedCollectionKey(std::string_view key)
{
    /// `XMLConfiguration` interprets indices, escapes and empty path components. The spelling in the AST
    /// can therefore differ from the key read by the client. Hide the value without interpreting the path here.
    if (key.find_first_of("[\\") != std::string_view::npos || key.starts_with('.') || key.ends_with('.') || key.contains(".."))
        return true;

    const auto property = namedCollectionPropertyKey(key);
    if (property.empty())
        return false;

    /// A property can be written under another name.
    const String name = normalizeKafkaPropertyName(String(property));
    const auto * info = findProperty(name);
    return isSensitiveProperty(name) || (info && isSensitiveProperty(info->name));
}

}
