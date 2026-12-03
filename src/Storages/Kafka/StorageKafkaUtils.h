#pragma once

#include <chrono>
#include <Common/Logger_fwd.h>
#include <Core/Block.h>
#include <Core/Names.h>
#include <Core/StreamingHandleErrorMode.h>
#include <Formats/FormatSettings.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <base/types.h>
#include <boost/circular_buffer.hpp>
#include <cppkafka/configuration.h>
#include <cppkafka/cppkafka.h>
#include <cppkafka/topic_partition.h>
#include <fmt/ostream.h>
#include <librdkafka/rdkafka.h>
#include <Common/SettingsChanges.h>

namespace Poco
{
namespace Util
{
    class AbstractConfiguration;
}
}

namespace DB
{

class VirtualColumnsDescription;
struct KafkaSettings;
class AlterCommands;
class ASTSQLSecurity;
struct StorageInMemoryMetadata;

namespace StorageKafkaUtils
{

struct ConsumerStatistics // system.kafka_consumers data
{
    struct ExceptionInfo
    {
        String text;
        UInt64 timestamp;
    };
    using ExceptionsBuffer = boost::circular_buffer<ExceptionInfo>;
    struct Assignment
    {
        String topic_str;
        Int32 partition_id;
        Int64 current_offset;
        std::optional<Int64> intent_size;
    };
    using Assignments = std::vector<Assignment>;

    String consumer_id;
    Assignments assignments;
    UInt64 last_poll_time;
    UInt64 num_messages_read;
    UInt64 last_commit_timestamp;
    UInt64 last_rebalance_timestamp;
    UInt64 num_commits;
    UInt64 num_rebalance_assignments;
    UInt64 num_rebalance_revocations;
    ExceptionsBuffer exceptions_buffer;
    bool in_use;
    UInt64 last_used_usec;
    std::string rdkafka_stat;
};

Names parseTopics(String topic_list);
String getDefaultClientId(const StorageID & table_id);

/// Parses a broker list value, checks every broker against the remote host filter, and returns the list
/// rebuilt from the parsed entries - the string to hand to librdkafka in place of the original value.
/// Throws `UNACCEPTABLE_URL` for a broker the filter does not allow and `BAD_ARGUMENTS` for an entry
/// whose parse could disagree with librdkafka's.
String validateBrokerList(const String & broker_list, const ContextPtr & context);

using ErrorHandler = std::function<void(const cppkafka::Error &)>;

void consumerGracefulStop(
    cppkafka::Consumer & consumer,
    std::chrono::milliseconds drain_timeout,
    const LoggerPtr & log,
    ErrorHandler error_handler = [](const cppkafka::Error & /*err*/) {});

void consumerStopWithoutRebalance(
    cppkafka::Consumer & consumer,
    std::chrono::milliseconds drain_timeout,
    const LoggerPtr & log,
    ErrorHandler error_handler = [](const cppkafka::Error & /*err*/) {});

void drainConsumer(
    cppkafka::Consumer & consumer,
    std::chrono::milliseconds drain_timeout,
    const LoggerPtr & log,
    ErrorHandler error_handler = [](const cppkafka::Error & /*err*/) {});

using Messages = std::vector<cppkafka::Message>;
size_t eraseMessageErrors(Messages & messages, const LoggerPtr & log, ErrorHandler error_handler = [](const cppkafka::Error & /*err*/) {});

SettingsChanges createSettingsAdjustments(KafkaSettings & kafka_settings, const String & schema_name);

bool checkDependencies(const StorageID & table_id, const ContextPtr& context);

VirtualColumnsDescription createVirtuals(StreamingHandleErrorMode handle_error_mode);

/// Given the full write header and the Kafka virtual column mapping setting, splits columns into
/// those that should appear in the produced message payload and their positions in the original
/// header. When `map_virtual_columns_on_write` is `false`, the whole header is used as-is.
struct PayloadSplit
{
    Block format_header;
    std::vector<size_t> format_column_indices;
};
PayloadSplit splitPayloadColumns(const Block & header, bool map_virtual_columns_on_write);

/// `SQL SECURITY NONE` is not supported. A definer runs the schema query, so its text must be part of the
/// table definition: when the schema in use comes from the table's named collection, a definer is refused.
void checkSQLSecurity(const ASTSQLSecurity & sql_security, bool schema_from_named_collection, const String & collection_name);

void checkAlterIsPossible(
    const AlterCommands & commands, const String & storage_name, bool schema_from_named_collection, const String & collection_name);

void updateDefinerDependency(const StorageInMemoryMetadata & metadata, const StorageID & table_id);

/// The format settings of the background consumer: with `SQL SECURITY DEFINER` the schema query of
/// `format_schema_source = 'query'` runs as the definer. `nullopt` means the defaults of `consumer_context`.
std::optional<FormatSettings> getBackgroundConsumerFormatSettings(
    const StorageInMemoryMetadata & metadata, const ContextPtr & consumer_context, bool schema_from_named_collection);

/// Deadline for every offset commit, passed to `cppkafka::Consumer::commit`. Far above
/// `offsets.commit.timeout.ms` (5000ms default), which bounds a broker's response to an OffsetCommit
/// rather than the case where no broker is reachable to send one to, so only an undeliverable commit
/// reaches this one.
inline constexpr auto COMMIT_TIMEOUT_MS = std::chrono::milliseconds{30000};
}
}

template <>
struct fmt::formatter<cppkafka::TopicPartition> : fmt::ostream_formatter
{
};
template <>
struct fmt::formatter<cppkafka::Error> : fmt::ostream_formatter
{
};
