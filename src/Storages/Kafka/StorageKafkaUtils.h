#pragma once

#include <chrono>
#include <Columns/IColumn_fwd.h>
#include <Common/Logger_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block.h>
#include <Core/Names.h>
#include <Core/StreamingHandleErrorMode.h>
#include <Formats/FormatSettings.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/StorageID.h>
#include <Storages/IStorage_fwd.h>
#include <base/types.h>
#include <boost/circular_buffer.hpp>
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

namespace Kafka
{
struct RecordHeader;
}

class ColumnIndex;
class VirtualColumnsDescription;
class RemoteHostFilter;
struct KafkaSettings;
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
    UInt64 num_messages_skipped;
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
/// rebuilt from the parsed entries - the string to hand to the Kafka client in place of the original value.
/// Throws `UNACCEPTABLE_URL` for a broker the filter does not allow and `BAD_ARGUMENTS` for an entry
/// that is not an unambiguous `[scheme://]host[:port]`.
String validateBrokerList(const String & broker_list, const ContextPtr & context);

/// Checks the address of a connection of the Kafka client against the remote host filter, in the form in which
/// `validateBrokerList` checks the entries of the list of brokers, so a broker that is allowed in the list is also
/// allowed for its connection. The client has an IPv6 address without the brackets (`Kafka::parseBrokerAddress`
/// removes them, and the brokers name themselves without them in the metadata), while the filter is asked about
/// `[address]` and `[address]:port`. Throws `UNACCEPTABLE_URL` for an address the filter does not allow.
void checkBrokerAddress(const RemoteHostFilter & remote_host_filter, const String & host, UInt16 port);

SettingsChanges createSettingsAdjustments(KafkaSettings & kafka_settings, const String & schema_name);

bool checkDependencies(const StorageID & table_id, const ContextPtr& context);

/// The resolvable views a streaming insert into `table_id` reaches: the ready dependent views and, through each
/// materialized view's target table, their views. Empty while the dependent views are not ready. `context` must not
/// be a query context: its storage cache keeps resolving a name to the table it first resolved to.
std::vector<StoragePtr> getStreamingViews(const StorageID & table_id, const ContextPtr & context);

/// True if getStreamingViews(table_id, context) returns other storage objects than `views`. Holding `views` stops an
/// `Atomic` database from re-attaching one of them under the same UUID.
bool viewsChanged(const StorageID & table_id, const ContextPtr & context, const std::vector<StoragePtr> & views);

VirtualColumnsDescription createVirtuals(StreamingHandleErrorMode handle_error_mode);

/// Adds one row to `_headers.name` and `_headers.value`, and its position to `headers_indexes` for each of the `rows` (at least one).
void insertHeaders(
    const VectorWithMemoryTracking<Kafka::RecordHeader> & headers, size_t rows, MutableColumns & virtual_columns, ColumnIndex & headers_indexes);

/// The block of the virtual columns after `insertHeaders` for all messages.
Block makeVirtualBlock(const Block & virtual_header, MutableColumns && virtual_columns, ColumnIndex && headers_indexes);

/// Given the full write header and the Kafka virtual column mapping setting, splits columns into
/// those that should appear in the produced message payload and their positions in the original
/// header. When `map_virtual_columns_on_write` is `false`, the whole header is used as-is.
struct PayloadSplit
{
    Block format_header;
    std::vector<size_t> format_column_indices;
};
PayloadSplit splitPayloadColumns(const Block & header, bool map_virtual_columns_on_write);

/// Deadline for every offset commit of both engines. Far above
/// `offsets.commit.timeout.ms` (5000ms default), which bounds a broker's response to an OffsetCommit
/// rather than the case where no broker is reachable to send one to, so only an undeliverable commit
/// reaches this one.
inline constexpr auto COMMIT_TIMEOUT_MS = std::chrono::milliseconds{30000};
}
}
