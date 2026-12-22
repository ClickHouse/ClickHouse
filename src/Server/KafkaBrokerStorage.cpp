#if !defined(OS_WINDOWS)
#include <Access/Common/AccessFlags.h>
#include <Core/UUID.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/Session.h>
#include <Interpreters/executeQuery.h>
#include <Server/KafkaBroker.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageProxy.h>
#include <base/arithmeticOverflow.h>
#include <Common/QueryScope.h>
#include <Common/quoteString.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool enable_block_number_column;
    extern const MergeTreeSettingsBool enable_block_offset_column;
}

void KafkaBroker::validateTable() const
{
    const auto & id = endpoint.table;
    /// An acknowledged append needs a read on the writer to resolve its offset.
    session.sessionContext()->checkAccess(AccessType::SELECT, id);
    auto storage = DatabaseCatalog::instance().getTable(id, session.sessionContext());
    auto tree = castStorage<MergeTreeData>(storage, DeferredTable::Load);
    if (!tree || tree->merging_params.mode != MergeTreeData::MergingParams::Ordinary)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Kafka requires an ordinary MergeTree table");

    const auto settings = tree->getSettings();
    const auto metadata = tree->getInMemoryMetadataPtr(session.sessionContext(), false);
    if (metadata->hasPartitionKey() || !(*settings)[MergeTreeSetting::enable_block_number_column]
        || !(*settings)[MergeTreeSetting::enable_block_offset_column])
        throw Exception(ErrorCodes::INCORRECT_DATA, "Kafka requires one physical partition and persistent block numbers and offsets");

    /// Both directions use the same fixed `RowBinary` schema.
    for (const auto & [name, type] : std::initializer_list<std::pair<const char *, const char *>>{
             {"topic", "String"},
             {"partition_id", "Int32"},
             {"batch_id", "UUID"},
             {"ordinal", "UInt32"},
             {"timestamp_ms", "Int64"},
             {"key", "Nullable(String)"},
             {"value", "Nullable(String)"},
             {"headers", "Array(Tuple(String, Nullable(String)))"}})
    {
        if (metadata->getColumns().getPhysical(name).type->getName() != type)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Kafka column {} must have type {}", name, type);
    }
}

namespace
{
/// One insert per producer batch. Reserve the low bits for the original record
/// ordinal, so a merge or a change in physical row order cannot renumber records.
constexpr Int64 offsets_per_block = 1 << 20;

String query(Session & session, const String & sql)
{
    auto context = session.makeQueryContext();
    context->setCurrentQueryId("");
    auto scope = QueryScope::create(context);
    ReadBufferFromString input(sql);
    WriteBufferFromOwnString result;
    executeQuery(input, result, context, {});
    return std::move(result.str());
}

String positionExpression()
{
    return fmt::format("accurateCast(toInt128(_block_number) * {} + ordinal, 'Int64')", offsets_per_block);
}

void writeNullable(const std::optional<Kafka::RecordBytes> & value, WriteBuffer & out)
{
    writeBinary(!value, out);
    if (value)
        writeStringBinary(*value, out);
}

std::optional<Kafka::RecordBytes> readNullable(ReadBuffer & in)
{
    bool is_null;
    readBinary(is_null, in);
    if (is_null)
        return {};
    Kafka::RecordBytes value;
    readStringBinary(value, in);
    return value;
}
}

Int64 KafkaBroker::append(const String & topic, Int32 partition, const Kafka::Protocol::RecordBatch & batch)
{
    if (batch.records.empty() || batch.records.size() > offsets_per_block)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid Kafka batch size {}", batch.records.size());

    const auto id = UUIDHelpers::generateV4();
    WriteBufferFromOwnString out;
    /// Keep a whole producer batch in one synchronous input block, including
    /// when the session normally splits inserts into smaller blocks.
    writeString(
        fmt::format(
            "INSERT INTO {} (topic, partition_id, batch_id, ordinal, timestamp_ms, key, value, headers)"
            " SETTINGS async_insert=0, input_format_parallel_parsing=0, max_insert_block_size={},"
            " max_insert_block_size_bytes=0, input_format_max_block_size_bytes=0 FORMAT RowBinary\n",
            endpoint.table.getFullTableName(),
            offsets_per_block),
        out);
    UInt32 ordinal = 0;
    for (const auto & record : batch.records)
    {
        Int64 timestamp;
        if (record.offset_delta != static_cast<Int32>(ordinal))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Nonconsecutive Kafka batch offsets");
        if (common::addOverflow(batch.first_timestamp, record.timestamp_delta, timestamp))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Kafka timestamp overflow");

        writeStringBinary(topic, out);
        writeBinaryLittleEndian(partition, out);
        writeBinary(id, out);
        writeBinaryLittleEndian(ordinal++, out);
        writeBinaryLittleEndian(timestamp, out);
        writeNullable(record.key, out);
        writeNullable(record.value, out);
        writeVarUInt(record.headers.size(), out);
        for (const auto & header : record.headers)
        {
            writeStringBinary(header.key, out);
            writeNullable(header.value, out);
        }
    }
    query(session, out.str());

    /// `RETURNING` sees the input before part allocation. Look up the committed
    /// batch on the writer without waiting for earlier blocks on other replicas.
    const auto result = query(
        session,
        fmt::format(
            "SELECT min({}) FROM {} WHERE topic = {} AND partition_id = {} AND batch_id = '{}'"
            " HAVING count() = {} AND min(_block_number) = max(_block_number) FORMAT RowBinary",
            positionExpression(),
            endpoint.table.getFullTableName(),
            quoteString(topic),
            partition,
            id,
            ordinal));
    if (result.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Kafka batch {} did not commit as a single block", id);
    ReadBufferFromString in(result);
    Int64 base;
    readBinaryLittleEndian(base, in);
    assertEOF(in);
    return base;
}

std::pair<Int64, Int64> KafkaBroker::offsets(const String & topic, Int32 partition)
{
    const auto result = query(
        session,
        fmt::format(
            "SELECT minOrDefault({0}), maxOrDefault({0}) + (count() != 0) FROM {1} STREAM BOUNDED UNORDERED"
            " WHERE topic = {2} AND partition_id = {3} FORMAT RowBinary",
            positionExpression(),
            endpoint.table.getFullTableName(),
            quoteString(topic),
            partition));
    ReadBufferFromString in(result);
    Int64 first;
    Int64 end;
    readBinaryLittleEndian(first, in);
    readBinaryLittleEndian(end, in);
    assertEOF(in);
    return {first, end};
}

String KafkaBroker::fetch(const String & topic, Int32 partition, Int64 begin, Int64 end, size_t budget, bool allow_oversized)
{
    const auto rows = query(
        session,
        fmt::format(
            "SELECT {} AS pos, timestamp_ms, key, value, headers FROM {} STREAM BOUNDED UNORDERED"
            " WHERE topic = {} AND partition_id = {} AND pos >= {} AND pos < {} ORDER BY pos LIMIT 32 FORMAT RowBinary",
            positionExpression(),
            endpoint.table.getFullTableName(),
            quoteString(topic),
            partition,
            begin,
            end));
    ReadBufferFromString in(rows);
    Kafka::Protocol::Writer response;
    while (!in.eof())
    {
        Kafka::Protocol::RecordBatch batch;
        readBinaryLittleEndian(batch.base_offset, in);
        readBinaryLittleEndian(batch.first_timestamp, in);
        batch.max_timestamp = batch.first_timestamp;
        auto & record = batch.records.emplace_back();
        record.key = readNullable(in);
        record.value = readNullable(in);
        UInt64 count;
        readVarUInt(count, in);
        for (UInt64 i = 0; i < count; ++i)
        {
            auto & header = record.headers.emplace_back();
            readStringBinary(header.key, in);
            header.value = readNullable(in);
        }

        const size_t size = Kafka::Protocol::record_batch_header_size + Kafka::Protocol::recordWireSize(record);
        if (response.size() + size > budget && !(allow_oversized && response.size() == 0))
            break;
        batch.encode(response);
        if (response.size() >= budget)
            break;
    }
    return response.take();
}
}
#endif
