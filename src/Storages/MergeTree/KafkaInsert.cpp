#include <Storages/MergeTree/KafkaInsert.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <Functions/UUIDv7Utils.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/InsertDeduplication.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/logger_useful.h>

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 insert_keeper_max_retries;
    extern const SettingsUInt64 insert_keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 insert_keeper_retry_max_backoff_ms;
}

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int UNFINISHED;
}

namespace
{
constexpr Int64 ms_per_day = 86400 * 1000;
}

void checkKafkaColumns(const NamesAndTypesList & columns)
{
    for (const auto & [name, type] : std::initializer_list<std::pair<const char *, const char *>>{
             {"topic", "String"},
             {"partition_id", "Int32"},
             {"batch_id", "UUID"},
             {"ordinal", "UInt32"},
             {"timestamp_ms", "Int64"},
             {"inserted_at", "DateTime64(3, 'UTC')"},
             {"key", "Nullable(String)"},
             {"value", "Nullable(String)"},
             {"headers", "Array(Tuple(String, Nullable(String)))"}})
    {
        const auto column = columns.tryGetByName(name);
        if (!column || column->type->getName() != type)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Kafka column {} must have type {}", name, type);
    }
}

String KafkaDay::path(const String & table_path)
{
    return zkutil::joinZooKeeperPath(table_path, "kafka_day");
}

template <typename KeeperPtr>
KafkaDay KafkaDay::get(const KeeperPtr & keeper, const String & table_path, Int64 unix_ms)
{
    const Int64 today = unix_ms / ms_per_day;
    const auto day_path = path(table_path);
    while (true)
    {
        String data;
        Coordination::Stat stat;
        if (!keeper->tryGet(day_path, data, &stat))
        {
            keeper->createIfNotExists(day_path, toString(today));
            continue;
        }
        const auto number = parse<Int64>(data);
        if (number >= today)
            return {number, stat.version};

        /// From now on nobody can commit to the previous days.
        const auto code = keeper->trySet(day_path, toString(today), stat.version, &stat);
        if (code == Coordination::Error::ZOK)
            return {today, stat.version};
        if (code != Coordination::Error::ZBADVERSION && code != Coordination::Error::ZNONODE)
            throw Coordination::Exception::fromPath(code, day_path);
    }
}

template KafkaDay KafkaDay::get(const zkutil::ZooKeeperPtr &, const String &, Int64);
template KafkaDay KafkaDay::get(const ZooKeeperWithFaultInjectionPtr &, const String &, Int64);

Int64 KafkaDay::clamp(Int64 unix_ms) const
{
    return std::max(unix_ms, number * ms_per_day);
}

void KafkaDay::addCheck(const String & table_path, Int64 block_number, Coordination::Requests & ops) const
{
    if (block_number >= kafka_blocks_per_day)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Block number {} is too large for a Kafka offset", block_number);
    ops.push_back(zkutil::makeCheckRequest(path(table_path), version));
}

UUID makeKafkaBatchId(Int64 unix_ms)
{
    auto id = UUIDHelpers::generateV4();
    UUIDv7Utils::setTimestampAndVersion(id, unix_ms);
    return id;
}

KafkaInsert::KafkaInsert(String table_path_, const KafkaDay & day_, Int64 unix_ms_)
    : table_path(std::move(table_path_))
    , day(day_)
    , unix_ms(day.clamp(unix_ms_))
    , batch_id(makeKafkaBatchId(unix_ms))
{
}

void KafkaInsert::beforeSplit(Block & block) const
{
    checkKafkaColumns(block.getNamesAndTypesList());
    auto & inserted_at = block.getByName("inserted_at");
    inserted_at.column = inserted_at.type->createColumnConst(block.rows(), DecimalField<DateTime64>(unix_ms, 3))->convertToFullColumnIfConst();
}

void KafkaInsert::beforeWrite(Block & block) const
{
    const size_t rows = block.rows();
    auto & id = block.getByName("batch_id");
    id.column = id.type->createColumnConst(rows, batch_id)->convertToFullColumnIfConst();

    /// `INSERT SELECT` can have sparse columns.
    const auto topic_column = removeSpecialRepresentations(block.getByName("topic").column->convertToFullColumnIfConst());
    const auto partition_column = removeSpecialRepresentations(block.getByName("partition_id").column->convertToFullColumnIfConst());
    const auto & topics = assert_cast<const ColumnString &>(*topic_column);
    const auto & partitions = assert_cast<const ColumnInt32 &>(*partition_column).getData();
    auto ordinals = ColumnUInt32::create(rows);
    MapWithMemoryTracking<std::pair<std::string_view, Int32>, UInt32> next;
    auto current = next.end();
    for (size_t i = 0; i < rows; ++i)
    {
        const std::pair key{topics.getDataAt(i), partitions[i]};
        /// Neighbors often have the same key.
        if (current == next.end() || current->first != key)
            current = next.try_emplace(key, 0).first;
        ordinals->getData()[i] = current->second++;
        if (current->second > kafka_offsets_per_block)
            throw Exception(ErrorCodes::INCORRECT_DATA, "An insert has more than {} records of one Kafka partition in a block", kafka_offsets_per_block);
    }
    block.getByName("ordinal").column = std::move(ordinals);
}

void KafkaInsert::addOperations(Int64 block_number, size_t, Coordination::Requests & ops)
{
    day.addCheck(table_path, block_number, ops);
}

void KafkaInsert::onConflict()
{
    throw Exception(ErrorCodes::UNFINISHED, "A new day has begun for the Kafka table during the insert. Repeat it, this block was not inserted");
}

VectorWithMemoryTracking<Chunk> splitKafkaInsert(const Block & block, DeduplicationInfo & deduplication_info)
{
    deduplication_info.ignoreDataHashes();
    VectorWithMemoryTracking<Chunk> result;
    /// With a token it must stay whole: the parts would be duplicates of each other.
    if (block.rows() <= static_cast<size_t>(kafka_offsets_per_block) || !deduplication_info.isDisabled())
        return result;
    for (size_t begin = 0; begin < block.rows(); begin += kafka_offsets_per_block)
    {
        const auto rows = block.cloneWithCutColumns(begin, std::min<size_t>(kafka_offsets_per_block, block.rows() - begin));
        auto & piece = result.emplace_back(rows.getColumns(), rows.rows());
        piece.getChunkInfos().add(deduplication_info.cloneSelf());
    }
    return result;
}

std::shared_ptr<IInsertCommitParticipant> startKafkaInsert(
    const String & table_path,
    const std::function<zkutil::ZooKeeperPtr()> & get_session,
    const ZooKeeperWithFaultInjectionPtr & zookeeper,
    const ContextPtr & context,
    Block & block,
    DeduplicationInfo & deduplication_info)
{
    const auto & settings = context->getSettingsRef();
    std::shared_ptr<IInsertCommitParticipant> result;
    ZooKeeperRetriesControl retries(
        "startKafkaInsert",
        getLogger("KafkaInsert"),
        {settings[Setting::insert_keeper_max_retries],
         settings[Setting::insert_keeper_retry_initial_backoff_ms],
         settings[Setting::insert_keeper_retry_max_backoff_ms],
         context->getProcessListElement()});
    retries.retryLoop([&]
    {
        zookeeper->setKeeper(get_session());
        const Int64 unix_ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
        result = std::make_shared<KafkaInsert>(table_path, KafkaDay::get(zookeeper, table_path, unix_ms), unix_ms);
    });
    deduplication_info.setPrepareRows([result](Block & rows) { result->beforeSplit(rows); });
    result->beforeSplit(block);
    return result;
}
}
