#include <Interpreters/ProfileEventsExt.h>
#include <Common/typeid_cast.h>
#include <Common/MemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Core/Block.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeDateTime.h>
#include <Interpreters/Context.h>
#include <Interpreters/TemporaryDataOnDisk.h>

#include "config.h"
#if USE_GPU
#include <GPU/GPUMemory.h>
#endif

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int UNEXPECTED_PACKET_FROM_SERVER;
}

namespace ProfileEvents
{

boost::intrusive_ptr<DB::DataTypeEnum8> TypeEnum = DB::make_intrusive<DB::DataTypeEnum8>(DB::DataTypeEnum8::Values{
    { "increment", static_cast<Int8>(INCREMENT)},
    { "gauge",     static_cast<Int8>(GAUGE)},
});

/// Put implementation here to avoid extra linking dependencies for clickhouse_common_io
void dumpToMapColumn(const Counters::Snapshot & counters, DB::IColumn * column, bool nonzero_only)
{
    if (!column)
        return;

    auto & column_map = typeid_cast<DB::ColumnMap &>(*column);

    auto & offsets = column_map.getNestedColumn().getOffsets();
    auto & tuple_column = column_map.getNestedData();
    auto & key_column = typeid_cast<DB::ColumnLowCardinality &>(tuple_column.getColumn(0));
    auto & value_column = typeid_cast<DB::ColumnUInt64 &>(tuple_column.getColumn(1));

    size_t size = 0;
    for (Event event = Event(0); event < Counters::num_counters; ++event)
    {
        UInt64 value = counters[event];

        if (nonzero_only && 0 == value)
            continue;

        std::string_view desc = getName(event);
        key_column.insertData(desc.data(), desc.size());
        value_column.getData().push_back(value);
        size++;
    }

    offsets.push_back(offsets.back() + size);
}

void dumpToMapColumn(const NonZeroCounters & counters, DB::IColumn & column)
{
    auto & column_map = typeid_cast<DB::ColumnMap &>(column);

    auto & offsets = column_map.getNestedColumn().getOffsets();
    auto & tuple_column = column_map.getNestedData();
    auto & key_column = typeid_cast<DB::ColumnLowCardinality &>(tuple_column.getColumn(0));
    auto & value_column = typeid_cast<DB::ColumnUInt64 &>(tuple_column.getColumn(1));

    for (const auto & [event, value] : counters)
    {
        std::string_view name = getName(event);
        key_column.insertData(name.data(), name.size());
        value_column.getData().push_back(value);
    }

    offsets.push_back(offsets.back() + counters.size());
}

/// Add records about provided non-zero ProfileEvents::Counters.
static void dumpProfileEvents(ProfileEventsSnapshot const & snapshot, DB::MutableColumns & columns, String const & host_name)
{
    size_t rows = 0;
    auto & name_column = columns[NAME_COLUMN_INDEX];
    auto & value_column = columns[VALUE_COLUMN_INDEX];
    for (Event event = Event(0); event < Counters::num_counters; ++event)
    {
        Int64 value = snapshot.counters[event];

        if (value == 0)
            continue;

        std::string_view desc = getName(event);
        name_column->insertData(desc);
        value_column->insert(value);
        rows++;
    }

    // Fill the rest of the columns with data
    for (size_t row = 0; row < rows; ++row)
    {
        size_t i = 0;
        columns[i]->insertData(host_name.data(), host_name.size());
        ++i;
        columns[i]->insert(static_cast<UInt64>(snapshot.current_time));
        ++i;
        columns[i]->insert(UInt64{snapshot.thread_id});
        ++i;
        columns[i]->insert(Type::INCREMENT);
        ++i;
    }
}

static void dumpMemoryTracker(ProfileEventsSnapshot const & snapshot, DB::MutableColumns & columns, String const & host_name)
{
    size_t i = 0;
    columns[i]->insertData(host_name.data(), host_name.size());
    ++i;
    columns[i]->insert(static_cast<UInt64>(snapshot.current_time));
    ++i;
    columns[i]->insert(static_cast<UInt64>(snapshot.thread_id));
    ++i;
    columns[i]->insert(Type::GAUGE);
    ++i;
    columns[i]->insertData(MemoryTracker::USAGE_EVENT_NAME, strlen(MemoryTracker::USAGE_EVENT_NAME));
    ++i;
    columns[i]->insert(snapshot.memory_usage);

    i = 0;
    columns[i]->insertData(host_name.data(), host_name.size());
    ++i;
    columns[i]->insert(static_cast<UInt64>(snapshot.current_time));
    ++i;
    columns[i]->insert(static_cast<UInt64>(snapshot.thread_id));
    ++i;
    columns[i]->insert(Type::GAUGE);
    ++i;
    columns[i]->insertData(MemoryTracker::PEAK_USAGE_EVENT_NAME, strlen(MemoryTracker::PEAK_USAGE_EVENT_NAME));
    ++i;
    columns[i]->insert(snapshot.peak_memory_usage);
}

#if USE_GPU
/// Only of a query that has taken device memory. Keep the names in sync with `ClientBase::onProfileEvents`.
static void dumpDeviceMemory(ProfileEventsSnapshot const & snapshot, const DB::GPU::QueryDeviceMemoryUsage & usage, DB::MutableColumns & columns, String const & host_name)
{
    if (usage.peak == 0)
        return;

    for (const auto & [name, value] : {std::pair<std::string_view, Int64>{"GPUMemoryUsage", usage.current}, {"GPUMemoryPeakUsage", usage.peak}})
    {
        size_t i = 0;
        columns[i++]->insertData(host_name.data(), host_name.size());
        columns[i++]->insert(static_cast<UInt64>(snapshot.current_time));
        columns[i++]->insert(static_cast<UInt64>(snapshot.thread_id));
        columns[i++]->insert(Type::GAUGE);
        columns[i++]->insertData(name.data(), name.size());
        columns[i]->insert(value);
    }
}
#endif

static void dumpTempDataOnDiskUsage(ProfileEventsSnapshot const & snapshot, DB::MutableColumns & columns, String const & host_name)
{
    size_t i = 0;
    columns[i]->insertData(host_name.data(), host_name.size());
    ++i;
    columns[i]->insert(static_cast<UInt64>(snapshot.current_time));
    ++i;
    columns[i]->insert(static_cast<UInt64>(snapshot.thread_id));
    ++i;
    columns[i]->insert(Type::GAUGE);
    ++i;
    columns[i]->insertData(DB::TemporaryDataOnDiskScope::USAGE_EVENT_NAME, strlen(DB::TemporaryDataOnDiskScope::USAGE_EVENT_NAME));
    ++i;
    columns[i]->insert(snapshot.temp_data_on_disk_usage);
}

void subtractIncrements(DB::Block & block, Event event, UInt64 & amount)
{
    using namespace DB;

    if (amount == 0 || block.rows() == 0)
        return;

    const auto & types = typeid_cast<const ColumnInt8 &>(*block.getByName("type").column).getData();
    const auto & names = typeid_cast<const ColumnString &>(*block.getByName("name").column);
    auto & value_column = block.getByName("value").column;
    auto mutable_values = IColumn::mutate(std::move(value_column));
    auto & values = typeid_cast<ColumnInt64 &>(*mutable_values).getData();

    const std::string_view event_name = getName(event);
    for (size_t row = 0; row < values.size() && amount != 0; ++row)
    {
        if (types[row] != Type::INCREMENT || values[row] <= 0 || names.getDataAt(row) != event_name)
            continue;

        const UInt64 subtracted = std::min(static_cast<UInt64>(values[row]), amount);
        values[row] -= static_cast<Int64>(subtracted);
        amount -= subtracted;
    }

    value_column = std::move(mutable_values);
}

DB::Block getSampleBlock()
{
    using namespace DB;
    static const NamesAndTypesList column_names_and_types = {
        {"host_name", make_intrusive<DataTypeString>()},
        {"current_time", make_intrusive<DataTypeDateTime>()},
        {"thread_id", make_intrusive<DataTypeUInt64>()},
        {"type", TypeEnum},
        {"name", make_intrusive<DataTypeString>()},
        {"value", make_intrusive<DataTypeInt64>()},
    };

    ColumnsWithTypeAndName temp_columns;
    for (auto const & name_and_type : column_names_and_types)
        temp_columns.emplace_back(name_and_type.type, name_and_type.name);

    return Block(std::move(temp_columns));
}

void checkBlockStructure(const DB::Block & block)
{
    using namespace DB;

    static const Block sample_block = getSampleBlock();

    /// Not `blocksHaveEqualStructure`: a sparse column of the expected type is as unusable for the
    /// consumers as a column of another type.
    if (!blocksHaveIdenticalStructure(sample_block, block))
        throw Exception(
            ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "Unexpected structure of a block with profile events: {}, expected: {}",
            block.dumpStructure(),
            sample_block.dumpStructure());
}

DB::Block getProfileEvents(
    const String & host_name,
    DB::InternalProfileEventsQueuePtr profile_queue,
    ThreadIdToCountersSnapshot & last_sent_snapshots)
{
    using namespace DB;

    if (!CurrentThread::isInitialized())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "CurrentThread is not initialized");

    auto thread_group = CurrentThread::getGroup();

    if (!thread_group)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Current thread is not attached to any thread group");

    /// Charge the interval during which memory was held without any allocation or free, so that the
    /// `MemoryCredits` events streamed to the client are as up to date as the ones logged in
    /// `system.query_log`. The monotonic timestamp update inside `takeMemoryCreditsDelta` charges every elapsed
    /// interval exactly once, so this periodic flush neither double-counts nor conflicts with the
    /// allocation-driven updates and with the final flush in `QueryStatus::getInfo`.
    thread_group->memory_tracker.flushMemoryCredits();

    ThreadIdToCountersSnapshot new_snapshots;

    ProfileEventsSnapshot group_snapshot;
    {
        group_snapshot.thread_id = 0;
        group_snapshot.current_time = time(nullptr);
        group_snapshot.memory_usage = thread_group->memory_tracker.get();
        group_snapshot.peak_memory_usage = thread_group->memory_tracker.getPeak();
        group_snapshot.temp_data_on_disk_usage = 0;
        if (auto query_context = thread_group->query_context.lock())
        {
            /// Report only the per-query scope (not the root scope, which would aggregate across all queries).
            auto temp_data_on_disk = query_context->getTempDataOnDisk();
            auto shared_temp_data_on_disk = query_context->getSharedTempDataOnDisk();
            if (temp_data_on_disk && temp_data_on_disk != shared_temp_data_on_disk)
                group_snapshot.temp_data_on_disk_usage = static_cast<Int64>(temp_data_on_disk->currentCompressedSize());
        }
        auto group_counters = thread_group->performance_counters.getPartiallyAtomicSnapshot();
        auto prev_group_snapshot = last_sent_snapshots.find(0);
        group_snapshot.counters =
            prev_group_snapshot != last_sent_snapshots.end()
            ? CountersIncrement(group_counters, prev_group_snapshot->second)
            : CountersIncrement(group_counters);
        new_snapshots.emplace(0, std::move(group_counters));
    }
    last_sent_snapshots = std::move(new_snapshots);

    auto block = getSampleBlock();
    MutableColumns columns = block.mutateColumns();

    dumpProfileEvents(group_snapshot, columns, host_name);
    dumpMemoryTracker(group_snapshot, columns, host_name);
    dumpTempDataOnDiskUsage(group_snapshot, columns, host_name);
#if USE_GPU
    dumpDeviceMemory(group_snapshot, DB::GPU::QueryDeviceMemory::instance().usageOf(*thread_group), columns, host_name);
#endif

    Block curr_block;

    /// profile_queue may be null if send_profile_events was enabled via SQL SETTINGS clause
    /// after the queue creation decision was already made during connection setup.
    while (profile_queue && profile_queue->tryPop(curr_block))
    {
        /// The blocks of the queue are the packets of other servers. They are checked where they are
        /// received (see `Connection::receiveProfileEvents`), but the columns are appended below by position
        /// and without a check of their types, so whatever has put a block into the queue, it must fit.
        checkBlockStructure(curr_block);

        auto curr_columns = curr_block.getColumns();
        for (size_t j = 0; j < curr_columns.size(); ++j)
            columns[j]->insertRangeFrom(*curr_columns[j], 0, curr_columns[j]->size());
    }

    bool empty = columns[0]->empty();
    if (!empty)
        block.setColumns(std::move(columns));

    return block;
}

}
