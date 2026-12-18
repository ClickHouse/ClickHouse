#include "config.h"

#if USE_LANCE

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Processors/Formats/Impl/ArrowGeoTypes.h>
#include <Processors/Formats/Impl/ArrowIPC/ArrowIPCBlockInputFormat.h>
#include <Processors/Formats/Impl/ArrowIPC/RecordBatchDecoder.h>
#include <Storages/ObjectStorage/DataLakes/Lance/LanceReadSource.h>
#include <Storages/VirtualColumnUtils.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>

#include <fmt/format.h>

#include <limits>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

namespace ProfileEvents
{
extern const Event LanceBatchesRead;
extern const Event LanceRowsRead;
extern const Event LanceReadBytes;
extern const Event LanceLocalReadBytes;
extern const Event LanceS3ReadBytes;
extern const Event LanceArrowConvertMicroseconds;
extern const Event LanceBatchSourcesActive;
extern const Event LanceArrowFieldMappingsBuilt;
extern const Event LanceProducerTasks;
extern const Event LanceScanSchemaExports;
extern const Event LanceQueuePushBatches;
extern const Event LanceQueuePopBatches;
extern const Event LanceQueuePushWaitMicroseconds;
extern const Event LanceQueuePopWaitMicroseconds;
extern const Event LanceQueuePeakBatches;
extern const Event LanceQueuePeakBytes;
extern const Event LanceProducerEOF;
extern const Event LanceProducerErrors;
extern const Event LanceProducerCancels;
extern const Event LanceGlobalLimitTruncatedRows;
extern const Event LanceScansCancelledByLimit;
}

namespace CurrentMetrics
{
extern const Metric LanceQueuedBatches;
extern const Metric LanceQueuedBytes;
extern const Metric LanceInFlightBatches;
extern const Metric LanceInFlightBytes;
}

namespace DB
{
namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int INCORRECT_DATA;
extern const int LOGICAL_ERROR;
extern const int QUERY_WAS_CANCELLED;
}
}

namespace DB::Lance
{

ReadCancellation::ReadCancellation(const ContextPtr & context)
    : cancel_handle(std::make_shared<CancelHandle>())
{
    if (!context)
        return;

    const auto query_status = context->getProcessListElementSafe();
    if (!query_status)
        return;

    query_cancel_callback
        = std::make_unique<StopCallback>(query_status->getCancellationToken(), [handle = cancel_handle] { handle->requestCancel(); });
}

void ReadCancellation::requestCancel() noexcept
{
    cancel_handle->requestCancel();
}

namespace
{

class ScanBatchProvider final : public BatchProvider
{
public:
    explicit ScanBatchProvider(Scan scan_)
        : scan(std::move(scan_))
    {
    }

    std::optional<Scan::Batch> nextBatch() override { return scan.nextBatch(); }
    void releaseBatch(UInt64 bytes) noexcept override { scan.releaseBatch(bytes); }
    void requestCancel() noexcept override { scan.requestCancel(); }
    [[nodiscard]] const ArrowSchemaPtr & schema() const override { return scan.schema(); }
    [[nodiscard]] Scan::Stats stats() const noexcept override { return scan.stats(); }

private:
    Scan scan;
};

}

ScanCoordinator::Batch::Batch(
    std::shared_ptr<ScanCoordinator> coordinator_, ExportedBatch record_batch_, UInt64 rows_, UInt64 bytes_)
    : coordinator(std::move(coordinator_))
    , record_batch(std::move(record_batch_))
    , batch_rows(rows_)
    , batch_bytes(bytes_)
{
}

ScanCoordinator::Batch::Batch(Batch && other) noexcept
    : coordinator(std::move(other.coordinator))
    , record_batch(std::move(other.record_batch))
    , batch_rows(std::exchange(other.batch_rows, 0))
    , batch_bytes(std::exchange(other.batch_bytes, 0))
{
}

ScanCoordinator::Batch & ScanCoordinator::Batch::operator=(Batch && other) noexcept
{
    if (this != &other)
    {
        release();
        coordinator = std::move(other.coordinator);
        record_batch = std::move(other.record_batch);
        batch_rows = std::exchange(other.batch_rows, 0);
        batch_bytes = std::exchange(other.batch_bytes, 0);
    }
    return *this;
}

ScanCoordinator::Batch::~Batch()
{
    release();
}

void ScanCoordinator::Batch::release() noexcept
{
    /// Frees the buffers of the producer without crediting the query, see `ExportedBatch::reset`.
    record_batch.reset();
    if (coordinator)
    {
        coordinator->releaseBatch(batch_bytes);
        coordinator.reset();
    }
    batch_rows = 0;
    batch_bytes = 0;
}

std::shared_ptr<ScanCoordinator>
ScanCoordinator::create(DatasetHandle dataset, ScanDescription scan_description, ReadCancellationPtr cancellation)
{
    if (!cancellation)
        cancellation = std::make_shared<ReadCancellation>(nullptr);
    const bool use_s3 = dataset.options().use_s3;
    auto provider = std::make_unique<ScanBatchProvider>(dataset.planScan(scan_description, cancellation->handle()));
    return std::shared_ptr<ScanCoordinator>(
        new ScanCoordinator(std::move(provider), use_s3, scan_description.limit, std::move(cancellation)));
}

std::shared_ptr<ScanCoordinator> ScanCoordinator::createWithProvider(
    std::unique_ptr<BatchProvider> provider, bool use_s3, std::optional<UInt64> row_limit, ReadCancellationPtr cancellation)
{
    if (!provider)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Lance scan coordinator requires a batch provider");
    if (!cancellation)
        cancellation = std::make_shared<ReadCancellation>(nullptr);
    return std::shared_ptr<ScanCoordinator>(new ScanCoordinator(std::move(provider), use_s3, row_limit, std::move(cancellation)));
}

ScanCoordinator::ScanCoordinator(
    std::unique_ptr<BatchProvider> provider_, bool use_s3_, std::optional<UInt64> row_limit, ReadCancellationPtr cancellation_)
    : cancellation(std::move(cancellation_))
    , use_s3(use_s3_)
    , provider(std::move(provider_))
    , has_row_limit(row_limit.has_value())
    , remaining_rows(row_limit.value_or(std::numeric_limits<UInt64>::max()))
{
    refreshCurrentMetrics();
}

ScanCoordinator::~ScanCoordinator()
{
    cancel();
    accountStatsOnce();
    clearCurrentMetrics();
    std::lock_guard lock(state_mutex);
    current_state = State::Closed;
}

std::optional<ScanCoordinator::Batch> ScanCoordinator::nextBatch()
{
    /// Batches belong to the Rust producer, which runs outside of any query, so they are imported,
    /// sliced, and dropped here without charging or crediting the query. See `Batch::release`.
    MemoryTrackerBlockerInThread blocker(VariableContext::User);

    std::optional<Scan::Batch> next;
    while (true)
    {
        {
            std::lock_guard lock(state_mutex);
            if (current_state != State::Running)
                return std::nullopt;
        }

        try
        {
            next = provider->nextBatch();
        }
        catch (...)
        {
            refreshCurrentMetrics();
            bool propagate = false;
            {
                std::lock_guard lock(state_mutex);
                /// Another consumer may have observed the natural end of the data while this one was failing
                /// to take a batch: the batch is lost, so the failure must not be suppressed.
                if (current_state == State::Running || (current_state == State::Ended && reached_end_of_data))
                {
                    current_state = State::Failed;
                    first_exception = std::current_exception();
                    propagate = true;
                }
            }
            provider->requestCancel();
            if (propagate)
                std::rethrow_exception(first_exception);
            return std::nullopt;
        }
        refreshCurrentMetrics();

        if (!next)
        {
            /// The Rust producer records an error before publishing its single error message.
            /// A different consumer can observe channel close immediately after that message
            /// is claimed; it must not win the race and replace `Failed` with `Ended`.
            if (provider->stats().producer_error != 0)
                return std::nullopt;
            {
                std::lock_guard lock(state_mutex);
                if (current_state == State::Running)
                {
                    current_state = State::Ended;
                    reached_end_of_data = true;
                }
            }
            accountStatsOnce();
            return std::nullopt;
        }

        /// An empty batch is not the end of the data: e.g. a fragment with deletion vectors can yield an
        /// empty batch followed by the surviving rows. Skip it and keep reading.
        if (next->rows != 0)
            break;
        releaseBatch(next->bytes);
    }

    const UInt64 claimed_rows = claimRows(next->rows);
    if (claimed_rows == 0)
    {
        provider->releaseBatch(next->bytes);
        finishAtLimit();
        return std::nullopt;
    }

    auto record_batch = std::move(next->record_batch);
    if (claimed_rows < next->rows)
    {
        ProfileEvents::increment(ProfileEvents::LanceGlobalLimitTruncatedRows, next->rows - claimed_rows);
        record_batch.truncate(claimed_rows);
    }

    if (has_row_limit && remaining_rows.load(std::memory_order_acquire) == 0)
        finishAtLimit();

    return Batch(shared_from_this(), std::move(record_batch), claimed_rows, next->bytes);
}

UInt64 ScanCoordinator::claimRows(UInt64 rows)
{
    if (!has_row_limit)
        return rows;

    UInt64 remaining = remaining_rows.load(std::memory_order_acquire);
    while (remaining != 0)
    {
        const UInt64 claimed = std::min(rows, remaining);
        if (remaining_rows.compare_exchange_weak(remaining, remaining - claimed, std::memory_order_acq_rel, std::memory_order_acquire))
            return claimed;
    }
    return 0;
}

void ScanCoordinator::finishAtLimit() noexcept
{
    {
        std::lock_guard lock(state_mutex);
        if (current_state != State::Running)
            return;
        current_state = State::Ended;
    }
    provider->requestCancel();
    ProfileEvents::increment(ProfileEvents::LanceScansCancelledByLimit);
    refreshCurrentMetrics();
    accountStatsOnce();
}

void ScanCoordinator::cancel() noexcept
{
    {
        std::lock_guard lock(state_mutex);
        if (current_state != State::Running)
            return;
        current_state = State::Cancelled;
    }
    cancellation->requestCancel();
    provider->requestCancel();
    refreshCurrentMetrics();
}

ScanCoordinator::State ScanCoordinator::state() const
{
    std::lock_guard lock(state_mutex);
    return current_state;
}

void ScanCoordinator::releaseBatch(UInt64 bytes) noexcept
{
    provider->releaseBatch(bytes);
    refreshCurrentMetrics();
}

void ScanCoordinator::accountStatsOnce() noexcept
{
    if (stats_accounted.exchange(true, std::memory_order_acq_rel))
        return;
    const auto stats = provider->stats();
    ProfileEvents::increment(ProfileEvents::LanceProducerTasks, stats.producer_tasks);
    ProfileEvents::increment(ProfileEvents::LanceScanSchemaExports, stats.schema_exports);
    ProfileEvents::increment(ProfileEvents::LanceQueuePushBatches, stats.queue_push_batches);
    ProfileEvents::increment(ProfileEvents::LanceQueuePopBatches, stats.queue_pop_batches);
    ProfileEvents::increment(ProfileEvents::LanceQueuePushWaitMicroseconds, stats.queue_push_wait_microseconds);
    ProfileEvents::increment(ProfileEvents::LanceQueuePopWaitMicroseconds, stats.consumer_pop_wait_microseconds);
    ProfileEvents::increment(ProfileEvents::LanceQueuePeakBatches, stats.queue_peak_batches);
    ProfileEvents::increment(ProfileEvents::LanceQueuePeakBytes, stats.queue_peak_bytes);
    ProfileEvents::increment(ProfileEvents::LanceProducerEOF, stats.producer_eof);
    ProfileEvents::increment(ProfileEvents::LanceProducerErrors, stats.producer_error);
    ProfileEvents::increment(ProfileEvents::LanceProducerCancels, stats.producer_cancel);
}

void ScanCoordinator::refreshCurrentMetrics() noexcept
{
    const auto stats = provider->stats();
    std::lock_guard lock(current_metrics_mutex);
    const auto update = [](CurrentMetrics::Metric metric, UInt64 current, UInt64 & reported)
    {
        CurrentMetrics::add(metric, static_cast<CurrentMetrics::Value>(current) - static_cast<CurrentMetrics::Value>(reported));
        reported = current;
    };
    update(CurrentMetrics::LanceQueuedBatches, stats.queued_batches, reported_current_metrics.queued_batches);
    update(CurrentMetrics::LanceQueuedBytes, stats.queued_bytes, reported_current_metrics.queued_bytes);
    update(CurrentMetrics::LanceInFlightBatches, stats.in_flight_batches, reported_current_metrics.in_flight_batches);
    update(CurrentMetrics::LanceInFlightBytes, stats.in_flight_bytes, reported_current_metrics.in_flight_bytes);
}

void ScanCoordinator::clearCurrentMetrics() noexcept
{
    std::lock_guard lock(current_metrics_mutex);
    CurrentMetrics::sub(CurrentMetrics::LanceQueuedBatches, reported_current_metrics.queued_batches);
    CurrentMetrics::sub(CurrentMetrics::LanceQueuedBytes, reported_current_metrics.queued_bytes);
    CurrentMetrics::sub(CurrentMetrics::LanceInFlightBatches, reported_current_metrics.in_flight_batches);
    CurrentMetrics::sub(CurrentMetrics::LanceInFlightBytes, reported_current_metrics.in_flight_bytes);
    reported_current_metrics.queued_batches = 0;
    reported_current_metrics.queued_bytes = 0;
    reported_current_metrics.in_flight_batches = 0;
    reported_current_metrics.in_flight_bytes = 0;
}

namespace
{

[[noreturn]] void throwUnsupportedNull(const String & path, const IDataType & type)
{
    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Lance column '{}' contains NULL values that cannot be represented by ClickHouse type '{}'",
        path,
        type.getName());
}

[[noreturn]] void throwMalformedArray(const String & path, std::string_view reason)
{
    throw Exception(ErrorCodes::INCORRECT_DATA, "Lance column '{}' has a malformed Arrow array: {}", path, reason);
}

/// The rows of an exported array are addressed by their logical index, before the offset of the array is applied.
/// `active_rows`, when set, has an element per row of the range being validated: the rows that are not active (e.g.
/// are below a null struct) may hold anything.
using ActiveRows = std::vector<UInt8>;

const ::ArrowArray & childArray(const ::ArrowArray & array, size_t index, const String & path)
{
    if (array.n_children < 0 || index >= static_cast<size_t>(array.n_children) || !array.children || !array.children[index])
        throwMalformedArray(path, fmt::format("child {} is missing", index));
    return *array.children[index];
}

bool isNullAt(const ::ArrowArray & array, Int64 row)
{
    if (array.null_count == 0 || array.n_buffers < 1 || !array.buffers || !array.buffers[0])
        return false;
    const auto position = static_cast<UInt64>(array.offset + row);
    const auto * validity = static_cast<const UInt8 *>(array.buffers[0]);
    return !((validity[position / 8] >> (position % 8)) & 1);
}

bool hasActiveNulls(const ::ArrowArray & array, Int64 begin, Int64 length, const ActiveRows * active_rows)
{
    if (array.null_count == 0)
        return false;
    for (Int64 row = 0; row < length; ++row)
    {
        if ((!active_rows || (*active_rows)[row]) && isNullAt(array, begin + row))
            return true;
    }
    return false;
}

/// The rows of the child of a list (or map) array that the active, non-null rows [begin, begin + length) reference.
struct ListChildRange
{
    Int64 begin = 0;
    Int64 length = 0;
    /// Unset when every row of the range is referenced.
    std::optional<ActiveRows> active_rows;
};

ListChildRange getListChildRange(
    const ::ArrowArray & array, bool large_offsets, Int64 begin, Int64 length, const ActiveRows * active_rows, const String & path)
{
    if (array.n_buffers < 2 || !array.buffers || !array.buffers[1])
        throwMalformedArray(path, "the offsets are missing");

    const auto offset_at = [&](Int64 row) -> Int64
    {
        const auto position = array.offset + row;
        return large_offsets ? static_cast<const Int64 *>(array.buffers[1])[position]
                             : static_cast<const Int32 *>(array.buffers[1])[position];
    };

    ListChildRange result;
    result.begin = offset_at(begin);
    const Int64 end = offset_at(begin + length);
    if (result.begin < 0 || end < result.begin)
        throwMalformedArray(path, "the offsets are not monotonic");
    result.length = end - result.begin;

    if (array.null_count == 0 && !active_rows)
        return result;

    auto & child_active_rows = result.active_rows.emplace(static_cast<size_t>(result.length), 0);
    for (Int64 row = 0; row < length; ++row)
    {
        const Int64 row_begin = offset_at(begin + row);
        const Int64 row_end = offset_at(begin + row + 1);
        if (row_begin < result.begin || row_end < row_begin || row_end > end)
            throwMalformedArray(path, "the offsets are not monotonic");
        if ((active_rows && !(*active_rows)[row]) || isNullAt(array, begin + row))
            continue;
        std::fill(child_active_rows.begin() + (row_begin - result.begin), child_active_rows.begin() + (row_end - result.begin), 1);
    }
    return result;
}

void validateArrayNullability(
    const ArrowIPC::ArrowField & field,
    const ::ArrowArray & array,
    Int64 begin,
    Int64 length,
    const DataTypePtr & type,
    const String & path,
    const ActiveRows * active_rows);

void validateListNullability(
    const ArrowIPC::ArrowField & field,
    const ::ArrowArray & array,
    Int64 begin,
    Int64 length,
    const DataTypePtr & type,
    const String & path,
    const ActiveRows * active_rows)
{
    if (hasActiveNulls(array, begin, length, active_rows))
        throwUnsupportedNull(path, *type);

    const auto * array_type = dynamic_cast<const DataTypeArray *>(removeNullable(type).get());
    if (!array_type)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Lance column '{}' has Arrow list type but ClickHouse type '{}'", path, type->getName());
    if (field.type.children.size() != 1)
        throwMalformedArray(path, "a list must have one child field");

    const auto & element_field = field.type.children.front();
    const auto & child = childArray(array, 0, path);
    if (field.type.kind == ArrowIPC::TypeKind::FixedSizeList)
    {
        const Int64 list_size = field.type.list_size;
        if (list_size < 0)
            throwMalformedArray(path, "the list size is negative");

        std::optional<ActiveRows> child_active_rows;
        if (array.null_count != 0 || active_rows)
        {
            child_active_rows.emplace(static_cast<size_t>(length * list_size), 0);
            for (Int64 row = 0; row < length; ++row)
            {
                if ((active_rows && !(*active_rows)[row]) || isNullAt(array, begin + row))
                    continue;
                std::fill(
                    child_active_rows->begin() + row * list_size, child_active_rows->begin() + (row + 1) * list_size, 1);
            }
        }
        validateArrayNullability(
            element_field,
            child,
            (array.offset + begin) * list_size,
            length * list_size,
            array_type->getNestedType(),
            path + "[]",
            child_active_rows ? &*child_active_rows : nullptr);
        return;
    }

    const auto range = getListChildRange(array, field.type.kind == ArrowIPC::TypeKind::LargeList, begin, length, active_rows, path);
    validateArrayNullability(
        element_field,
        child,
        range.begin,
        range.length,
        array_type->getNestedType(),
        path + "[]",
        range.active_rows ? &*range.active_rows : nullptr);
}

void validateStructNullability(
    const ArrowIPC::ArrowField & field,
    const ::ArrowArray & array,
    Int64 begin,
    Int64 length,
    const DataTypePtr & type,
    const String & path,
    const ActiveRows * active_rows)
{
    if (hasActiveNulls(array, begin, length, active_rows) && !type->isNullable())
        throwUnsupportedNull(path, *type);

    const auto * tuple_type = dynamic_cast<const DataTypeTuple *>(removeNullable(type).get());
    if (!tuple_type)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Lance column '{}' has Arrow struct type but ClickHouse type '{}'", path, type->getName());
    }

    ActiveRows child_active_rows(static_cast<size_t>(length));
    for (Int64 row = 0; row < length; ++row)
        child_active_rows[row] = (!active_rows || (*active_rows)[row]) && !isNullAt(array, begin + row);

    /// The fields are matched with the elements of the `Tuple` as the decoder matches them (`ArrowIPC::tupleElementHints`):
    /// by position, if the struct has field names that a named `Tuple` cannot have (it is read as an unnamed `Tuple`)
    /// or the `Tuple` is unnamed, and by name otherwise.
    const bool by_position = field.type.positional_fields || !tuple_type->hasExplicitNames();
    for (size_t index = 0; index < field.type.children.size(); ++index)
    {
        const auto & child_field = field.type.children[index];
        const String child_name = by_position ? std::to_string(index + 1) : child_field.name;

        std::optional<size_t> position;
        if (!by_position)
            position = tuple_type->tryGetPositionByName(child_field.name);
        else if (index < tuple_type->getElements().size())
            position = index;

        if (!position)
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Lance struct field '{}.{}' is missing from ClickHouse type '{}'",
                path,
                child_name,
                type->getName());
        }

        validateArrayNullability(
            child_field,
            childArray(array, index, path),
            array.offset + begin,
            length,
            tuple_type->getElement(*position),
            path + "." + child_name,
            &child_active_rows);
    }
}

void validateMapNullability(
    const ArrowIPC::ArrowField & field,
    const ::ArrowArray & array,
    Int64 begin,
    Int64 length,
    const DataTypePtr & type,
    const String & path,
    const ActiveRows * active_rows)
{
    if (hasActiveNulls(array, begin, length, active_rows))
        throwUnsupportedNull(path, *type);

    const auto * map_type = dynamic_cast<const DataTypeMap *>(removeNullable(type).get());
    if (!map_type)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Lance column '{}' has Arrow map type but ClickHouse type '{}'", path, type->getName());
    if (field.type.children.size() != 1 || field.type.children.front().type.children.size() != 2)
        throwMalformedArray(path, "a map must have one child field with a key and a value");

    const auto & entries_field = field.type.children.front();
    const auto & entries = childArray(array, 0, path);
    const auto range = getListChildRange(array, /* large_offsets */ false, begin, length, active_rows, path);
    const ActiveRows * entry_active_rows = range.active_rows ? &*range.active_rows : nullptr;

    const auto & keys = childArray(entries, 0, path);
    if (hasActiveNulls(keys, entries.offset + range.begin, range.length, entry_active_rows))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Lance map column '{}' contains a NULL key", path);

    validateArrayNullability(
        entries_field.type.children[0], keys, entries.offset + range.begin, range.length, map_type->getKeyType(), path + ".key", entry_active_rows);
    validateArrayNullability(
        entries_field.type.children[1],
        childArray(entries, 1, path),
        entries.offset + range.begin,
        range.length,
        map_type->getValueType(),
        path + ".value",
        entry_active_rows);
}

void validateArrayNullability(
    const ArrowIPC::ArrowField & field,
    const ::ArrowArray & array,
    Int64 begin,
    Int64 length,
    const DataTypePtr & type,
    const String & path,
    const ActiveRows * active_rows)
{
    switch (field.type.kind)
    {
        case ArrowIPC::TypeKind::List:
        case ArrowIPC::TypeKind::LargeList:
        case ArrowIPC::TypeKind::FixedSizeList:
            validateListNullability(field, array, begin, length, type, path, active_rows);
            break;
        case ArrowIPC::TypeKind::Struct:
            validateStructNullability(field, array, begin, length, type, path, active_rows);
            break;
        case ArrowIPC::TypeKind::Map:
            validateMapNullability(field, array, begin, length, type, path, active_rows);
            break;
        default:
            break;
    }
}

/// The native Arrow reader reads a null list, map, or non-nullable struct as an empty or default value. Lance data
/// with such nulls cannot be represented in the ClickHouse types of the table, so it is rejected instead.
void validateRecordBatchNullability(const ::ArrowArray & batch, const ArrowIPC::ArrowSchema & schema, const Block & header)
{
    if (batch.n_children != static_cast<Int64>(schema.fields.size()))
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Lance Arrow record batch has {} columns, but the scan schema has {}",
            batch.n_children,
            schema.fields.size());

    for (size_t index = 0; index < schema.fields.size(); ++index)
    {
        const auto & field = schema.fields[index];
        validateArrayNullability(
            field, childArray(batch, index, field.name), batch.offset, batch.length, header.getByName(field.name).type, field.name, nullptr);
    }
}

/// Checks that every field of the scan schema is a distinct column of `header`.
void checkScanSchema(const ArrowIPC::ArrowSchema & schema, const Block & header)
{
    std::unordered_set<std::string_view> names;
    for (const auto & field : schema.fields)
    {
        if (!names.emplace(field.name).second)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Column '{}' is duplicated in the `Lance` scan schema", field.name);
        if (!header.has(field.name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Lance column '{}' is missing from the ClickHouse header", field.name);
    }
}

/// Arrow buffer footprint of the batch (not S3 wire size).
void accountLanceBatchMetrics(size_t batch_rows, UInt64 batch_bytes, bool use_s3)
{
    ProfileEvents::increment(ProfileEvents::LanceBatchesRead);
    ProfileEvents::increment(ProfileEvents::LanceRowsRead, batch_rows);
    ProfileEvents::increment(ProfileEvents::LanceReadBytes, batch_bytes);
    if (use_s3)
        ProfileEvents::increment(ProfileEvents::LanceS3ReadBytes, batch_bytes);
    else
        ProfileEvents::increment(ProfileEvents::LanceLocalReadBytes, batch_bytes);
}

void addVirtualColumns(
    Chunk & chunk,
    const NamesAndTypesList & requested_virtual_columns,
    const ReadVirtualValues & values,
    ContextPtr context,
    const std::optional<FormatSettings> & format_settings)
{
    if (requested_virtual_columns.empty())
        return;

    VirtualColumnUtils::addRequestedFileLikeStorageVirtualsToChunk(
        chunk,
        requested_virtual_columns,
        {
            .path = values.path,
            .storage_id = values.storage_id,
            .size = std::nullopt,
            .filename = nullptr,
            .last_modified = std::nullopt,
            .etag = nullptr,
            .tags = nullptr,
            .data_lake_snapshot_version = values.snapshot_version,
            .iceberg_metadata_file_path = nullptr,
        },
        context,
        format_settings);
}

Block makePhysicalHeader(const Block & output_header, const NamesAndTypesList & requested_virtual_columns)
{
    ColumnsWithTypeAndName physical_columns;
    physical_columns.reserve(output_header.columns());
    for (const auto & column : output_header)
    {
        if (!requested_virtual_columns.contains(column.name))
            physical_columns.emplace_back(column.type->createColumn(), column.type, column.name);
    }
    return Block(std::move(physical_columns));
}

class DatasetCountProvider final : public CountSource::Provider
{
public:
    DatasetCountProvider(DatasetHandle dataset_, ScanDescription scan_, ReadCancellationPtr cancellation_)
        : dataset(std::move(dataset_))
        , scan(std::move(scan_))
        , cancellation(std::move(cancellation_))
    {
    }

    std::optional<size_t> countRows() override
    {
        if (scan.predicate || !scan.fragment_ids.empty())
            return dataset.countRows(scan.snapshot, scan.predicate, scan.fragment_ids, cancellation->handle());
        return dataset.totalRows(scan.snapshot, cancellation->handle());
    }

    void requestCancel() noexcept override
    {
        cancellation->requestCancel();
    }

private:
    DatasetHandle dataset;
    ScanDescription scan;
    ReadCancellationPtr cancellation;
};
}

DataTypePtr ColumnInDataset::getType() const
{
    if (subcolumn_name.empty())
        return type_in_storage;
    return type_in_storage->getSubcolumnType(subcolumn_name);
}

std::optional<ColumnInDataset> tryResolveColumnInDataset(const String & name, const NamesAndTypesList & columns)
{
    /// A top-level column may have a dot in its name, so an exact match goes first.
    for (const auto & column : columns)
    {
        if (column.name == name)
            return ColumnInDataset{.name_in_storage = column.name, .type_in_storage = column.type, .subcolumn_name = {}};
    }

    for (size_t dot = name.find('.'); dot != String::npos; dot = name.find('.', dot + 1))
    {
        const std::string_view prefix(name.data(), dot);
        const String subcolumn_name = name.substr(dot + 1);
        for (const auto & column : columns)
        {
            if (column.name == prefix && column.type->tryGetSubcolumnType(subcolumn_name))
                return ColumnInDataset{.name_in_storage = column.name, .type_in_storage = column.type, .subcolumn_name = subcolumn_name};
        }
    }

    return std::nullopt;
}

BatchSource::BatchSource(
    const Block & output_header,
    Block physical_header_,
    std::shared_ptr<ScanCoordinator> coordinator_,
    NamesAndTypesList requested_virtual_columns_,
    ReadVirtualValues virtual_values_,
    ContextPtr context_,
    FormatSettings format_settings_)
    : ISource(std::make_shared<const Block>(output_header), /*enable_auto_progress=*/true)
    , physical_header(std::move(physical_header_))
    , coordinator(std::move(coordinator_))
    , requested_virtual_columns(std::move(requested_virtual_columns_))
    , virtual_values(std::move(virtual_values_))
    , context(std::move(context_))
    , format_settings(std::move(format_settings_))
{
    if (!coordinator)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Lance BatchSource requires a scan coordinator");

    /// The dataset is read by top-level columns, which may include columns needed only by a residual
    /// filter. The output has the requested columns and subcolumns, followed by the virtual columns.
    const auto physical_columns = physical_header.getNamesAndTypesList();
    for (const auto & column : output_header)
    {
        if (requested_virtual_columns.contains(column.name))
            continue;

        const auto resolved = tryResolveColumnInDataset(column.name, physical_columns);
        if (!resolved)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Requested column '{}' is not read from the `Lance` dataset", column.name);

        output_columns.push_back({physical_header.getPositionByName(resolved->name_in_storage), resolved->subcolumn_name});
    }
}

void BatchSource::onCancel() noexcept
{
    coordinator->cancel();
}

Chunk BatchSource::generate()
{
    if (is_finished || isCancelled())
        return {};

    std::optional<ScanCoordinator::Batch> batch;
    try
    {
        batch = coordinator->nextBatch();
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::QUERY_WAS_CANCELLED || isCancelled())
        {
            is_finished = true;
            return {};
        }
        throw;
    }

    if (!batch)
    {
        is_finished = true;
        return {};
    }

    if (isCancelled())
        return {};

    auto & record_batch = batch->recordBatch();
    const size_t batch_rows = static_cast<size_t>(batch->rows());
    if (!reported_active)
    {
        ProfileEvents::increment(ProfileEvents::LanceBatchSourcesActive);
        reported_active = true;
    }
    accountLanceBatchMetrics(batch_rows, batch->bytes(), coordinator->usesS3());

    try
    {
        Stopwatch convert_watch;
        const auto & schema = *coordinator->schema();
        if (!requested_types)
        {
            checkScanSchema(schema, physical_header);
            const ArrowIPC::DictionaryRegistry no_dictionaries;
            requested_types = ArrowIPC::RecordBatchDecoder(schema, format_settings, no_dictionaries).bindRequestedTypes(physical_header);
            ProfileEvents::increment(ProfileEvents::LanceArrowFieldMappingsBuilt);
        }

        validateRecordBatchNullability(record_batch.get(), schema, physical_header);

        ::ArrowArray exported{};
        record_batch.moveToConsumer(exported);
        auto decoded = ArrowIPC::importRecordBatchFromC(exported, schema, format_settings, &*requested_types);
        /// The decoder returns constants for `Null` fields and bufferless structs, while `buildChunk` expects full columns.
        for (auto & column : decoded)
            column.column = column.column->convertToFullColumnIfConst();
        const UnorderedMapWithMemoryTracking<String, GeoColumnMetadata> no_geo_columns;
        auto chunk = ArrowIPC::buildChunk(
            physical_header,
            decoded,
            batch_rows,
            format_settings,
            /* allow_missing_columns */ false,
            no_geo_columns,
            /* block_missing_values */ nullptr);
        ProfileEvents::increment(ProfileEvents::LanceArrowConvertMicroseconds, convert_watch.elapsedMicroseconds());

        const size_t num_rows = chunk.getNumRows();
        auto physical_columns = chunk.detachColumns();
        Columns columns;
        columns.reserve(output_columns.size());
        for (const auto & output_column : output_columns)
        {
            const auto & physical_column = physical_columns.at(output_column.physical_position);
            if (output_column.subcolumn_name.empty())
                columns.push_back(physical_column);
            else
                columns.push_back(physical_header.getByPosition(output_column.physical_position).type->getSubcolumn(
                    output_column.subcolumn_name, physical_column));
        }
        chunk.setColumns(std::move(columns), num_rows);

        addVirtualColumns(chunk, requested_virtual_columns, virtual_values, context, format_settings);
        return chunk;
    }
    catch (...)
    {
        coordinator->cancel();
        throw;
    }
}

CountSource::CountSource(
    const Block & output_header_,
    DatasetHandle dataset_,
    ScanDescription scan_,
    ReadCancellationPtr cancellation_,
    NamesAndTypesList requested_virtual_columns_,
    ReadVirtualValues virtual_values_,
    ContextPtr context_,
    std::optional<FormatSettings> format_settings_)
    : ISource(std::make_shared<const Block>(output_header_), /*enable_auto_progress=*/true)
    , provider(std::make_unique<DatasetCountProvider>(std::move(dataset_), scan_, std::move(cancellation_)))
    , max_block_size(scan_.max_block_size)
    , physical_header(makePhysicalHeader(output_header_, requested_virtual_columns_))
    , requested_virtual_columns(std::move(requested_virtual_columns_))
    , virtual_values(std::move(virtual_values_))
    , context(std::move(context_))
    , format_settings(std::move(format_settings_))
{
    if (max_block_size == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`Lance` row-count Source requires max_block_size greater than zero");
}

CountSource::CountSource(
    const Block & output_header_,
    std::unique_ptr<Provider> provider_,
    size_t max_block_size_,
    NamesAndTypesList requested_virtual_columns_,
    ReadVirtualValues virtual_values_,
    ContextPtr context_,
    std::optional<FormatSettings> format_settings_)
    : ISource(std::make_shared<const Block>(output_header_), /*enable_auto_progress=*/true)
    , provider(std::move(provider_))
    , max_block_size(max_block_size_)
    , physical_header(makePhysicalHeader(output_header_, requested_virtual_columns_))
    , requested_virtual_columns(std::move(requested_virtual_columns_))
    , virtual_values(std::move(virtual_values_))
    , context(std::move(context_))
    , format_settings(std::move(format_settings_))
{
    if (!provider)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "`Lance` row-count Source requires a count provider");
    if (max_block_size == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`Lance` row-count Source requires max_block_size greater than zero");
}

void CountSource::onCancel() noexcept
{
    provider->requestCancel();
}

Chunk CountSource::generate()
{
    if (is_finished || isCancelled())
        return {};

    try
    {
        if (!rows_remaining)
        {
            const auto rows = provider->countRows();
            if (!rows)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "`Lance` row-count Source did not receive a row count");

            ProfileEvents::increment(ProfileEvents::LanceRowsRead, *rows);
            addTotalRowsApprox(*rows);
            rows_remaining = rows;
        }

        if (*rows_remaining == 0)
        {
            is_finished = true;
            return {};
        }

        const size_t chunk_rows = std::min(*rows_remaining, max_block_size);
        *rows_remaining -= chunk_rows;
        if (*rows_remaining == 0)
            is_finished = true;

        auto chunk = cloneConstWithDefault(Chunk{physical_header.getColumns(), 0}, chunk_rows);
        addVirtualColumns(chunk, requested_virtual_columns, virtual_values, context, format_settings);
        return chunk;
    }
    catch (const Exception &)
    {
        if (isCancelled())
            return {};
        provider->requestCancel();
        throw;
    }
    catch (...)
    {
        provider->requestCancel();
        throw;
    }
}
}

#endif
