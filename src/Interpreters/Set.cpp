#include <algorithm>
#include <atomic>
#include <optional>
#include <shared_mutex>

#include <Core/Field.h>

#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/replaceNegativeZeros.h>

#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/Logger.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/ProfileEvents.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <fmt/format.h>

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <IO/ReadBufferFromMemory.h>

#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>

#include <Interpreters/Set.h>
#include <Interpreters/SetVariants.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/DiskSet/DiskSet.h>
#include <Interpreters/DiskSet/Builder.h>
#include <Interpreters/DiskSet/Keys.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <DataTypes/NullableUtils.h>
#include <Interpreters/sortBlock.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/getDateTime64CastLossMap.h>
#include <Interpreters/Context.h>

#include <Processors/Chunk.h>

#include <Storages/MergeTree/KeyCondition.h>

#include <base/arithmeticOverflow.h>
#include <base/range.h>
#include <base/sort.h>
#include <DataTypes/DataTypeLowCardinality.h>


namespace ProfileEvents
{
    extern const Event SetsSpilledToDisk;
    extern const Event SetsElementsDropped;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SET_SIZE_LIMIT_EXCEEDED;
    extern const int TYPE_MISMATCH;
    extern const int NUMBER_OF_COLUMNS_DOESNT_MATCH;
    extern const int TIMEOUT_EXCEEDED;
}

namespace FailPoints
{
    extern const char creating_sets_transform_pause[];
}

Set::Set(const SizeLimits & limits_, size_t max_elements_to_fill_, bool transform_null_in_)
    :  limits(limits_), transform_null_in(transform_null_in_), max_elements_to_fill(max_elements_to_fill_)
    , data(std::make_unique<SetVariants>())
    , log(getLogger("Set")), cast_cache(std::make_unique<InternalCastFunctionCache>())
{}


Set::~Set() = default;

bool Set::hasExplicitSetElements() const
{
    return fill_set_elements || (!set_elements.empty() && set_elements.front()->size() == data->getTotalRowCount());
}

void Set::setSpillSettings(SetSpillSettings spill_settings_)
{
    std::lock_guard lock(rwlock);
    chassert(!isCreated());
    spill_settings = std::move(spill_settings_);
}

void Set::finishInsert()
{
    /// Consumers may already expose this set to the scheduler while its builder is still running.
    std::lock_guard lock(rwlock);
    if (disk_set_builder)
    {
        disk_set = disk_set_builder->finish();
        is_truncated = disk_set_builder->isTruncated();
        disk_set_builder.reset();
    }
    is_created = true;
}

ProcessorMemoryStats Set::getMemoryStatsUnlocked() const
{
    if (!spill_settings.tmp_data || !data || data->empty() || !data->getTotalRowCount()
        || spill_after_build_started.load())
        return {};

    ProcessorMemoryStats stats;
    stats.spillable_memory_bytes = data->getTotalByteCount();
    stats.need_reserved_memory_bytes = estimateMemoryToSpill(/*requested=*/ true);

    /// A built set writes its disk set while lookups keep reading the table, so the directory and the Bloom
    /// filters of the disk set take memory besides the table until the disk set replaces it. A set that
    /// spills while it is built frees the table first and creates them only when it finishes.
    if (isCreated())
        stats.need_reserved_memory_bytes += estimateMemoryOfDiskSet();
    return stats;
}

ProcessorMemoryStats Set::getMemoryStats() const
{
    std::shared_lock lock(rwlock);
    return getMemoryStatsUnlocked();
}

size_t Set::spill(size_t /*at_least_bytes*/)
{
    std::unique_lock lock(rwlock);
    const size_t bytes = getMemoryStatsUnlocked().spillable_memory_bytes;
    if (!bytes)
        return 0;

    if (isCreated())
    {
        lock.unlock();
        return spillAfterBuild("memory scheduler request", /*requested=*/ true);
    }

    spillWhileBuilding("memory scheduler request", /*requested=*/ true);
    return bytes;
}

bool Set::isLargeEnoughToSpill() const
{
    return data->getTotalByteCount() >= DiskSetBuilder::getMinBytesInRun(spill_settings.max_bytes_before_external_set);
}

bool Set::isSpillNeededBeforeInsert(const ColumnRawPtrs & key_columns, size_t rows) const
{
    const size_t threshold = spill_settings.max_bytes_before_external_set;

    if (!threshold || !isLargeEnoughToSpill())
        return false;

    /// Query accounting can briefly become negative while a concurrent free saturates its counter.
    const UInt64 query_memory_usage = std::max<Int64>(0, getCurrentQueryMemoryUsage());
    const UInt64 available_memory = threshold - std::min<UInt64>(threshold, query_memory_usage);

    /// Spilling needs memory while the table still exists.
    const size_t spill_memory = estimateMemoryToSpill();
    if (spill_memory > available_memory)
        return true;

    /// The insertion grows the table and its arena, and the state of a method with fixed keys packs the keys of
    /// the whole chunk before inserting them.
    size_t insert_memory = data->estimateGrowthMemory(key_columns, /*start_row=*/0, rows);
    if (common::addOverflow(insert_memory, data->estimatePreparedKeysMemory(rows, key_sizes), insert_memory))
        return true;

    if (fill_set_elements)
    {
        /// Explicit elements copy the new keys.
        for (const auto * column : key_columns)
        {
            if (common::addOverflow(insert_memory, column->byteSize(), insert_memory))
                return true;
        }
    }

    return insert_memory > available_memory - spill_memory;
}

void Set::spillWhileBuilding(std::string_view reason, bool requested)
{
    logSpill("while it is built", reason);

    /// `fill_set_elements` mainly serves index analysis. Since the set itself has to be spilled, it is safe
    /// to assume that its elements would not fit in memory for index analysis later either. Index analysis
    /// could possibly work on disk, but this is not implemented yet.
    fill_set_elements = false;
    set_elements.clear();

    data->callOnMethod([&]<typename Method>(const Method & method)
    {
        compute_disk_set_keys = computeDiskSetKeys<Method>;
        disk_set_builder = createDiskSetBuilderWithKeys(method, limits, requested);
    });

    data.reset();
    ProfileEvents::increment(ProfileEvents::SetsSpilledToDisk);
}

bool Set::isSpillNeeded() const
{
    return spill_settings.max_bytes_before_external_set
        && getCurrentQueryMemoryUsage() > static_cast<Int64>(spill_settings.max_bytes_before_external_set)
        && isLargeEnoughToSpill();
}

bool Set::isSpillNeededAfterBuild() const
{
    return spill_settings.max_bytes_before_external_set && isLargeEnoughToSpill()
        && getCurrentQueryMemoryUsage() + static_cast<Int64>(estimateMemoryOfDiskSet())
        > static_cast<Int64>(spill_settings.max_bytes_before_external_set);
}

size_t Set::estimateMemoryOfDiskSet() const
{
    return data->callOnMethod(
        [&]<typename Method>(const Method &)
        { return estimateDiskSetMemory<DiskSetKey<Method>>(data->getTotalRowCount(), spill_settings.max_bytes_for_bloom_filter); });
}

size_t Set::spillAfterBuild(std::string_view reason, bool requested) const
{
    if (spill_after_build_started.exchange(true))
        return 0;

    size_t bytes = 0;
    std::unique_ptr<DiskSet> new_disk_set;
    ComputeDiskSetKeys new_compute_disk_set_keys = nullptr;
    {
        /// The table does not change after the build, so other lookups keep reading it while its keys are
        /// written.
        std::shared_lock lock(rwlock);

        /// Only the lookup that started the spill replaces the table, so the table is still in memory here.
        chassert(data && !disk_set);
        bytes = data->getTotalByteCount();
        logSpill("while it is used", reason);

        data->callOnMethod([&]<typename Method>(const Method & method)
        {
            /// The keys are final, so the builder applies no size limits and keeps all of them.
            new_disk_set = createDiskSetBuilderWithKeys(method, SizeLimits{}, requested)->finish();
            new_compute_disk_set_keys = computeDiskSetKeys<Method>;
        });
    }

    /// It is freed when the function returns, after the lock is released, so the lookups waiting for the lock
    /// do not also wait for the table to be freed.
    std::unique_ptr<SetVariants> table;
    {
        /// The exclusive lock waits for the lookups in progress, which hold the shared lock for one chunk
        /// each.
        std::lock_guard lock(rwlock);
        compute_disk_set_keys = new_compute_disk_set_keys;
        disk_set = std::move(new_disk_set);
        table = std::move(data);
    }
    ProfileEvents::increment(ProfileEvents::SetsSpilledToDisk);
    return bytes;
}

void Set::logSpill(std::string_view stage, std::string_view reason) const
{
    LOG_TRACE(log, "Switching the set of IN to external mode {}: {} "
        "(keys in memory: {}, set memory: {}, query memory: {}, spill threshold: {})",
        stage,
        reason,
        data->getTotalRowCount(),
        formatReadableSizeWithBinarySuffix(data->getTotalByteCount()),
        formatReadableSizeWithBinarySuffix(std::max<Int64>(0, getCurrentQueryMemoryUsage())),
        formatReadableSizeWithBinarySuffix(spill_settings.max_bytes_before_external_set));
}

size_t Set::getBuilderSpillThreshold(bool requested) const
{
    return requested ? 0 : spill_settings.max_bytes_before_external_set;
}

size_t Set::estimateMemoryToSpill(bool requested) const
{
    const size_t buffer_size = spill_settings.tmp_data->getSettings().buffer_size;
    return data->callOnMethod(
        [&]<typename Method>(const Method &)
        {
            return estimateMemoryToComputeDiskSetKeysOfTable<Method>(spill_settings.max_block_size)
                + DiskSetBuilder::estimateMemoryToWriteRun(
                    getBuilderSpillThreshold(requested), spill_settings.max_block_size, sizeof(DiskSetKey<Method>),
                    buffer_size);
        });
}

template <typename Method>
std::unique_ptr<DiskSetBuilder> Set::createDiskSetBuilderWithKeys(
    const Method & method, const SizeLimits & builder_limits, bool requested) const
{
    /// The runs of the external sort of a set use `temporary_files_codec`, as other external sorts do, while
    /// the file of the set is never compressed (see `DiskSetImpl::createFileScope`). For sets of numbers,
    /// `LZ4` makes the runs 2 to 4 times smaller, and the builds 8-22% slower while the runs stay in the page
    /// cache. The disk keys of the methods without fixed-size keys are mostly hash bits, which compress too
    /// little to pay for compressing the runs. `LZ4` makes 128-bit hashes slightly larger, and `ZSTD` saves
    /// only about 2%. The disk keys of strings share their first bytes with their neighbors, but `LZ4` saves
    /// only about 6% of their runs and makes the queries that build such sets about 12% slower. So the runs
    /// of such a set are written uncompressed, whatever `temporary_files_codec` is.
    TemporaryDataOnDiskScopePtr tmp_data = spill_settings.tmp_data;
    if constexpr (!set_method_has_fixed_size_keys<Method>)
        tmp_data = tmp_data->childScope(tmp_data->getSettings().metrics, /*buffer_size_=*/0, "NONE");

    auto builder = createDiskSetBuilder<DiskSetKey<Method>>(
        std::move(tmp_data),
        builder_limits,
        getBuilderSpillThreshold(requested),
        spill_settings.max_block_size,
        spill_settings.min_free_disk_space,
        spill_settings.max_bytes_for_bloom_filter,
        spill_settings.max_bytes_for_cache,
        spill_settings.process_list_element);

    computeDiskSetKeysOfTable(method, data_types, key_sizes, spill_settings.max_block_size, [&](ColumnPtr keys)
    {
        builder->add(std::move(keys));
    });

    return builder;
}

void Set::executeDiskSet(const ColumnRawPtrs & key_columns, ColumnUInt8::Container & vec_res, bool negative, std::optional<NullMapView> null_map) const
{
    const size_t rows = vec_res.size();
    auto keys = compute_disk_set_keys(key_columns, key_sizes, rows, /*null_map=*/std::nullopt);

    disk_set->containsBatch(*keys, {vec_res.data(), rows});

    /// Keys with a `NULL` component are not in the set, as in `executeImplCase`.
    for (size_t row = 0; row < rows; ++row)
        vec_res[row] = negative ^ (vec_res[row] && !(null_map && (*null_map)[row]));
}


template <typename Method>
size_t NO_INLINE Set::insertFromBlockImpl(
    Method & method,
    const ColumnRawPtrs & key_columns,
    size_t rows,
    SetVariants & variants,
    std::optional<NullMapView> null_map,
    ColumnUInt8::Container * out_filter,
    ColumnUInt64::Container * out_new_rows,
    size_t max_keys)
{
    auto insert = [&]<bool has_null_map>() ALWAYS_INLINE -> size_t
    {
        return ColumnsHashing::withStateForAskedRows<typename Method::State>(
            rows,
            has_null_map,
            [&] { return rows - countBytesInFilter(null_map->data(), 0, rows); },
            [&]<typename State>(bool asks_few_rows) ALWAYS_INLINE -> size_t
            {
                if (out_filter)
                    return insertFromBlockImplCase<Method, State, has_null_map, true, false>(
                        method, key_columns, rows, variants, null_map, out_filter, out_new_rows, max_keys, asks_few_rows);
                else if (out_new_rows)
                    return insertFromBlockImplCase<Method, State, has_null_map, false, true>(
                        method, key_columns, rows, variants, null_map, out_filter, out_new_rows, max_keys, asks_few_rows);
                else
                    return insertFromBlockImplCase<Method, State, has_null_map, false, false>(
                        method, key_columns, rows, variants, null_map, out_filter, out_new_rows, max_keys, asks_few_rows);
            });
    };

    if (null_map)
        return insert.template operator()<true>();
    else
        return insert.template operator()<false>();
}


template <typename Method, typename State, bool has_null_map, bool build_filter, bool collect_new_rows>
size_t NO_INLINE Set::insertFromBlockImplCase(
    Method & method,
    const ColumnRawPtrs & key_columns,
    size_t rows,
    SetVariants & variants,
    [[maybe_unused]] std::optional<NullMapView> null_map,
    [[maybe_unused]] ColumnUInt8::Container * out_filter,
    [[maybe_unused]] ColumnUInt64::Container * out_new_rows,
    size_t max_keys,
    bool asks_few_rows)
{
    static_assert(!(build_filter && collect_new_rows));

    State state(
        key_columns,
        key_sizes,
        nullptr,
        {.skips_rows = has_null_map, .asks_few_rows = asks_few_rows, .skipped_rows = has_null_map ? null_map->data() : nullptr});

    /// The `QueryStatus`, not an `IProcessor::isCancelled`: `Set` is not a processor and has no
    /// cancel flag of its own, while the thread that fills the set has the query attached.
    /// Polled once per 4096 rows, so that a `KILL QUERY` (or a subquery timeout) lands in the
    /// middle of hashing a chunk instead of after all of it.
    ///
    /// The poll is the outer loop on purpose. A per-row `(i & 0xFFF) == 0` branch instead adds
    /// several instructions to every iteration and pushes the duplicate-key fast path of the
    /// numeric-key methods out of its cheapest form, which is measurable on a query that hashes
    /// hundreds of millions of rows into one small set. The inner loop must therefore contain
    /// only the row work.
    static constexpr size_t cancellation_poll_interval = 4096;

    for (size_t i = 0; i < rows;)
    {
        /// Not at the first boundary: a test releases the pause by resuming the fail point, and
        /// pausing at the entry of a chunk would make it a window before the work instead of
        /// one inside it.
        if (i > 0)
            FailPointInjection::pauseFailPoint(FailPoints::creating_sets_transform_pause);

        CurrentThread::checkIfNotCancelled();

        const size_t chunk_end = std::min(i + cancellation_poll_interval, rows);

        /// For all rows of the chunk
        for (; i < chunk_end; ++i)
        {
            if constexpr (has_null_map)
            {
                if ((*null_map)[i])
                {
                    if constexpr (build_filter)
                    {
                        (*out_filter)[i] = false;
                    }
                    continue;
                }
            }

            auto emplace_result = state.emplaceKey(method.data, i, variants.string_pool);

            if constexpr (build_filter)
                (*out_filter)[i] = emplace_result.isInserted();

            if constexpr (collect_new_rows)
            {
                if (emplace_result.isInserted())
                    out_new_rows->push_back(i);
            }

            if (emplace_result.isInserted() && method.data.size() > max_keys)
            {
                if constexpr (build_filter)
                    std::fill(out_filter->begin() + i + 1, out_filter->begin() + rows, 0);
                return i + 1;
            }
        }
    }
    return rows;
}


DataTypes Set::getElementTypes(DataTypes types, bool transform_null_in)
{
    for (auto & type : types)
    {
        /// Strip LowCardinality recursively to match what insertFromColumns does:
        /// it calls recursiveRemoveLowCardinality on the column side.
        type = recursiveRemoveLowCardinality(type);

        if (!transform_null_in)
            type = removeNullable(type);
    }

    return types;
}


void Set::setHeader(const ColumnsWithTypeAndName & header)
{
    std::lock_guard lock(rwlock);

    if (!data->empty())
        return;

    keys_size = header.size();
    ColumnRawPtrs key_columns;
    key_columns.reserve(keys_size);
    data_types.reserve(keys_size);
    set_elements_types.reserve(keys_size);

    /// The constant columns to the right of IN are not supported directly. For this, they first materialize.
    Columns materialized_columns;

    /// Remember the columns we will work with
    for (size_t i = 0; i < keys_size; ++i)
    {
        materialized_columns.emplace_back(header.at(i).column->convertToFullColumnIfConst());
        key_columns.emplace_back(materialized_columns.back().get());
        data_types.emplace_back(header.at(i).type);
        set_elements_types.emplace_back(header.at(i).type);

        /// Convert low cardinality column to full.
        if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(data_types.back().get()))
        {
            data_types.back() = low_cardinality_type->getDictionaryType();
            materialized_columns.emplace_back(key_columns.back()->convertToFullColumnIfLowCardinality());
            key_columns.back() = materialized_columns.back().get();
        }

        /// Strip LowCardinality recursively from set_elements_types so they match what
        /// recursiveRemoveLowCardinality does to columns in insertFromColumns.
        set_elements_types.back() = recursiveRemoveLowCardinality(set_elements_types.back());
    }

    /// We will insert to the Set only keys, where all components are not NULL.
    std::optional<NullMapView> null_map;
    ColumnPtr null_map_holder;
    if (!transform_null_in)
    {
        /// We convert nullable columns to non nullable we also need to update nullable types
        for (size_t i = 0; i < set_elements_types.size(); ++i)
        {
            data_types[i] = removeNullable(data_types[i]);
            set_elements_types[i] = removeNullable(set_elements_types[i]);
        }

        extractNestedColumnsAndNullMap(key_columns, null_map);
    }

    /// Choose data structure to use for the set.
    data->init(SetVariants::chooseMethod(key_columns, key_sizes));
}

void Set::fillSetElements(const SizeLimits & elements_limits)
{
    fill_set_elements = true;
    set_elements_limits = elements_limits;
    set_elements.reserve(keys_size);
    for (const auto & type : set_elements_types)
        set_elements.emplace_back(type->createColumn());
}

bool Set::insertFromBlock(const ColumnsWithTypeAndName & columns)
{
    Columns cols;
    cols.reserve(columns.size());
    for (const auto & column : columns)
        cols.emplace_back(column.column);
    return insertFromColumns(cols);
}

bool Set::insertFromColumns(const Columns & columns)
{
    size_t rows_taken = 0;
    return insertFromColumns(columns, std::numeric_limits<size_t>::max(), rows_taken);
}

bool Set::insertFromColumns(const Columns & columns, size_t max_keys, size_t & rows_taken)
{
    /// Include explicit-element updates in the critical section: another owner may request a spill.
    std::lock_guard lock(rwlock);
    size_t rows = columns.at(0)->size();

    SetKeyColumns holder;
    /// The rows whose keys are new to the set, to add them to the explicit elements.
    size_t keys_before = 0;
    if (fill_set_elements)
    {
        if (find_new_set_elements_by_filter)
            holder.filter = ColumnUInt8::create(rows);
        else
            holder.new_rows = ColumnUInt64::create();
        keys_before = data->getTotalRowCount();
    }

    bool inserted = insertFromColumnsImpl(columns, holder, max_keys, rows_taken);
    /// The block is inserted into the hash table before the size limits are checked, so even when the set
    /// reaches a limit with `set_overflow_mode = 'break'`, the rows of this block must be added to the set elements.
    if (fill_set_elements)
    {
        if (max_elements_to_fill && max_elements_to_fill < data->getTotalRowCount())
        {
            /// Drop filled elementes
            LOG_DEBUG(
                log,
                "Dropping the explicit elements of the set: {} keys exceed use_index_for_in_with_subqueries_max_values = {}",
                data->getTotalRowCount(),
                max_elements_to_fill);
            dropSetElements();
        }
        else
        {
            appendSetElements(holder);
            find_new_set_elements_by_filter = (data->getTotalRowCount() - keys_before) * 8 >= rows;

            /// Elements at a limit are within it.
            const size_t elements_rows = set_elements.empty() ? 0 : set_elements.front()->size();
            if ((set_elements_limits.max_rows && elements_rows > set_elements_limits.max_rows)
                || (set_elements_limits.max_bytes && getSetElementsBytes() > set_elements_limits.max_bytes))
            {
                LOG_DEBUG(
                    log,
                    "Dropping the explicit elements of the set: {} rows, {} exceed the limits of the caller: max_rows = {}, max_bytes = {}",
                    elements_rows,
                    formatReadableSizeWithBinarySuffix(getSetElementsBytes()),
                    set_elements_limits.max_rows,
                    formatReadableSizeWithBinarySuffix(set_elements_limits.max_bytes));
                dropSetElements();
            }
        }
    }

    return inserted;
}

bool Set::insertFromColumns(const Columns & columns, SetKeyColumns & holder)
{
    std::lock_guard lock(rwlock);
    size_t rows_taken = 0;
    return insertFromColumnsImpl(columns, holder, std::numeric_limits<size_t>::max(), rows_taken);
}

void Set::recordDynamicFixedStringWidths(const IColumn & column)
{
    const auto & dynamic = assert_cast<const ColumnDynamic &>(column);
    auto record_width = [&](const DataTypePtr & type)
    {
        if (const auto * fixed = typeid_cast<const DataTypeFixedString *>(type.get()))
            dynamic_fixed_string_widths.insert(fixed->getN());
    };

    const auto & variants = assert_cast<const DataTypeVariant &>(*dynamic.getVariantInfo().variant_type).getVariants();
    for (size_t discriminator = 0; discriminator < variants.size(); ++discriminator)
        if (!dynamic.getVariantColumn().getVariantByGlobalDiscriminator(static_cast<ColumnVariant::Discriminator>(discriminator)).empty())
            record_width(variants[discriminator]);

    const auto & shared = dynamic.getSharedVariant();
    for (size_t row = 0; row < shared.size(); ++row)
    {
        ReadBufferFromMemory buffer(shared.getDataAt(row));
        record_width(decodeDataType(buffer));
    }
}

bool Set::insertFromColumnsImpl(const Columns & columns, SetKeyColumns & holder, size_t max_keys, size_t & rows_taken)
{
    if (data && data->empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Method Set::setHeader must be called before Set::insertFromBlock");

    holder.key_columns.reserve(keys_size);
    holder.materialized_columns.reserve(keys_size);

    /// Remember the columns we will work with
    for (size_t i = 0; i < keys_size; ++i)
    {
        holder.materialized_columns.emplace_back(recursiveRemoveLowCardinality(columns.at(i)->convertToFullIfWrapped()));
        holder.key_columns.emplace_back(holder.materialized_columns.back().get());
    }

    /// Hash tables compare floating point keys bitwise, but `-0.` is equal to `0.`.
    replaceNegativeZeros(holder.key_columns, holder.materialized_columns);

    size_t rows = columns.at(0)->size();
    rows_taken = rows;

    /// We will insert to the Set only keys, where all components are not NULL.
    std::optional<NullMapView> null_map;
    ColumnPtr null_map_holder;
    if (!transform_null_in)
        null_map_holder = extractNestedColumnsAndNullMap(holder.key_columns, null_map);

    if (keys_size == 1 && isDynamic(data_types.front()))
        recordDynamicFixedStringWidths(*holder.key_columns.front());
    else if (keys_size > 1 || isTuple(removeNullable(data_types.front())))
        recordTupleWidths(holder.key_columns);

    if (!disk_set_builder && isSpillNeededBeforeInsert(holder.key_columns, rows))
        spillWhileBuilding("the projected growth of the set exceeds the memory left under the spill threshold");

    if (disk_set_builder)
    {
        auto keys = compute_disk_set_keys(holder.key_columns, key_sizes, rows, null_map);
        if (!keys->empty())
            disk_set_builder->add(std::move(keys));
        return true;
    }

    data->callOnMethod([&](auto & method)
    {
        rows_taken = insertFromBlockImpl(
            method,
            holder.key_columns,
            rows,
            *data,
            null_map,
            holder.filter ? &holder.filter->getData() : nullptr,
            holder.new_rows ? &holder.new_rows->getData() : nullptr,
            max_keys);
    });

    bool within_limits = limits.check(data->getTotalRowCount(), data->getTotalByteCount(), "IN-set", ErrorCodes::SET_SIZE_LIMIT_EXCEEDED);
    if (!within_limits)
        is_truncated = true;
    /// Actual allocations and concurrent operators can consume more memory than projected before insertion.
    else if (isSpillNeeded())
        spillWhileBuilding("query memory exceeds the spill threshold after insertion");
    return within_limits;
}

void Set::appendSetElements(SetKeyColumns & holder)
{
    if (holder.key_columns.size() != keys_size || set_elements.size() != keys_size)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid number of key columns for set. Expected {} got {} and {}",
                        keys_size, holder.key_columns.size(), set_elements.size());

    size_t rows = holder.key_columns.at(0)->size();
    for (size_t i = 0; i < keys_size; ++i)
    {
        auto filtered_column = holder.new_rows ? holder.key_columns[i]->index(*holder.new_rows, 0)
                                               : holder.key_columns[i]->filter(holder.filter->getData(), rows);
        if (set_elements[i]->empty())
            set_elements[i] = IColumn::mutate(std::move(filtered_column));
        else
            set_elements[i]->insertRangeFrom(*filtered_column, 0, filtered_column->size());
        if (transform_null_in && holder.null_map_holder)
            set_elements[i]->insert(Null{});
    }
}

void Set::dropSetElements()
{
    fill_set_elements = false;
    set_elements.clear();
    ProfileEvents::increment(ProfileEvents::SetsElementsDropped);
}

void Set::checkIsCreated() const
{
    if (!is_created.load())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to use set before it has been built.");
}

size_t Set::getSetElementsBytes() const
{
    size_t bytes = 0;
    for (const auto & column : set_elements)
        bytes += column->byteSize();
    return bytes;
}

std::shared_ptr<const PlainRanges> Set::getPlainRanges() const
{
    /// The result is cached on first use, so reading `set_elements` before the set is filled would not
    /// merely give one wrong answer - it would pin an empty range set for every later caller.
    checkIsCreated();

    callOnce(
        plain_ranges_once,
        [this]
        {
            /// A tuple set has no single-column range representation; leave the cache null.
            if (set_elements.size() != 1)
                return;

            const auto & column = *set_elements.front();
            Ranges ranges;
            ranges.reserve(column.size());
            for (size_t i = 0; i < column.size(); ++i)
                ranges.emplace_back(column[i]);

            plain_ranges = std::make_shared<const PlainRanges>(ranges, /*may_have_intersection*/ true, /*ordered*/ false);
        });

    return plain_ranges;
}

Columns Set::getSetElements() const
{
    checkIsCreated();
    Columns result;
    result.reserve(set_elements.size());
    for (const auto & col : set_elements)
        result.push_back(col->getPtr());
    return result;
}

static Columns sortSetIndexColumns(const Columns & columns)
{
    Block block_to_sort;
    SortDescription sort_description;
    for (size_t i = 0; i < columns.size(); ++i)
    {
        String column_name = "_" + toString(i);
        block_to_sort.insert({columns[i], nullptr, column_name});
        sort_description.emplace_back(column_name, 1, 1);
    }

    sortBlock(block_to_sort, sort_description);
    return block_to_sort.getColumns();
}

std::shared_ptr<const Columns> Set::getSortedSetElements() const
{
    checkIsCreated();

    std::lock_guard lock(sorted_set_elements_mutex);
    auto sorted = sorted_set_elements.lock();
    if (!sorted)
    {
        sorted = std::make_shared<const Columns>(sortSetIndexColumns(getSetElements()));
        sorted_set_elements = sorted;
    }
    return sorted;
}

ColumnPtr Set::castToKeyType(const ColumnWithTypeAndName & column, size_t key, ColumnPtr & non_member_rows, bool compare_nulls) const
{
    /// The constant columns to the left of `IN` are not supported directly, so they are materialized. The key
    /// types have no top-level `LowCardinality`, see `setHeader`, and without it the NULLs of a
    /// `LowCardinality(Nullable)` probe are those of a `Nullable` one.
    const ColumnWithTypeAndName probe = {
        column.column->convertToFullColumnIfConst()->convertToFullColumnIfLowCardinality(),
        removeLowCardinality(column.type),
        column.name};
    const DataTypePtr & key_type = data_types[key];

    ColumnPtr result;
    /// A literal `Nullable(String)` set can now retain `FixedString` alternatives in `Dynamic`.
    /// Keep its NULL probe when `transform_null_in` is enabled.
    const bool keep_nullable_string_in_dynamic = transform_null_in && isDynamic(key_type) && (!dynamic_fixed_string_widths.empty() || !tuple_widths.empty())
        && isString(removeNullable(probe.type));
    if (canContainNull(*key_type) && !key_type->isNullable() && (!probe.type->isNullable() || keep_nullable_string_in_dynamic))
    {
        /// A `Variant` or `Dynamic` key type stores NULLs as its own values, the same way a join compares
        /// such keys, so the NULLs of a `Variant` or `Dynamic` probe convert as they are.
        result = castColumnAccurate(probe, key_type, cast_cache.get());
    }
    else
    {
        const DataTypePtr key_type_without_nullable = removeNullable(key_type);
        ColumnPtr values;

        /// A value the key type cannot represent is simply not a member - which is what the literal `IN` list
        /// concludes, because it compares in a common supertype. Converting it strictly would raise
        /// `CANNOT_CONVERT_TYPE` on the rows the read path happens to deliver, so `v IN set_table` would fail
        /// where `v IN (1)` returns 0. A tuple does not fit when one of its fields does not, including a NULL
        /// in a field that cannot hold it. The lenient conversion produces a `Nullable`, so the key type must
        /// be one that `accurateCastOrNull` can produce. When the probe already has the key type (up to
        /// `Nullable`), no value can fail to fit, so the cheap path is kept: an exact-type cast is a no-op,
        /// and that is the common `x IN set_table` case. With `transform_null_in = 0` a `Bool` key is the
        /// exception, because the cast to `Bool` turns every byte other than 0 into `true`: `equals` also holds
        /// for a `UInt8` probe, and a `Bool` probe can hold such a byte too, e.g. from `reinterpret`. With
        /// `transform_null_in = 1` the probe keeps its bytes, as primary-key analysis does, which matches a
        /// `Bool` member only against the byte 1 (see `KeyCondition::tryPrepareSetColumnsForIndex`).
        const bool converts_bool_key = !transform_null_in && isBool(key_type_without_nullable);
        const bool cast_is_no_op = removeNullable(probe.type)->equals(*key_type_without_nullable) && !converts_bool_key;
        const ColumnPtr null_map = getOuterNullMap(*probe.column);
        if (isNothing(key_type_without_nullable))
        {
            /// `Nothing` has no values, so only the NULLs of the probe can be members.
            const size_t rows = probe.column->size();
            values = key_type_without_nullable->createColumn()->cloneResized(rows);
            auto non_null_rows = ColumnUInt8::create(rows, static_cast<UInt8>(1));
            if (null_map)
            {
                const auto & null_map_data = assert_cast<const ColumnUInt8 &>(*null_map).getData();
                auto & non_null_rows_data = non_null_rows->getData();
                for (size_t i = 0; i < rows; ++i)
                    non_null_rows_data[i] = !null_map_data[i];
            }
            non_member_rows = mergeNullMaps(std::move(non_member_rows), ColumnPtr(std::move(non_null_rows)));
        }
        else if (canBeAccurateCastOrNullTarget(key_type) && !cast_is_no_op)
        {
            const ColumnPtr converted = castColumnAccurateOrNullSkipNulls(probe, key_type_without_nullable, cast_cache.get());
            const auto & converted_nullable = assert_cast<const ColumnNullable &>(*converted);
            values = converted_nullable.getNestedColumnPtr();
            /// The NULLs of the conversion are the values that did not fit. Even when the set can hold a
            /// NULL, a value that merely does not fit is not that NULL.
            non_member_rows = mergeNullMaps(std::move(non_member_rows), converted_nullable.tryGetNullMapColumnPtr());
        }
        else
        {
            values = castColumnAccurateSkipNulls(probe, key_type_without_nullable, cast_cache.get());
        }

        /// The NULLs of the probe, kept in the null map of a `Nullable` or the discriminators of a `Variant`,
        /// stay out of the conversion. With `transform_null_in = 1`, a nullable key type keeps them to match
        /// a NULL of the set. Otherwise they are not members: with `transform_null_in = 0` the set holds no
        /// NULL and stores the nested columns of nullable keys, see `insertFromColumns`, and a non-nullable
        /// key type has no NULL to match. Nullable fields inside a non-null tuple remain part of the key
        /// value in either mode.
        if (transform_null_in && key_type->isNullable())
        {
            if (null_map)
                result = ColumnNullable::create(values, null_map);
            else
                result = makeNullable(values);
            if (!compare_nulls)
                non_member_rows = mergeNullMaps(std::move(non_member_rows), null_map);
        }
        else
        {
            result = std::move(values);
            non_member_rows = mergeNullMaps(std::move(non_member_rows), null_map);
        }
    }

    non_member_rows = mergeNullMaps(std::move(non_member_rows), getDateTime64CastLossMap(probe, key_type, cast_cache.get()));
    return result;
}

ColumnPtr Set::execute(const ColumnsWithTypeAndName & columns, bool negative, bool compare_nulls) const
{
    size_t num_key_columns = columns.size();

    if (0 == num_key_columns)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No columns passed to Set::execute method.");

    auto res = ColumnUInt8::create();
    ColumnUInt8::Container & vec_res = res->getData();
    vec_res.resize(columns.at(0).column->size());

    if (vec_res.empty())
        return res;

    std::shared_lock lock(rwlock);

    /// If the set is empty.
    if (data_types.empty())
    {
        if (negative)
            memset(vec_res.data(), 1, vec_res.size());
        else
            memset(vec_res.data(), 0, vec_res.size());
        return res;
    }

    checkColumnsNumber(num_key_columns);

    /// The key columns converted to the key types of the set, and the columns that own them.
    ColumnRawPtrs key_columns;
    key_columns.reserve(num_key_columns);
    Columns materialized_columns;
    materialized_columns.reserve(num_key_columns);

    ColumnPtr non_member_rows;
    for (size_t i = 0; i < num_key_columns; ++i)
    {
        materialized_columns.emplace_back(castToKeyType(columns.at(i), i, non_member_rows, compare_nulls));
        key_columns.emplace_back(materialized_columns.back().get());
    }

    std::optional<NullMapView> null_map;
    if (non_member_rows)
        null_map = assert_cast<const ColumnUInt8 &>(*non_member_rows).getData();

    /// Hash tables compare floating point keys bitwise, but `-0.` is equal to `0.`.
    replaceNegativeZeros(key_columns, materialized_columns);

    executeKeyColumns(key_columns, vec_res, negative, null_map);

    if (!tuple_widths.empty())
        matchTupleKeys(columns, key_columns, vec_res, negative, null_map);

    if (!dynamic_fixed_string_widths.empty() && isString(removeLowCardinalityAndNullable(columns.front().type)))
    {
        ColumnPtr probe = columns.front().column->convertToFullColumnIfConst()->convertToFullColumnIfLowCardinality();
        matchDynamicFixedStringKeys(*probe, vec_res, negative, null_map);
    }

    /// The set is usually built before the rest of the query takes its memory, so it also spills while it is
    /// used. Spilling takes the lock exclusively, so this lookup releases its shared lock first.
    if (!disk_set && isSpillNeededAfterBuild())
    {
        /// The reason reads the table, which a concurrent spill can replace once the lock is released.
        const auto reason = fmt::format(
            "query memory with the {} of the set on disk exceeds the spill threshold",
            formatReadableSizeWithBinarySuffix(estimateMemoryOfDiskSet()));
        lock.unlock();
        spillAfterBuild(reason);
    }
    return res;
}

void Set::executeKeyColumns(
    const ColumnRawPtrs & key_columns, ColumnUInt8::Container & result, bool negative, std::optional<NullMapView> null_map) const
{
    if (disk_set)
        executeDiskSet(key_columns, result, negative, null_map);
    else
        data->callOnMethod([&](auto & method) { executeImpl(method, key_columns, result, negative, result.size(), null_map); });
}

/// Keep only combinations present in a stored row. Taking the Cartesian product of
/// independent width sets would make a wide tuple prohibitively expensive to probe.
void Set::recordTupleWidths(const ColumnRawPtrs & keys)
{
    /// Insertion and probing visit Dynamic leaves in depth-first order. Other
    /// fields remain part of the hash key but need no width information.
    VectorWithMemoryTracking<const ColumnDynamic *> dynamic_keys;
    auto collect = [&](auto && self, const IColumn & field) -> void
    {
        if (const auto * dynamic = typeid_cast<const ColumnDynamic *>(&field))
            dynamic_keys.push_back(dynamic);
        else if (const auto * nullable = typeid_cast<const ColumnNullable *>(&field))
            self(self, nullable->getNestedColumn());
        else if (const auto * tuple = typeid_cast<const ColumnTuple *>(&field))
            for (const auto & child : tuple->getColumns())
                self(self, *child);
    };
    for (const auto * key : keys)
        collect(collect, *key);
    if (dynamic_keys.empty())
        return;

    Widths widths(dynamic_keys.size());
    for (size_t row = 0; row < keys.front()->size(); ++row)
    {
        bool found = false;
        for (size_t i = 0; i < dynamic_keys.size(); ++i)
        {
            const auto type = dynamic_keys[i]->getTypeAt(row);
            const auto * fixed = typeid_cast<const DataTypeFixedString *>(type.get());
            widths[i] = fixed ? fixed->getN() : 0;
            found |= fixed != nullptr;
        }
        if (found)
            tuple_widths.insert(widths);
    }
}

void Set::matchTupleKeys(
    const ColumnsWithTypeAndName & columns, const ColumnRawPtrs & keys,
    ColumnUInt8::Container & result, bool negative, std::optional<NullMapView> null_map) const
{
    /// Exact matches and null rows cannot benefit from any width pattern.
    size_t first_candidate = 0;
    while (first_candidate < result.size()
           && (result[first_candidate] != negative || (null_map && (*null_map)[first_candidate])))
        ++first_candidate;
    if (first_candidate == result.size())
        return;

    Columns probes;
    auto collect = [&](auto && self, const IDataType & target, const DataTypePtr & type, const ColumnPtr & probe) -> bool
    {
        /// A probe can still be nullable after the set has stripped its outer null map.
        if (const auto * nullable = typeid_cast<const DataTypeNullable *>(&target))
            return self(self, *nullable->getNestedType(), type, probe);
        if (const auto * tuple = typeid_cast<const DataTypeTuple *>(&target))
        {
            if (const auto * nullable = typeid_cast<const ColumnNullable *>(probe.get()))
                return self(self, target, removeNullable(type), nullable->getNestedColumnPtr());
            const auto * source = typeid_cast<const DataTypeTuple *>(type.get());
            if (!source || source->getElements().size() != tuple->getElements().size())
                return false;
            const auto & fields = assert_cast<const ColumnTuple &>(*probe);
            for (size_t i = 0; i < tuple->getElements().size(); ++i)
                if (!self(self, *tuple->getElements()[i], source->getElements()[i], fields.getColumnPtr(i)))
                    return false;
        }
        else if (isDynamic(target))
            probes.push_back(isString(removeLowCardinalityAndNullable(type)) ? probe->convertToFullColumnIfLowCardinality() : nullptr);
        return true;
    };
    for (size_t i = 0; i < keys.size(); ++i)
        if (!collect(collect, *data_types[i], columns[i].type, columns[i].column->convertToFullColumnIfConst()))
            return;

    const auto context = CurrentThread::tryGetQueryContext();
    const auto status = context ? context->getProcessListElementSafe() : nullptr;
    for (const auto & widths : tuple_widths)
    {
        /// Cast and probe in batches. Only String positions of
        /// this width pattern need padding. Keep the other keys in the same order.
        VectorWithMemoryTracking<size_t> padded;
        size_t bytes_per_row = 0;
        for (size_t i = 0; i < probes.size(); ++i)
        {
            if (widths[i] && probes[i])
            {
                padded.push_back(i);
                bytes_per_row += widths[i];
            }
        }
        if (bytes_per_row == 0)
            continue;

        const size_t batch_size = std::clamp<size_t>((1 << 20) / bytes_per_row, 1, 4096);
        for (size_t begin = first_candidate; begin < result.size(); begin += batch_size)
        {
            if (status && !status->checkTimeLimit())
                throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Timeout exceeded while matching Dynamic tuple keys in IN");

            auto selector = ColumnUInt64::create();
            auto & rows = selector->getData();
            const size_t end = std::min(begin + batch_size, result.size());
            rows.reserve(end - begin);
            for (size_t row = begin; row < end; ++row)
            {
                if (result[row] != negative || (null_map && (*null_map)[row]))
                    continue;

                if (std::ranges::all_of(padded, [&](size_t i)
                    {
                        if (probes[i]->isNullAt(row))
                            return false;
                        const auto bytes = probes[i]->getDataAt(row);
                        return bytes.size() <= widths[i] || bytes.find_first_not_of('\0', widths[i]) == std::string_view::npos;
                    }))
                    rows.push_back(row);
            }
            if (rows.empty())
                continue;

            size_t leaf = 0;
            auto build_key = [&](auto && self, const DataTypePtr & target, const IColumn & key) -> ColumnPtr
            {
                if (const auto * nullable = typeid_cast<const DataTypeNullable *>(target.get()))
                {
                    const auto & column = assert_cast<const ColumnNullable &>(key);
                    auto nested = self(self, nullable->getNestedType(), column.getNestedColumn());
                    const auto * map = column.tryGetNullMapColumn();
                    return ColumnNullable::create(std::move(nested), map ? map->index(*selector, 0) : nullptr);
                }
                if (const auto * tuple = typeid_cast<const DataTypeTuple *>(target.get()))
                {
                    const auto & fields = assert_cast<const ColumnTuple &>(key);
                    if (tuple->getElements().empty())
                        return key.index(*selector, 0);
                    Columns children;
                    children.reserve(tuple->getElements().size());
                    for (size_t i = 0; i < tuple->getElements().size(); ++i)
                        children.push_back(self(self, tuple->getElements()[i], fields.getColumn(i)));
                    return ColumnTuple::create(std::move(children));
                }
                if (!isDynamic(target))
                    return key.index(*selector, 0);

                const size_t i = leaf;
                ++leaf;
                const size_t width = widths[i];
                if (!width || !probes[i])
                    return key.index(*selector, 0);

                auto fixed = ColumnFixedString::create(width);
                fixed->reserve(rows.size());
                for (const auto row : rows)
                {
                    const auto prefix = probes[i]->getDataAt(row).substr(0, width);
                    fixed->insertData(prefix.data(), prefix.size());
                }
                return castColumnAccurate({std::move(fixed), make_intrusive<DataTypeFixedString>(width), ""}, target, cast_cache.get());
            };

            Columns owned;
            ColumnRawPtrs candidate;
            owned.reserve(keys.size());
            candidate.reserve(keys.size());
            for (size_t i = 0; i < keys.size(); ++i)
            {
                owned.emplace_back(build_key(build_key, data_types[i], *keys[i]));
                candidate.push_back(owned.back().get());
            }

            ColumnUInt8::Container matches(rows.size());
            executeKeyColumns(candidate, matches, false, std::nullopt);
            for (size_t i = 0; i < rows.size(); ++i)
                if (matches[i])
                    result[rows[i]] = !negative;
        }
    }
}

void Set::matchDynamicFixedStringKeys(
    const IColumn & probe, ColumnUInt8::Container & result, bool negative, std::optional<NullMapView> null_map) const
{
    /// Try occupied `FixedString` alternatives using the same hash lookup as the original `String` probe.
    /// Padding (or dropping only zero bytes beyond the width) implements the mixed-type comparison
    /// while the original lookup keeps `'a'` and `'a\0'` distinct for `String` alternatives.
    VectorWithMemoryTracking<size_t> unmatched;
    for (size_t row = 0; row < result.size(); ++row)
        if (result[row] == negative && !probe.isNullAt(row) && !(null_map && (*null_map)[row]))
            unmatched.push_back(row);

    const auto query_context = CurrentThread::tryGetQueryContext();
    const auto query_status = query_context ? query_context->getProcessListElementSafe() : nullptr;
    for (size_t width : dynamic_fixed_string_widths)
    {
        if (unmatched.empty())
            break;

        const auto fixed_type = make_intrusive<DataTypeFixedString>(width);
        /// Keep padding scratch space bounded even for wide alternatives.
        const size_t batch_size = std::clamp<size_t>((1 << 20) / width, 1, 4096);
        size_t remaining = 0;
        for (size_t begin = 0; begin < unmatched.size(); begin += batch_size)
        {
            if (query_status && !query_status->checkTimeLimit())
                throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Timeout exceeded while matching Dynamic keys in IN");

            auto fixed = ColumnFixedString::create(width);
            VectorWithMemoryTracking<size_t> candidates;
            const size_t end = std::min(begin + batch_size, unmatched.size());
            candidates.reserve(end - begin);
            for (size_t i = begin; i < end; ++i)
            {
                const size_t row = unmatched[i];
                const auto bytes = probe.getDataAt(row);
                if (bytes.size() > width && bytes.find_first_not_of('\0', width) != std::string_view::npos)
                {
                    unmatched[remaining] = row;
                    ++remaining;
                    continue;
                }

                const auto prefix = bytes.substr(0, width);
                fixed->insertData(prefix.data(), prefix.size());
                candidates.push_back(row);
            }

            if (candidates.empty())
                continue;

            const auto keys = castColumnAccurate({std::move(fixed), fixed_type, ""}, data_types.front(), cast_cache.get());
            ColumnUInt8::Container matches(candidates.size());
            executeKeyColumns({keys.get()}, matches, false, std::nullopt);
            for (size_t i = 0; i < candidates.size(); ++i)
            {
                const size_t row = candidates[i];
                if (matches[i])
                    result[row] = !negative;
                else
                {
                    unmatched[remaining] = row;
                    ++remaining;
                }
            }
        }
        unmatched.resize(remaining);
    }
}

bool Set::hasDynamicFixedStringKeys() const
{
    std::shared_lock lock(rwlock);
    return !dynamic_fixed_string_widths.empty() || !tuple_widths.empty();
}

bool Set::hasNull() const
{
    checkIsCreated();

    if (!transform_null_in)
        return false;

    if (data_types.size() != 1)
        return false;

    if (!data_types[0]->isNullable())
        return false;

    auto col = data_types[0]->createColumn();
    col->insert(Field());
    auto res = execute({ColumnWithTypeAndName(std::move(col), data_types[0], std::string())}, false);
    return res->getBool(0);
}

bool Set::empty() const
{
    std::shared_lock lock(rwlock);
    return data && data->empty();
}

size_t Set::getTotalRowCount() const
{
    std::shared_lock lock(rwlock);

    if (disk_set)
        return disk_set->getTotalRowCount();

    chassert(data);
    return data->getTotalRowCount();
}

size_t Set::getTotalByteCount() const
{
    std::shared_lock lock(rwlock);

    if (disk_set)
        return disk_set->getTotalByteCount();

    chassert(data);
    return data->getTotalByteCount();
}


template <typename Method>
void NO_INLINE Set::executeImpl(
    Method & method,
    const ColumnRawPtrs & key_columns,
    ColumnUInt8::Container & vec_res,
    bool negative,
    size_t rows,
    std::optional<NullMapView> null_map) const
{
    auto execute = [&]<bool has_null_map>() ALWAYS_INLINE
    {
        ColumnsHashing::withStateForAskedRows<typename Method::State>(
            rows,
            has_null_map,
            [&] { return rows - countBytesInFilter(null_map->data(), 0, rows); },
            [&]<typename State>(bool asks_few_rows) ALWAYS_INLINE
            { executeImplCase<Method, State, has_null_map>(method, key_columns, vec_res, negative, rows, null_map, asks_few_rows); });
    };

    /// `execute` casts most keys with `castColumnAccurateOrNull`, so a probe without NULLs has an all-zero null map.
    if (null_map && !memoryIsZero(null_map->data(), 0, rows))
        execute.template operator()<true>();
    else
        execute.template operator()<false>();
}


template <typename Method, typename State, bool has_null_map>
void NO_INLINE Set::executeImplCase(
    Method & method,
    const ColumnRawPtrs & key_columns,
    ColumnUInt8::Container & vec_res,
    bool negative,
    size_t rows,
    std::optional<NullMapView> null_map,
    bool asks_few_rows) const
{
    Arena pool;
    State state(
        key_columns,
        key_sizes,
        nullptr,
        {.skips_rows = has_null_map, .asks_few_rows = asks_few_rows, .skipped_rows = has_null_map ? null_map->data() : nullptr});

    /// Clustered key columns (e.g. a primary key prefix) arrive in runs of equal consecutive
    /// rows. The consecutive-keys optimization in ColumnsHashing handles them inside `findKey`:
    /// the last-element cache compares the key with the previous row's before probing the hash
    /// table, and `HashMethodHashed` additionally compares the raw key bytes before even
    /// calculating the hash.
    ///
    /// Since LLVM 23 a reference argument is known to be dereferenceable only at function entry, so after the calls
    /// above the loads of the hash table fields (`buf`, `mask`, `has_zero`), which are conditional on the consecutive-keys
    /// and zero-key checks, could no longer be hoisted and were repeated on every row. The assumption hoists them again.
    __builtin_assume_dereferenceable(&method.data, sizeof(method.data));
    for (size_t i = 0; i < rows; ++i)
    {
        if (has_null_map && (*null_map)[i])
        {
            vec_res[i] = negative;
        }
        else
        {
            auto find_result = state.findKey(method.data, i, pool);
            vec_res[i] = negative ^ find_result.isFound();
        }
    }
}


void Set::checkColumnsNumber(size_t num_key_columns) const
{
    if (data_types.size() != num_key_columns)
    {
        throw Exception(ErrorCodes::NUMBER_OF_COLUMNS_DOESNT_MATCH,
                        "Number of columns in section IN doesn't match. {} at left, {} at right.",
                        num_key_columns, data_types.size());
    }
}

bool Set::areTypesEqual(size_t set_type_idx, const DataTypePtr & other_type) const
{
    /// Out-of-bound access can happen when same set expression built with different columns.
    /// Caller may call this method to make sure that the set is indeed the one they want
    /// without awaring data_types.size().
    if (set_type_idx >= data_types.size())
        return false;
    return removeNullable(recursiveRemoveLowCardinality(data_types[set_type_idx]))
        ->equals(*removeNullable(recursiveRemoveLowCardinality(other_type)));
}

void Set::checkTypesEqual(size_t set_type_idx, const DataTypePtr & other_type) const
{
    if (!this->areTypesEqual(set_type_idx, other_type))
        throw Exception(ErrorCodes::TYPE_MISMATCH, "Types of column {} in section IN don't match: "
                        "{} on the left, {} on the right", toString(set_type_idx + 1),
                        other_type->getName(), data_types[set_type_idx]->getName());
}

static UInt64 getNextMergeTreeSetIndexId()
{
    static std::atomic<UInt64> counter{0};
    return counter.fetch_add(1, std::memory_order_relaxed);
}

template <typename T, typename FieldValueRange>
static std::optional<BoolMask> checkInRangeSingleIntegerColumn(
    const IColumn & column, const FieldValueRange & range, bool all_keys)
{
    if (!range.left.isNormal() || !range.right.isNormal())
        return std::nullopt;

    const auto * typed_column = typeid_cast<const ColumnVector<T> *>(&column);
    if (!typed_column)
        return std::nullopt;

    const auto & values = typed_column->getData();
    const T left = static_cast<const ColumnVector<T> &>(*range.left.column).getData()[0];
    const T right = static_cast<const ColumnVector<T> &>(*range.right.column).getData()[0];
    /// Let the general path validate ranges that can produce inverted search positions.
    if (left > right || (left == right && !range.left_included && !range.right_included))
        return std::nullopt;

    size_t begin = 0;
    size_t length = values.size();
    while (length > 1)
    {
        const size_t half = length / 2;
        const T value = values[begin + half - 1];
        const bool below = value < left || (value == left && !range.left_included);
        begin = below ? begin + half : begin;
        length -= half;
    }
    if (length)
        begin += values[begin] < left || (values[begin] == left && !range.left_included);

    const bool can_be_true = begin < values.size()
        && (values[begin] < right || (values[begin] == right && range.right_included));
    return BoolMask{can_be_true, all_keys && left == right ? !can_be_true : true};
}

template <typename FieldValueRange>
static std::optional<BoolMask> checkInRangeSingleColumn(
    const IColumn & column, const FieldValueRange & range, bool all_keys)
{
    switch (column.getDataType())
    {
        case TypeIndex::UInt8: return checkInRangeSingleIntegerColumn<UInt8>(column, range, all_keys);
        case TypeIndex::UInt16: return checkInRangeSingleIntegerColumn<UInt16>(column, range, all_keys);
        case TypeIndex::UInt32: return checkInRangeSingleIntegerColumn<UInt32>(column, range, all_keys);
        case TypeIndex::UInt64: return checkInRangeSingleIntegerColumn<UInt64>(column, range, all_keys);
        case TypeIndex::Int8: return checkInRangeSingleIntegerColumn<Int8>(column, range, all_keys);
        case TypeIndex::Int16: return checkInRangeSingleIntegerColumn<Int16>(column, range, all_keys);
        case TypeIndex::Int32: return checkInRangeSingleIntegerColumn<Int32>(column, range, all_keys);
        case TypeIndex::Int64: return checkInRangeSingleIntegerColumn<Int64>(column, range, all_keys);
        default: return std::nullopt;
    }
}

/// Whether a column holding at most one value keeps a small, bounded size however often it is updated.
/// `LowCardinality` grows its dictionary on every insert; `ColumnTuple` does not report fixed-width values even when its elements do.
static bool keepsBoundedSizeWhenReused(const IColumn & column)
{
    if (column.lowCardinality())
        return false;
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(&column))
        return keepsBoundedSizeWhenReused(nullable->getNestedColumn());
    if (column.valuesHaveFixedSize())
        return true;
    const auto * tuple = typeid_cast<const ColumnTuple *>(&column);
    return tuple && std::ranges::all_of(tuple->getColumns(), [](const auto & element) { return keepsBoundedSizeWhenReused(*element); });
}

MergeTreeSetIndex::MergeTreeSetIndex(
    const Columns & set_elements, std::vector<KeyTuplePositionMapping> && indexes_mapping_, const Set * source_set)
    : has_all_keys(set_elements.size() == indexes_mapping_.size())
    , indexes_mapping(std::move(indexes_mapping_))
    , instance_id(getNextMergeTreeSetIndexId())
{
    ::sort(indexes_mapping.begin(), indexes_mapping.end(),
        [](const KeyTuplePositionMapping & l, const KeyTuplePositionMapping & r)
        {
            return std::tie(l.key_index, l.tuple_index) < std::tie(r.key_index, r.tuple_index);
        });

    /// Deduplicate key columns. This can make the condition weaker, e.g.:
    ///     (x + 1, x + 2) IN (10, 10)
    /// effectively turns into:
    ///     (x + 1) IN (10)
    indexes_mapping.erase(std::unique(
        indexes_mapping.begin(), indexes_mapping.end(),
        [](const KeyTuplePositionMapping & l, const KeyTuplePositionMapping & r)
        {
            return l.key_index == r.key_index;
        }), indexes_mapping.end());

    size_t tuple_size = indexes_mapping.size();
    ordered_set.resize(tuple_size);

    for (size_t i = 0; i < tuple_size; ++i)
        ordered_set[i] = set_elements[indexes_mapping[i].tuple_index];

    /// Reuse the set's sorted copy only for an index over all of its own columns, unconverted and in order.
    bool use_sorted_set_elements = false;
    if (source_set && tuple_size > 0 && source_set->isCreated())
    {
        const Columns source_elements = source_set->getSetElements();
        use_sorted_set_elements = tuple_size == source_elements.size();
        for (size_t i = 0; use_sorted_set_elements && i < tuple_size; ++i)
            use_sorted_set_elements = indexes_mapping[i].tuple_index == i && ordered_set[i].get() == source_elements[i].get();
    }

    if (use_sorted_set_elements)
    {
        shared_ordered_set = source_set->getSortedSetElements();
        ordered_set = *shared_ordered_set;
    }
    else
        ordered_set = sortSetIndexColumns(ordered_set);

    /// Only fixed-width key columns and tuples of them keep the cached ranges buffer small and bounded: their
    /// columns hold at most one value, so reuse cannot grow them. Variable-width columns
    /// (e.g. `ColumnString`) do not release reserved capacity on popBack, so caching them in
    /// thread-local storage could pin arbitrarily large buffers after the query ends.
    cache_ranges = std::all_of(ordered_set.begin(), ordered_set.end(),
        [](const ColumnPtr & column) { return keepsBoundedSizeWhenReused(*column); });
}

MergeTreeSetIndex::FieldValueRanges & MergeTreeSetIndex::getFieldValueRangesBuffer(FieldValueRanges & scratch) const
{
    size_t tuple_size = indexes_mapping.size();

    if (!cache_ranges)
    {
        /// Query-scoped scratch buffer: normally tracked, freed when the caller returns.
        scratch.reserve(tuple_size);
        for (size_t i = 0; i < tuple_size; ++i)
            scratch.emplace_back(*ordered_set[i]);
        return scratch;
    }

    struct CacheEntry
    {
        UInt64 set_index_id;
        FieldValueRanges ranges;
    };
    /// Must exceed the number of IN-set key conditions checked per mark within one query,
    /// otherwise every call misses and rebuilds the buffer as before this cache existed.
    static constexpr size_t max_entries = 8;
    thread_local std::vector<CacheEntry> cache;

    for (auto & entry : cache)
        if (entry.set_index_id == instance_id)
            return entry.ranges;

    /// The cache outlives the query, so its memory (also freed here on eviction) must not be
    /// charged to whichever query happens to be running on this thread. See FieldValue::update
    /// for the same blocker on reallocations of the cached columns.
    ServerOwnedMemoryScope blocker;

    FieldValueRanges ranges;
    ranges.reserve(tuple_size);
    for (size_t i = 0; i < tuple_size; ++i)
        ranges.emplace_back(*ordered_set[i], /*block_memory_tracker=*/ true);

    if (cache.size() >= max_entries)
        cache.erase(cache.begin());
    cache.push_back({instance_id, std::move(ranges)});
    return cache.back().ranges;
}

/** Return the BoolMask where:
  * 1: the intersection of the set and the range is non-empty
  * 2: the range contains elements not in the set
  */
BoolMask MergeTreeSetIndex::checkInRange(
    const std::vector<int> & key_col_to_sparse_pos,
    const Ranges & sparse_key_ranges,
    const DataTypes & sparse_data_types,
    size_t first_function_number,
    bool single_point) const
{
    auto get_sparse_info = [&](size_t key_column) -> std::pair<bool, size_t>
    {
        bool is_key_col_present = (key_column < key_col_to_sparse_pos.size() && key_col_to_sparse_pos[key_column] != -1);
        const size_t sparse_pos = is_key_col_present ? static_cast<size_t>(key_col_to_sparse_pos[key_column]) : 0;
        return {is_key_col_present, sparse_pos};
    };

    size_t tuple_size = indexes_mapping.size();

    FieldValueRanges scratch;
    FieldValueRanges & ranges = getFieldValueRangesBuffer(scratch);
    size_t function_number = first_function_number;
    for (size_t i = 0; i < tuple_size; ++i)
    {
        const size_t mapping_first_function_number = function_number;
        function_number += indexes_mapping[i].functions.size();

        size_t key_column = indexes_mapping[i].key_index;
        auto [is_key_col_present, sparse_pos] = get_sparse_info(key_column);

        FieldValueRange & range = ranges[i];

        if (!is_key_col_present)
        {
            /// We have no range information for this key column.
            /// Most likely earlier columns were high cardinality, so this column and later column marks were not loaded into memory
            /// Treat it as completely unconstrained; since we do not have the type information,
            /// we do not know whether to createWholeUniverse() or createWholeUniverseWithoutNull().
            /// So, we choose the more relaxed option:
            /// [-inf, +inf] instead of ( -inf, +inf ).
            range.left.update(NEGATIVE_INFINITY);
            range.right.update(POSITIVE_INFINITY);
            range.left_included = true;
            range.right_included = true;
            continue;
        }

        const Range * key_range = &sparse_key_ranges[sparse_pos];
        std::optional<Range> new_range;
        if (!indexes_mapping[i].functions.empty())
        {
            new_range = KeyCondition::applyMonotonicFunctionsChainToRange(
                *key_range,
                indexes_mapping[i].functions,
                mapping_first_function_number,
                sparse_data_types[sparse_pos],
                single_point);

            if (!new_range)
                return {true, true};
            key_range = &*new_range;
        }

        range.left.update(key_range->left);
        range.right.update(key_range->right);
        range.left_included = key_range->left_included;
        range.right_included = key_range->right_included;
    }

    if (tuple_size == 1)
        if (auto result = checkInRangeSingleColumn(*ordered_set[0], ranges[0], has_all_keys))
            return *result;

    /// lhs < rhs return -1
    /// lhs == rhs return 0
    /// lhs > rhs return 1
    auto compare = [](const IColumn & lhs, const FieldValue & rhs, size_t row)
    {
        if (rhs.isNegativeInfinity())
            return +1;
        if (rhs.isPositiveInfinity())
            return lhs.isNullAt(row) ? 0 : -1; // +Inf == +Inf
        return lhs.compareAt(row, 0, *rhs.column, 1);
    };

    /// Because ordered_set is sorted lexicographically, the elements we're looking for are
    /// consecutive. Use binary search to find the range of indices.

    /// The part about left_included/right_included is a little tricky. It was initially implemented
    /// incorrectly:
    ///   begin = lower_bound(..., left_point, tuple_less_unaware_of_includedness);
    ///   if (!all(ranges[..].left_included) && equals(left_point, begin))
    ///       begin += 1;
    /// This breaks on the following example:
    ///   key_ranges = [(0, +inf), (-inf, +inf)]  (the 0 is not included),
    ///   ordered_set = [[0], [0]].
    /// The incorrect implementation would output begin == 0 and conclude that the set element is
    /// inside the range (it isn't). The `begin += 1` won't happen because (0, 0) != (0, -inf).

    auto indices = collections::range(0, size());
    size_t begin = std::partition_point(indices.begin(), indices.end(), [&](size_t row)
        {
            /// Return true if set[row] is below the key range.
            for (size_t i = 0; i < tuple_size; ++i)
            {
                int cmp = compare(*ordered_set[i], ranges[i].left, row);

                if (cmp > 0)
                    return false;
                /// Note: if some range has left_included == false then the left ends of all
                /// subsequent ranges' don't matter. (Symmetrically for right.)
                /// It's the only way to make sense of the notion of a range of tuples where the
                /// included/excluded flags are given per element.
                if (cmp < 0 || (cmp == 0 && !ranges[i].left_included))
                    return true;
            }
            return false;
        }) - indices.begin();
    auto not_above = [&](size_t row)
        {
            /// Return false if set[row] is above the key range.
            for (size_t i = 0; i < tuple_size; ++i)
            {
                int cmp = compare(*ordered_set[i], ranges[i].right, row);

                if (cmp > 0 || (cmp == 0 && !ranges[i].right_included))
                    return false;
                if (cmp < 0)
                    return true;
            }
            return true;
        };

    /// The set is sorted: set[begin] decides whether an element lies in the range, and set[begin - 1], which is below
    /// the range, can be above it as well only when the range is inverted.
    bool can_be_true = begin < size() && not_above(begin);

    if (!can_be_true && begin > 0 && !not_above(begin - 1))
    {
        /// No set element can lie in an empty input key range (e.g. the open interval between two adjacent integers).
        for (const auto & mapping : indexes_mapping)
        {
            auto [is_key_col_present, sparse_pos] = get_sparse_info(mapping.key_index);
            if (is_key_col_present && sparse_key_ranges[sparse_pos].empty())
                return {false, true};
        }

        /// TODO: Remove the #ifndef and always throw after
        ///       https://github.com/ClickHouse/ClickHouse/issues/90461 is fixed.
        ///       (What happens here is: the applyMonotonicFunctionsChainToRange call above applies
        ///        nonmonotonic functions, and we end up with left > right.)
#ifndef NDEBUG
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid binary search result in MergeTreeSetIndex");
#else
        return {true, true};
#endif
    }

    /// A special case of 1-element KeyRange. It's useful for partition pruning.
    bool at_most_one_element_range = true;
    for (size_t i = 0; i < tuple_size; ++i)
    {
        auto & r = ranges[i];
        if (r.left.isNormal() && r.right.isNormal())
        {
            if (0 != r.left.column->compareAt(0, 0, *r.right.column, 1))
            {
                at_most_one_element_range = false;
                break;
            }
        }
        else if ((r.left.isPositiveInfinity() && r.right.isPositiveInfinity()) || (r.left.isNegativeInfinity() && r.right.isNegativeInfinity()))
        {
            /// Special value equality.
        }
        else
        {
            at_most_one_element_range = false;
            break;
        }
    }
    if (at_most_one_element_range && has_all_keys)
    {
        /// Here we know that there is at most one element in range.
        /// The main difference with the normal case is that we can definitely say that
        /// condition in this range is always TRUE (can_be_false = 0) or always FALSE (can_be_true = 0).
        return {can_be_true, !can_be_true};
    }

    return {can_be_true, true};
}

BoolMask MergeTreeSetIndex::checkInRange(const Ranges & key_ranges, const DataTypes & data_types, size_t first_function_number, bool single_point) const
{
    size_t tuple_size = indexes_mapping.size();

    FieldValueRanges scratch;
    FieldValueRanges & ranges = getFieldValueRangesBuffer(scratch);
    size_t function_number = first_function_number;
    for (size_t i = 0; i < tuple_size; ++i)
    {
        const size_t mapping_first_function_number = function_number;
        function_number += indexes_mapping[i].functions.size();

        if (indexes_mapping[i].key_index >= key_ranges.size())
            return {true, true};

        const Range * key_range = &key_ranges[indexes_mapping[i].key_index];
        std::optional<Range> new_range;
        if (!indexes_mapping[i].functions.empty())
        {
            new_range = KeyCondition::applyMonotonicFunctionsChainToRange(
                *key_range,
                indexes_mapping[i].functions,
                mapping_first_function_number,
                data_types[indexes_mapping[i].key_index],
                single_point);

            if (!new_range)
                return {true, true};
            key_range = &*new_range;
        }

        FieldValueRange & range = ranges[i];
        range.left.update(key_range->left);
        range.right.update(key_range->right);
        range.left_included = key_range->left_included;
        range.right_included = key_range->right_included;
    }

    if (tuple_size == 1)
        if (auto result = checkInRangeSingleColumn(*ordered_set[0], ranges[0], has_all_keys))
            return *result;

    /// lhs < rhs return -1
    /// lhs == rhs return 0
    /// lhs > rhs return 1
    auto compare = [](const IColumn & lhs, const FieldValue & rhs, size_t row)
    {
        if (rhs.isNegativeInfinity())
            return +1;
        if (rhs.isPositiveInfinity())
            return lhs.isNullAt(row) ? 0 : -1; // +Inf == +Inf
        return lhs.compareAt(row, 0, *rhs.column, 1);
    };

    /// Because ordered_set is sorted lexicographically, the elements we're looking for are
    /// consecutive. Use binary search to find the range of indices.

    /// The part about left_included/right_included is a little tricky. It was initially implemented
    /// incorrectly:
    ///   begin = lower_bound(..., left_point, tuple_less_unaware_of_includedness);
    ///   if (!all(ranges[..].left_included) && equals(left_point, begin))
    ///       begin += 1;
    /// This breaks on the following example:
    ///   key_ranges = [(0, +inf), (-inf, +inf)]  (the 0 is not included),
    ///   ordered_set = [[0], [0]].
    /// The incorrect implementation would output begin == 0 and conclude that the set element is
    /// inside the range (it isn't). The `begin += 1` won't happen because (0, 0) != (0, -inf).

    auto indices = collections::range(0, size());
    size_t begin = std::partition_point(indices.begin(), indices.end(), [&](size_t row)
        {
            /// Return true if set[row] is below the key range.
            for (size_t i = 0; i < tuple_size; ++i)
            {
                int cmp = compare(*ordered_set[i], ranges[i].left, row);

                if (cmp > 0)
                    return false;
                /// Note: if some range has left_included == false then the left ends of all
                /// subsequent ranges' don't matter. (Symmetrically for right.)
                /// It's the only way to make sense of the notion of a range of tuples where the
                /// included/excluded flags are given per element.
                if (cmp < 0 || (cmp == 0 && !ranges[i].left_included))
                    return true;
            }
            return false;
        }) - indices.begin();
    auto not_above = [&](size_t row)
        {
            /// Return false if set[row] is above the key range.
            for (size_t i = 0; i < tuple_size; ++i)
            {
                int cmp = compare(*ordered_set[i], ranges[i].right, row);

                if (cmp > 0 || (cmp == 0 && !ranges[i].right_included))
                    return false;
                if (cmp < 0)
                    return true;
            }
            return true;
        };

    /// The set is sorted: set[begin] decides whether an element lies in the range, and set[begin - 1], which is below
    /// the range, can be above it as well only when the range is inverted.
    bool can_be_true = begin < size() && not_above(begin);

    if (!can_be_true && begin > 0 && !not_above(begin - 1))
    {
        /// No set element can lie in an empty input key range (e.g. the open interval between two adjacent integers).
        for (const auto & mapping : indexes_mapping)
        {
            if (key_ranges[mapping.key_index].empty())
                return {false, true};
        }

        /// TODO: Remove the #ifndef and always throw after
        ///       https://github.com/ClickHouse/ClickHouse/issues/90461 is fixed.
        ///       (What happens here is: the applyMonotonicFunctionsChainToRange call above applies
        ///        nonmonotonic functions, and we end up with left > right.)
#ifndef NDEBUG
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid binary search result in MergeTreeSetIndex");
#else
        return {true, true};
#endif
    }

    /// A special case of 1-element KeyRange. It's useful for partition pruning.
    bool at_most_one_element_range = true;
    for (size_t i = 0; i < tuple_size; ++i)
    {
        auto & r = ranges[i];
        if (r.left.isNormal() && r.right.isNormal())
        {
            if (0 != r.left.column->compareAt(0, 0, *r.right.column, 1))
            {
                at_most_one_element_range = false;
                break;
            }
        }
        else if ((r.left.isPositiveInfinity() && r.right.isPositiveInfinity()) || (r.left.isNegativeInfinity() && r.right.isNegativeInfinity()))
        {
            /// Special value equality.
        }
        else
        {
            at_most_one_element_range = false;
            break;
        }
    }
    if (at_most_one_element_range && has_all_keys)
    {
        /// Here we know that there is at most one element in range.
        /// The main difference with the normal case is that we can definitely say that
        /// condition in this range is always TRUE (can_be_false = 0) or always FALSE (can_be_true = 0).
        return {can_be_true, !can_be_true};
    }

    return {can_be_true, true};
}

bool MergeTreeSetIndex::hasMonotonicFunctionsChain() const
{
    for (const auto & mapping : indexes_mapping)
        if (!mapping.functions.empty())
            return true;
    return false;
}

void MergeTreeSetIndex::FieldValue::update(const Field & x)
{
    if (x.isNegativeInfinity() || x.isPositiveInfinity())
        value = x;
    else
    {
        /// When the column belongs to the thread-local buffer of getFieldValueRangesBuffer, which
        /// outlives the query, its reallocations must not be charged to the current query.
        std::optional<ServerOwnedMemoryScope> blocker;
        if (block_memory_tracker)
            blocker.emplace();
        /// Keep at most one element in column.
        if (!column->empty())
            column->popBack(1);
        column->insert(x);
        value = Field(); // Set back to normal value.
    }
}

}
