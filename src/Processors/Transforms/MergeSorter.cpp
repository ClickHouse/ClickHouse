#include <Processors/Transforms/MergeSorter.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <array>
#include <iterator>
#include <limits>
#include <optional>
#include <type_traits>

#include <Columns/ColumnFixedSizeHelper.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnString.h>
#include <Columns/copyPaddedRange.h>
#include <Core/SortDescription.h>
#include <Core/SortCursor.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <base/arithmeticOverflow.h>


namespace DB
{

namespace FailPoints
{
    extern const char merge_sorter_cancel_pause[];
}

/// Copy runs selected by the merge. The cursors always see logical columns. Here
/// we can copy indexes instead of values, or gather selected values directly.
/// The source columns belong to `MergeSorter::chunks` until the last block is finished.
class MergeSorter::ColumnWriter
{
public:
    ColumnWriter(const Chunks & inputs_, size_t total_rows, size_t max_block_rows);
    [[nodiscard]] size_t estimateOutputBytes(const Block & header, const SortDescription & description) const;
    void beginBlock(size_t max_rows);
    void appendRange(size_t source, size_t start, size_t length);
    Chunk finishBlock();

private:
    using Sources = VectorWithMemoryTracking<const IColumn *>;

    struct FixedSizeColumn
    {
        size_t position;
        size_t value_size;
        VectorWithMemoryTracking<const char *> data;
        char * output = nullptr;
    };

    struct DeferredColumn
    {
        size_t position;
        Sources sources;

        /// Empty for direct copies. When gathering into a plain column, each replicated
        /// source needs its own mapping from logical rows to stored values.
        VectorWithMemoryTracking<std::optional<ColumnIndexView>> indexes;
    };

    struct SharedIndexes
    {
        size_t position;
        VectorWithMemoryTracking<std::pair<size_t, ColumnPtr>> values;
    };

    struct Run
    {
        size_t source;
        size_t start;
        size_t length;
    };

    const Chunks & inputs;
    Sources prototypes;
    VectorWithMemoryTracking<FixedSizeColumn> fixed_columns;
    VectorWithMemoryTracking<DeferredColumn> deferred_columns;
    VectorWithMemoryTracking<SharedIndexes> shared_indexes;

    MutableColumns columns;
    size_t rows = 0;

    /// Amortize virtual calls to `insertRangesFrom` across runs from different sources.
    static constexpr size_t max_runs = 256;
    std::array<Run, max_runs> runs{};
    size_t num_runs = 0;

    static bool canCopyIndexes(const ColumnReplicated & first, const Sources & sources);
    static const IColumn * directCopyPrototype(const Sources & sources, double block_fraction);
    void addFixedColumn(size_t position, const Sources & sources);
    void addDeferredColumn(size_t position, Sources sources, double block_fraction);
    void flushRuns();
};

MergeSorter::ColumnWriter::ColumnWriter(const Chunks & inputs_, size_t total_rows, size_t max_block_rows)
    : inputs(inputs_), prototypes(inputs.front().getNumColumns())
{
    const double block_fraction = static_cast<double>(max_block_rows) / static_cast<double>(total_rows);
    MapWithMemoryTracking<Sources, size_t> shared_mappings;
    for (size_t position = 0; position < prototypes.size(); ++position)
    {
        Sources sources;
        sources.reserve(inputs.size());
        for (const auto & input : inputs)
            sources.push_back(input.getColumns()[position].get());

        /// The indexes into `[Rome, Paris]` are ordered differently from the strings.
        /// Only the writer can copy the integers alone. Avoid retaining a dictionary
        /// with more entries than the entire input has rows.
        const auto * first = typeid_cast<const ColumnReplicated *>(sources.front());
        if (first && first->getNestedColumn()->size() <= total_rows && canCopyIndexes(*first, sources))
        {
            for (auto & source : sources)
                source = assert_cast<const ColumnReplicated &>(*source).getIndexesColumn().get();

            /// A `JOIN` can give several output columns the same indexes in every input.
            /// Copy each such mapping only once, even when the stored values differ.
            auto [it, inserted] = shared_mappings.try_emplace(std::move(sources), shared_indexes.size());
            if (inserted)
            {
                shared_indexes.push_back({position, {}});
                addFixedColumn(position, it->first);
            }
            shared_indexes[it->second].values.emplace_back(position, first->getNestedColumn());
        }
        else if (dynamic_cast<const ColumnFixedSizeHelper *>(sources.front())
            && std::ranges::all_of(sources, [&](const IColumn * source) { return sources.front()->structureEquals(*source); }))
            addFixedColumn(position, sources);
        else
            addDeferredColumn(position, std::move(sources), block_fraction);
    }
}

bool MergeSorter::ColumnWriter::canCopyIndexes(const ColumnReplicated & first, const Sources & sources)
{
    /// The fixed-size copy loop requires a common index width.
    return std::ranges::all_of(sources, [&](const IColumn * source)
    {
        const auto * column = typeid_cast<const ColumnReplicated *>(source);
        return column && column->sharesValuesWith(first)
            && column->getIndexesColumn()->structureEquals(*first.getIndexesColumn());
    });
}

void MergeSorter::ColumnWriter::addFixedColumn(size_t position, const Sources & sources)
{
    prototypes[position] = sources.front();
    FixedSizeColumn fixed{position, sources.front()->sizeOfValueIfFixed(), {}};
    fixed.data.reserve(sources.size());
    for (const auto * column : sources)
        fixed.data.push_back(column->getRawData().data());
    fixed_columns.push_back(std::move(fixed));
}

const IColumn * MergeSorter::ColumnWriter::directCopyPrototype(const Sources & sources, double block_fraction)
{
    const ColumnReplicated * large_values = nullptr;
    bool has_short_values = false;
    for (const auto * source : sources)
    {
        const auto * replicated = typeid_cast<const ColumnReplicated *>(source);
        if (!replicated)
            continue;

        if (replicated->insertsKeepOneCopyOfNestedRows())
            large_values = replicated;
        else
            has_short_values = true;
    }

    if (!has_short_values)
        return large_values ? large_values : sources.front();
    if (!large_values)
        return nullptr;

    /// A replicated destination accepts both plain and indexed sources. For example,
    /// a block of short strings should not force the merge to copy a 4 KiB value
    /// hundreds of times. Keep indexes when the bytes saved by the insertion cache
    /// outweigh the payload that could otherwise use the faster bulk copy.
    double saved = 0;
    double copied = 0;
    for (const auto * source : sources)
    {
        const auto * replicated = typeid_cast<const ColumnReplicated *>(source);
        const double expanded = static_cast<double>(source->estimateByteSizeOfFull());

        /// The cache starts empty for each output block. If a merge scatters eight
        /// copies over sixteen blocks, most blocks will see at most one of them.
        const double rows_per_block = block_fraction * static_cast<double>(source->size());
        if (replicated && replicated->insertsKeepOneCopyOfNestedRows()
            && rows_per_block >= static_cast<double>(replicated->getNestedColumn()->size()))
            saved += expanded - static_cast<double>(replicated->getNestedColumn()->byteSize());
        else
            copied += expanded;
    }
    return saved > copied ? large_values : nullptr;
}

void MergeSorter::ColumnWriter::addDeferredColumn(size_t position, Sources sources, double block_fraction)
{
    auto & column = deferred_columns.emplace_back(DeferredColumn{position, std::move(sources), {}});
    if (const auto * prototype = directCopyPrototype(column.sources, block_fraction))
    {
        prototypes[position] = prototype;
        return;
    }

    /// Gather values into a plain output column. Only the selected rows
    /// are expanded, even when the merge stops early because of a `LIMIT`.
    column.indexes.resize(column.sources.size());
    for (size_t i = 0; i < column.sources.size(); ++i)
    {
        if (const auto * indexed = typeid_cast<const ColumnReplicated *>(column.sources[i]))
        {
            column.sources[i] = indexed->getNestedColumn().get();
            column.indexes[i].emplace(indexed->getIndexes());
        }
    }
    prototypes[position] = column.sources.front();
}

size_t MergeSorter::ColumnWriter::estimateOutputBytes(const Block & header, const SortDescription & description) const
{
    /// The writer can copy indexes, expand only short values in a replicated output, or gather all
    /// values into a plain column. For example, expanding eight copies of a 512-byte string takes
    /// 4096 bytes of string data.
    enum class Expansion : UInt8
    {
        None,
        ShortValues,
        Full,
    };

    VectorWithMemoryTracking<Expansion> expansion(prototypes.size(), Expansion::None);
    for (const auto & column : deferred_columns)
    {
        if (!column.indexes.empty())
            expansion[column.position] = Expansion::Full;
        else if (prototypes[column.position]->isReplicated())
            expansion[column.position] = Expansion::ShortValues;
    }

    /// The external merge materializes sort keys even when the spill writer can copy
    /// their indexes. Count each key once, including keys that also expand on write.
    for (const auto & key : description)
        expansion[header.getPositionByName(key.column_name)] = Expansion::Full;

    size_t bytes = 0;
    for (const auto & input : inputs)
    {
        const auto & input_columns = input.getColumns();
        for (size_t position = 0; position < input_columns.size(); ++position)
        {
            const auto & column = input_columns[position];
            const auto policy = expansion[position];
            const auto * replicated = policy == Expansion::None ? nullptr : typeid_cast<const ColumnReplicated *>(column.get());
            const bool expand = replicated && (policy == Expansion::Full || !replicated->insertsKeepOneCopyOfNestedRows());
            const size_t column_bytes = expand ? replicated->estimateByteSizeOfFull() : column->allocatedBytes();
            if (common::addOverflow(bytes, column_bytes, bytes))
                return std::numeric_limits<size_t>::max();

            /// A replicated output keeps its indexes even when it copies a short value for each row.
            if (expand && policy == Expansion::ShortValues
                && common::addOverflow(bytes, replicated->getIndexesColumn()->allocatedBytes(), bytes))
                return std::numeric_limits<size_t>::max();
        }
    }
    return bytes;
}

void MergeSorter::ColumnWriter::beginBlock(size_t max_rows)
{
    chassert(!num_runs);
    rows = 0;
    columns.resize(prototypes.size());
    for (size_t i = 0; i < prototypes.size(); ++i)
    {
        if (!prototypes[i])
            continue;
        columns[i] = prototypes[i]->cloneEmpty();
        columns[i]->reserve(max_rows);
    }

    /// The merge consumes at most `max_rows` rows and emits each at most once.
    /// Allocate that many slots up front and trim the unwritten tail in `finishBlock`.
    for (auto & column : fixed_columns)
        column.output = columns[column.position]->insertRawUninitialized(max_rows).data();
}

ALWAYS_INLINE inline void MergeSorter::ColumnWriter::appendRange(size_t source, size_t start, size_t length)
{
    const bool has_next = start + length < inputs[source].getNumRows();
    for (const auto & column : fixed_columns)
    {
        chassert(rows + length <= columns[column.position]->size());
        const char * from = column.data[source] + start * column.value_size;
        const size_t bytes = length * column.value_size;
        copyPaddedRange(column.output + rows * column.value_size, from, bytes);

        /// The merge alternates between more streams than the hardware prefetcher follows.
        if (has_next)
            __builtin_prefetch(from + bytes + 64);
    }

    if (!deferred_columns.empty())
    {
        runs[num_runs] = {source, start, length};
        ++num_runs;
        if (num_runs == max_runs)
            flushRuns();
    }
    rows += length;
}

void MergeSorter::ColumnWriter::flushRuns()
{
    if (!num_runs)
        return;

    std::array<IColumn::SourceRange, max_runs> ranges;
    for (const auto & column : deferred_columns)
    {
        auto & output = *columns[column.position];
        if (column.indexes.empty())
        {
            for (size_t i = 0; i < num_runs; ++i)
                ranges[i] = {column.sources[runs[i].source], runs[i].start, runs[i].length};
            output.insertRangesFrom({ranges.data(), num_runs});
            continue;
        }

        size_t count = 0;
        auto append = [&](const IColumn * source, size_t start, size_t length)
        {
            ranges[count] = {source, start, length};
            ++count;
            if (count == max_runs)
            {
                output.insertRangesFrom({ranges.data(), count});
                count = 0;
            }
        };
        for (size_t i = 0; i < num_runs; ++i)
        {
            const auto & run = runs[i];
            const auto * source = column.sources[run.source];
            if (const auto & indexes = column.indexes[run.source])
            {
                /// Sorting an `ARRAY JOIN` can bring consecutive source rows back together.
                indexes->forEachRange(run.start, run.length, [&](size_t start, size_t length)
                {
                    append(source, start, length);
                });
            }
            else
                append(source, run.start, run.length);
        }
        if (count)
            output.insertRangesFrom({ranges.data(), count});
    }
    num_runs = 0;
}

Chunk MergeSorter::ColumnWriter::finishBlock()
{
    flushRuns();
    for (const auto & column : fixed_columns)
    {
        auto & output = *columns[column.position];
        if (output.size() > rows)
            output.popBack(output.size() - rows);
    }
    for (const auto & column : deferred_columns)
        ColumnReplicated::finishMerge(columns[column.position]);

    Columns result(std::make_move_iterator(columns.begin()), std::make_move_iterator(columns.end()));
    for (const auto & group : shared_indexes)
    {
        ColumnPtr indexes = std::move(result[group.position]);
        for (const auto & [position, values] : group.values)
            result[position] = ColumnReplicated::create(values, indexes);
    }
    return Chunk(std::move(result), rows);
}


MergeSorter::MergeSorter(
    SharedHeader header, Chunks chunks_, const SortDescription & description,
    size_t max_merged_block_size_, UInt64 limit_, Mode mode_, size_t preferred_block_bytes, size_t group_limit_)
    : chunks(std::move(chunks_))
    , max_merged_block_size(max_merged_block_size_)
    , limit(limit_)
    , mode(mode_)
    , group_limit(group_limit_)
{
    chassert(group_limit > 0);

    std::erase_if(chunks, [](const Chunk & chunk) { return !chunk.hasRows(); });
    if (chunks.empty())
        return;

    for (auto & chunk : chunks)
    {
        CurrentThread::checkIfNotCancelled();

        /// Merge cursors expect non-constant columns. Remove sparse wrappers before comparing the nested columns.
        convertToFullIfConst(chunk);
        convertToFullIfSparse(chunk);
        total_input_rows += chunk.getNumRows();
    }

    const bool has_replicated_keys = prepareSortKeys(*header, description);
    queue_variants = SortQueueVariants(*header, description, has_replicated_keys);

    writer = std::make_unique<ColumnWriter>(chunks, total_input_rows, nextBlockCapacity());
    if (preferred_block_bytes)
    {
        estimated_output_bytes = writer->estimateOutputBytes(*header, description);
        max_merged_block_size = calculateMaxMergedBlockSize(max_merged_block_size, preferred_block_bytes);
    }

    cursors.reserve(chunks.size());
    for (size_t i = 0; i < chunks.size(); ++i)
        cursors.emplace_back(*header, chunks[i].getColumns(), chunks[i].getNumRows(), description, i);

    queue_variants.callOnBatchVariant([&](auto & queue)
    {
        using QueueType = std::decay_t<decltype(queue)>;
        queue = QueueType(cursors);
    });
}

MergeSorter::~MergeSorter() = default;

namespace
{

/// A partial sort permutes only the indexes. Reorder the strings once so the merge cursor and
/// the writer can both read them sequentially.
ColumnPtr tryOrderReplicatedStrings(const ColumnReplicated & key)
{
    const auto & values = key.getNestedColumn();

    /// Preserve shared dictionaries. Only gather short strings when each stored value supplies
    /// at least two logical rows on average, so the copy covers at most half as many strings.
    if (key.use_count() != 1 || values->use_count() != 1 || !typeid_cast<const ColumnString *>(values.get())
        || values->size() > key.size() / 2 || key.insertsKeepOneCopyOfNestedRows())
        return {};

    return key.tryOrderValuesByRuns();
}

}

bool MergeSorter::prepareSortKeys(const Block & header, const SortDescription & description)
{
    /// Compiled comparisons require full keys. Virtual comparisons can follow indexes
    /// when every source has a replicated key, even if their values differ. A plain
    /// column's `compareAt` cannot take a replicated column as its right argument.
    bool has_replicated_keys = false;
    for (const auto & key : description)
    {
        const size_t position = header.getPositionByName(key.column_name);
        const auto replicated = std::ranges::count_if(chunks, [&](const Chunk & chunk)
        {
            return chunk.getColumns()[position]->isReplicated();
        });
        if (!replicated)
            continue;

        const bool keep_replicated = !description.compiled_sort_description && static_cast<size_t>(replicated) == chunks.size();
        if (keep_replicated)
        {
            has_replicated_keys = true;
            if (limit || mode != Mode::PreserveRows || description.size() != 1 || chunks.size() == 1)
                continue;
        }

        for (auto & chunk : chunks)
        {
            CurrentThread::checkIfNotCancelled();
            const auto & source = chunk.getColumns()[position];
            auto prepared = keep_replicated
                ? tryOrderReplicatedStrings(assert_cast<const ColumnReplicated &>(*source))
                : source->convertToFullColumnIfReplicated();
            if (!prepared || prepared == source)
                continue;

            const size_t rows = chunk.getNumRows();
            auto columns = chunk.detachColumns();
            columns[position] = std::move(prepared);
            chunk.setColumns(std::move(columns), rows);
        }
    }
    return has_replicated_keys;
}


size_t MergeSorter::calculateMaxMergedBlockSize(size_t max_block_rows, size_t preferred_block_bytes) const
{
    if (!estimated_output_bytes)
        return max_block_rows;
    return calculateMaxMergedBlockSize(max_block_rows, preferred_block_bytes, total_input_rows, *estimated_output_bytes);
}

size_t MergeSorter::calculateMaxMergedBlockSize(
    size_t max_block_rows, size_t preferred_block_bytes, size_t input_rows, size_t input_bytes)
{
    chassert(input_rows);
    if (!preferred_block_bytes)
        return max_block_rows;

    /// Smaller spill blocks reduce the decoded memory held by each merge input. Average row size
    /// gives a byte target rather than a strict bound for uneven rows. The minimum of
    /// `MIN_BYTE_SIZED_BLOCK_ROWS` avoids excessive per-block overhead, while the explicit row limit
    /// still takes precedence. Compact column representations can use less than one allocated byte per row.
    const size_t average_row_bytes = std::max<size_t>(1, input_bytes / input_rows);
    return std::min(max_block_rows, std::max(MIN_BYTE_SIZED_BLOCK_ROWS, preferred_block_bytes / average_row_bytes));
}

size_t MergeSorter::nextBlockCapacity() const
{
    /// With 8192 rows per block and `LIMIT 8193`, the second block needs just one
    /// slot per column. `WITH TIES` can still return all remaining input rows.
    chassert(total_merged_rows <= total_input_rows);
    size_t capacity = std::min(max_merged_block_size, total_input_rows - total_merged_rows);
    if (limit && mode != Mode::WithTies)
    {
        chassert(total_merged_rows <= limit);
        capacity = std::min<size_t>(capacity, limit - total_merged_rows);
    }
    return capacity;
}

Chunk MergeSorter::read()
{
    /// Poll before merging another block. The processor can also be cancelled for a partial result
    /// or a timeout with `timeout_overflow_mode = 'break'`, when it must still return rows.
    FailPointInjection::pauseFailPoint(FailPoints::merge_sorter_cancel_pause);
    CurrentThread::checkIfNotCancelled();

    if (chunks.empty())
        return Chunk();

    if (chunks.size() == 1 && chunks.front().getNumRows() <= max_merged_block_size
        && (!limit || chunks.front().getNumRows() <= limit))
    {
        writer.reset();
        auto res = std::move(chunks[0]);
        chunks.clear();
        return res;
    }

    writer->beginBlock(nextBlockCapacity());

    return queue_variants.callOnBatchVariant([&](auto & queue)
    {
        /// No group can hold more rows than the whole input.
        if (mode == Mode::LimitGroupRows && group_limit < total_input_rows)
            return mergeBatchImpl<Mode::LimitGroupRows>(queue);
        if (mode == Mode::WithTies && limit)
            return mergeBatchImpl<Mode::WithTies>(queue);
        return mergeBatchImpl<Mode::PreserveRows>(queue);
    });
}


template <typename Cursor>
MergeSorter::GroupLimitedRows MergeSorter::insertRowsWithinGroupLimit(
    Cursor & current, size_t first_row, size_t batch_size, size_t max_rows)
{
    size_t inserted_rows = 0;
    size_t range_start = first_row;
    size_t range_length = 0;
    auto flush_range = [&]
    {
        if (range_length == 0)
            return;
        writer->appendRange(current->order, range_start, range_length);
        inserted_rows += range_length;
        range_length = 0;
    };

    size_t row = first_row;
    for (; row < first_row + batch_size && inserted_rows + range_length < max_rows; ++row)
    {
        /// Keys are nondecreasing, so a key that is not greater than the last consumed key is equal to it.
        /// Chunk order chooses which rows come first but does not participate in key equality.
        bool same_key = false;
        if (last_key_cursor == current.impl)
            same_key = !current.template greaterAt<false>(current, row, last_key_row);
        else if (last_key_cursor)
            same_key = !current.template greaterAt<false>(Cursor(last_key_cursor), row, last_key_row);

        last_key_rows = same_key ? last_key_rows + 1 : 1;
        last_key_cursor = current.impl;
        last_key_row = row;

        if (last_key_rows > group_limit)
            flush_range();
        else if (range_length == 0)
        {
            range_start = row;
            range_length = 1;
        }
        else
            ++range_length;
    }
    flush_range();

    return {.consumed_rows = row - first_row, .inserted_rows = inserted_rows};
}


template <MergeSorter::Mode merge_mode, typename TSortingQueue>
Chunk MergeSorter::mergeBatchImpl(TSortingQueue & queue)
{
    size_t consumed_rows = 0;
    bool limit_reached = false;
    while (queue.isValid())
    {
        auto [current_ptr, batch_size] = queue.current();
        auto & current = *current_ptr;
        const size_t first_row = current->getRow();
        batch_size = std::min(batch_size, max_merged_block_size - consumed_rows);

        size_t rows_to_insert = 0;
        if (merge_mode == Mode::LimitGroupRows && group_limit > 1)
        {
            /// Several rows of a key can follow each other within a batch, so each row is compared with the
            /// last consumed one.
            const size_t max_rows = limit ? limit - total_merged_rows : std::numeric_limits<size_t>::max();
            const auto rows = insertRowsWithinGroupLimit(current, first_row, batch_size, max_rows);
            batch_size = rows.consumed_rows;
            rows_to_insert = rows.inserted_rows;
            limit_reached = limit && rows_to_insert == max_rows;
        }
        else
        {
            size_t skipped_rows = 0;
            if constexpr (merge_mode == Mode::LimitGroupRows)
            {
                /// Only a different input chunk can repeat the last emitted key.
                if (last_key_cursor && last_key_cursor != current.impl)
                {
                    using Cursor = std::decay_t<decltype(current)>;
                    const Cursor previous(last_key_cursor);
                    /// Keys are nondecreasing, so a key that is not greater is equal. Source order chooses
                    /// the first payload but does not participate in key equality.
                    skipped_rows = !current.template greaterAt<false>(previous, first_row, last_key_row);
                }
            }

            rows_to_insert = batch_size - skipped_rows;
            if constexpr (merge_mode == Mode::WithTies)
            {
                size_t rows = 0;
                if (!last_key_cursor && rows_to_insert >= limit - total_merged_rows)
                {
                    rows = limit - total_merged_rows;
                    last_key_cursor = current.impl;
                    last_key_row = first_row + rows - 1;
                }

                /// past the limit, only the rows with the key of the last row within it are taken
                if (last_key_cursor)
                {
                    using Cursor = std::decay_t<decltype(current)>;
                    const Cursor last_key(last_key_cursor);
                    while (rows < batch_size && !current.template greaterAt<false>(last_key, first_row + rows, last_key_row))
                        ++rows;
                    limit_reached = rows < batch_size;
                    rows_to_insert = batch_size = rows;
                }
            }
            else
            {
                if (limit && rows_to_insert >= limit - total_merged_rows)
                {
                    rows_to_insert = limit - total_merged_rows;
                    batch_size = rows_to_insert + skipped_rows;
                    limit_reached = true;
                }
            }

            if (rows_to_insert)
            {
                /// With a group limit of one, each input batch is internally unique. Only its first row can repeat
                /// the last emitted key, so the remaining rows form one contiguous range.
                writer->appendRange(current->order, first_row + skipped_rows, rows_to_insert);

                if constexpr (merge_mode == Mode::LimitGroupRows)
                {
                    last_key_cursor = current.impl;
                    last_key_row = first_row + batch_size - 1;
                }
            }
        }

        total_merged_rows += rows_to_insert;
        consumed_rows += batch_size;

        if (limit_reached)
            break;

        queue.next(batch_size);

        /// Bound work by consumed rows so duplicate-only batches return control to the caller.
        if (consumed_rows == max_merged_block_size)
            break;
    }

    auto result = writer->finishBlock();
    if (limit_reached || !queue.isValid())
    {
        last_key_cursor = nullptr;
        writer.reset();
        chunks.clear();
        if (!result.hasRows())
            return {};
    }
    return result;
}


void MergeSorterSource::cancel(CancelReason reason) noexcept
{
    /// A partial result must finish processing data already read into the in-memory tail.
    if (reason == CancelReason::PartialResult)
        return;

    ISource::cancel(reason);
}

}
