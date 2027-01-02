#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/FilterDescription.h>
#include <DataTypes/DataTypeNothing.h>
#include <IO/Operators.h>
#include <IO/VarInt.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/castColumn.h>
#include <Storages/MergeTree/IMergeTreeReader.h>
#include <Storages/MergeTree/MergeTreeRangeReader.h>
#include <Storages/MergeTree/MergeTreeReaderIndex.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <base/range.h>
#include <base/scope_guard.h>
#include <base/simd.h>
#include <base/simd_intrinsics.h>
#include <boost/algorithm/string/replace.hpp>
#include <boost/qvm/vec_traits.hpp>
#include <fmt/ranges.h>
#include <Common/TargetSpecific.h>
#include <Common/logger_useful.h>

#include <algorithm>

#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>

#if defined(__SSSE3__)
#include <immintrin.h>
#endif

#if CH_SIMD_ARM
#    include <arm_neon.h>
#      pragma clang diagnostic ignored "-Wreserved-identifier"
#endif

namespace ProfileEvents
{
    extern const Event RowsReadByMainReader;
    extern const Event RowsReadByPrewhereReaders;
    extern const Event RowsSkippedByPrewhereReaders;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
}

LoggerPtr getMergeTreeRangeReaderLogger()
{
    static LoggerPtr log = getLogger("MergeTreeRangeReader");
    return log;
}

FilterWithCachedCount::FilterWithCachedCount(const ColumnPtr & column_)
    : const_description(*column_)
    , num_rows(column_->size())
{
    if (const auto * sparse = typeid_cast<const ColumnSparse *>(column_.get()))
    {
        const auto & values = sparse->getValuesColumn();
        const bool sparse_uint8 = typeid_cast<const ColumnUInt8 *>(&values) != nullptr;
        const auto * nullable = typeid_cast<const ColumnNullable *>(&values);
        const bool sparse_nullable_uint8 = nullable != nullptr
            && typeid_cast<const ColumnUInt8 *>(&nullable->getNestedColumn()) != nullptr;
        if (sparse_uint8 || sparse_nullable_uint8)
        {
            SparseFilterDescription sparse_desc(*column_);
            sparse_indices = sparse_desc.filter_indices;
            /// `filter_indices` aliases either the sparse column's offsets (non-nullable path)
            /// or the freshly-allocated `valid_offsets` column (nullable path). Keep whichever
            /// owns the storage alive.
            if (sparse_desc.valid_offsets)
                sparse_indices_holder = std::move(sparse_desc.valid_offsets);
            else
                sparse_indices_holder = column_;
            sparse_column = column_;
            return;
        }
    }

    materialize(column_);
}

void FilterWithCachedCount::materialize(const ColumnPtr & filter_column) const
{
    ColumnPtr col = filter_column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
    FilterDescription desc(*col);
    column = desc.data_holder ? desc.data_holder : col;
    data = desc.data;
}

static void filterColumns(Columns & columns, const FilterWithCachedCount & filter)
{
    const ColumnUInt64 * sparse_indices = filter.getSparseIndices();
    /// `index` writes the kept rows to new columns: it is faster than the mask filter only when few rows are kept.
    const bool few_rows_kept = sparse_indices && sparse_indices->size() * 8 <= filter.size();

    for (auto & column : columns)
    {
        if (column)
        {
            if (column->size() != filter.size())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Size of column {} doesn't match size of filter {}",
                    column->size(), filter.size());

            if (const auto * column_sparse = sparse_indices ? typeid_cast<const ColumnSparse *>(column.get()) : nullptr;
                few_rows_kept || (column_sparse && column_sparse->getOffsetsData() == sparse_indices->getData()))
            {
                /// `index` shares the values of a sparse column whose non-default rows are exactly the kept ones.
                column = column->index(*sparse_indices, 0);
            }
            else if (canInplaceFilter(column))
            {
                auto mutable_column = IColumn::mutate(std::move(column));
                mutable_column->filter(filter.getData());
                column = std::move(mutable_column);
            }
            else
            {
                column = column->filter(filter.getData(), filter.countBytesInFilter());
            }

            if (column->empty())
            {
                columns.clear();
                return;
            }
        }
    }
}

void MergeTreeRangeReader::filterColumns(Columns & columns, const FilterWithCachedCount & filter)
{
    if (filter.alwaysTrue())
        return;

    if (filter.alwaysFalse())
    {
        for (auto & col : columns)
            if (col)
                col = col->cloneEmpty();

        return;
    }

    DB::filterColumns(columns, filter);
}

void MergeTreeRangeReader::filterBlock(Block & block, const FilterWithCachedCount & filter)
{
    auto columns = block.getColumns();
    filterColumns(columns, filter);

    if (!columns.empty())
        block.setColumns(columns);
    else
        block.clear();
}

MergeTreeRangeReader::DelayedStream::DelayedStream(
    size_t from_mark,
    size_t current_range_last_mark_,
    IMergeTreeReader * merge_tree_reader_)
        : current_mark(from_mark), current_offset(0), num_delayed_rows(0)
        , current_range_last_mark(current_range_last_mark_)
        , merge_tree_reader(merge_tree_reader_)
        , index_granularity(&(merge_tree_reader->data_part_info_for_read->getIndexGranularity()))
        , continue_reading(false), is_finished(false)
{
}

size_t MergeTreeRangeReader::DelayedStream::position() const
{
    size_t num_rows_before_current_mark = index_granularity->getMarkStartingRow(current_mark);
    return num_rows_before_current_mark + current_offset + num_delayed_rows;
}

size_t MergeTreeRangeReader::DelayedStream::readRows(MutableColumns & columns, Columns & shared_columns, size_t num_rows)
{
    if (num_rows)
    {
        size_t rows_read = merge_tree_reader->readRows(
            current_mark, current_range_last_mark, continue_reading, num_rows, columns, shared_columns);
        continue_reading = true;

        /// Zero rows_read maybe either because reading has finished
        ///  or because there is no columns we can read in current part (for example, all columns are default).
        /// In the last case we can't finish reading, but it's also ok for the first case
        ///  because we can finish reading by calculation the number of pending rows.
        if (0 < rows_read && rows_read < num_rows)
            is_finished = true;

        return rows_read;
    }

    return 0;
}

size_t MergeTreeRangeReader::DelayedStream::read(MutableColumns & columns, Columns & shared_columns, size_t from_mark, size_t offset, size_t num_rows)
{
    size_t num_rows_before_from_mark = index_granularity->getMarkStartingRow(from_mark);
    /// We already stand accurately in required position,
    /// so because stream is lazy, we don't read anything
    /// and only increment amount delayed_rows
    if (position() == num_rows_before_from_mark + offset)
    {
        num_delayed_rows += num_rows;
        return 0;
    }

    size_t read_rows = finalize(columns, shared_columns);

    continue_reading = false;
    current_mark = from_mark;
    current_offset = offset;
    num_delayed_rows = num_rows;

    return read_rows;
}

size_t MergeTreeRangeReader::DelayedStream::finalize(MutableColumns & columns, Columns & shared_columns)
{
    /// We need to skip some rows before reading
    if (current_offset && !continue_reading)
    {
        for (size_t mark_num : collections::range(current_mark, index_granularity->getMarksCount()))
        {
            size_t mark_index_granularity = index_granularity->getMarkRows(mark_num);
            if (current_offset >= mark_index_granularity)
            {
                current_offset -= mark_index_granularity;
                current_mark++;
            }
            else
                break;

        }

        /// Skip some rows from begin of granule.
        /// We don't know size of rows in compressed granule,
        /// so have to read them and throw out.
        if (current_offset)
        {
            MutableColumns tmp_columns(columns.size());
            Columns tmp_shared_columns(columns.size());

            /// The values of these rows are not needed, and the filter of the rows of the block is not about them.
            const auto rows_filter = merge_tree_reader->getRowsFilter();
            merge_tree_reader->setRowsFilter({.skip_all = true});
            SCOPE_EXIT({ merge_tree_reader->setRowsFilter(rows_filter); });

            readRows(tmp_columns, tmp_shared_columns, current_offset);
        }
    }

    size_t rows_to_read = num_delayed_rows;
    current_offset += num_delayed_rows;
    num_delayed_rows = 0;

    return readRows(columns, shared_columns, rows_to_read);
}


MergeTreeRangeReader::Stream::Stream(size_t from_mark, size_t to_mark, IMergeTreeReader * merge_tree_reader_)
    : merge_tree_reader(merge_tree_reader_)
    , index_granularity(&(merge_tree_reader->data_part_info_for_read->getIndexGranularity()))
    , stream(from_mark, to_mark, merge_tree_reader)
    , current_mark(from_mark)
    , current_mark_index_granularity(index_granularity->getMarkRows(from_mark))
    , offset_after_current_mark(0)
    , last_mark(to_mark)
{
    size_t marks_count = index_granularity->getMarksCount();
    if (from_mark >= marks_count)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying create stream to read from mark №{} but total marks count is {}",
            toString(from_mark), toString(marks_count));

    if (last_mark > marks_count)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying create stream to read to mark №{} but total marks count is {}",
            toString(last_mark), toString(marks_count));
}

void MergeTreeRangeReader::Stream::checkNotFinished() const
{
    if (isFinished())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot read out of marks range.");
}

void MergeTreeRangeReader::Stream::checkEnoughSpaceInCurrentGranule(size_t num_rows) const
{
    if (num_rows + offset_after_current_mark > current_mark_index_granularity)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot read from granule more than index_granularity.");
}

void MergeTreeRangeReader::Stream::checkNoDelayedRows() const
{
    if (stream.numDelayedRows() != 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected no delayed rows (got {}).", stream.numDelayedRows());
}

size_t MergeTreeRangeReader::Stream::readRows(MutableColumns & columns, Columns & shared_columns, size_t num_rows)
{
    size_t rows_read = stream.read(columns, shared_columns, current_mark, offset_after_current_mark, num_rows);

    if (stream.isFinished())
        finish();

    return rows_read;
}

void MergeTreeRangeReader::Stream::toNextMark()
{
    ++current_mark;

    size_t total_marks_count = index_granularity->getMarksCount();
    if (current_mark < total_marks_count)
        current_mark_index_granularity = index_granularity->getMarkRows(current_mark);
    else if (current_mark == total_marks_count)
        current_mark_index_granularity = 0; /// HACK?
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to read from mark {}, but total marks count {}",
                        toString(current_mark), toString(total_marks_count));

    offset_after_current_mark = 0;
}

size_t MergeTreeRangeReader::Stream::read(MutableColumns & columns, Columns & shared_columns, size_t num_rows, bool skip_remaining_rows_in_current_granule)
{
    checkEnoughSpaceInCurrentGranule(num_rows);

    if (num_rows)
    {
        checkNotFinished();

        size_t read_rows = readRows(columns, shared_columns, num_rows);

        offset_after_current_mark += num_rows;

        /// Start new granule.
        if (offset_after_current_mark == current_mark_index_granularity || skip_remaining_rows_in_current_granule)
            toNextMark();

        return read_rows;
    }

    /// Nothing to read.
    if (skip_remaining_rows_in_current_granule)
    {
        /// Skip the rest of the rows in granule and start new one.
        checkNotFinished();
        toNextMark();
    }

    return 0;
}

void MergeTreeRangeReader::Stream::skip(size_t num_rows)
{
    if (num_rows)
    {
        checkNotFinished();
        checkEnoughSpaceInCurrentGranule(num_rows);

        offset_after_current_mark += num_rows;

        if (offset_after_current_mark == current_mark_index_granularity)
        {
            /// Start new granule.
            toNextMark();
        }
    }
}

size_t MergeTreeRangeReader::Stream::finalize(MutableColumns & columns, Columns & shared_columns)
{
    size_t read_rows = stream.finalize(columns, shared_columns);

    if (stream.isFinished())
        finish();

    return read_rows;
}


void MergeTreeRangeReader::ReadResult::addGranule(size_t num_rows_, GranuleOffset granule_offset)
{
    rows_per_granule.push_back(num_rows_);
    raw_rows_per_granule.push_back(num_rows_);
    granule_offsets.push_back(std::move(granule_offset));
    total_rows_per_granule += num_rows_;
}

void MergeTreeRangeReader::ReadResult::adjustLastGranule()
{
    if (rows_per_granule.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't adjust last granule because no granules were added");

    /// When no rows were physically read (e.g., all columns are defaults/missing,
    /// or a constant PREWHERE expression), the granule sizes were determined from
    /// the index granularity and are already accurate. No adjustment is needed.
    if (num_read_rows == 0)
        return;

    size_t num_rows_to_subtract = total_rows_per_granule - num_read_rows;

    if (num_rows_to_subtract > rows_per_granule.back())
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Can't adjust last granule because it has {} rows, but try to subtract {} rows "
                        "(num_read_rows = {}, total_rows_per_granule = {}, rows_per_granule = [{}], "
                        "debug: max_rows={}, rows_from_read={}, rows_from_finalize_loop={}, rows_from_finalize_post={}, "
                        "ranges_processed={}, skipped_marks={}, use_query_condition_cache={}, can_read_incomplete_granules={})",
                        rows_per_granule.back(), num_rows_to_subtract, num_read_rows, total_rows_per_granule,
                        fmt::join(rows_per_granule, ", "),
                        debug_max_rows, debug_rows_from_read_in_loop, debug_rows_from_finalize_in_loop,
                        debug_rows_from_finalize_post_loop, debug_num_ranges_processed, debug_skipped_marks,
                        debug_use_query_condition_cache, debug_can_read_incomplete_granules);
    }

    rows_per_granule.back() -= num_rows_to_subtract;
    total_rows_per_granule -= num_rows_to_subtract;
}

void MergeTreeRangeReader::ReadResult::clear()
{
    /// Need to save information about the number of granules.
    num_rows_to_skip_in_last_granule += rows_per_granule.back();
    rows_per_granule.assign(rows_per_granule.size(), 0);
    total_rows_per_granule = 0;
    final_filter = FilterWithCachedCount();
    num_rows = 0;
    columns.clear();
    additional_columns.clear();
    columns_for_patches.clear();
    part_offsets_for_patches = nullptr;
}

void MergeTreeRangeReader::ReadResult::shrink(Columns & old_columns, const NumRows & rows_per_granule_previous) const
{
    for (auto & column : old_columns)
    {
        if (!column)
            continue;

        if (const auto * column_const = typeid_cast<const ColumnConst *>(column.get()))
        {
            column = column_const->cloneResized(total_rows_per_granule);
            continue;
        }

        LOG_TEST(log, "ReadResult::shrink() column size: {} total_rows_per_granule: {}",
            column->size(), total_rows_per_granule);

        auto new_column = column->cloneEmpty();
        new_column->reserve(total_rows_per_granule);
        for (size_t j = 0, pos = 0; j < rows_per_granule_previous.size(); pos += rows_per_granule_previous[j], ++j)
        {
            if (rows_per_granule[j])
                new_column->insertRangeFrom(*column, pos, rows_per_granule[j]);
        }
        column = std::move(new_column);
    }
}

void MergeTreeRangeReader::ReadResult::shrink(Block & old_block, const NumRows & rows_per_granule_previous) const
{
    auto old_columns = old_block.getColumns();
    shrink(old_columns, rows_per_granule_previous);
    old_block.setColumns(old_columns);
}

/// The main invariant of the data in the read result is that the number of rows is
/// either equal to total_rows_per_granule (if filter has not been applied) or to the number of
/// 1s in the filter (if filter has been applied).
void MergeTreeRangeReader::ReadResult::checkInternalConsistency() const
{
    /// Check that filter size matches number of rows that will be read.
    if (final_filter.present() && final_filter.size() != total_rows_per_granule)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Final filter size {} doesn't match total_rows_per_granule {}",
            final_filter.size(), total_rows_per_granule);

    /// Check that num_rows is consistent with final_filter and rows_per_granule.
    if (final_filter.present() && final_filter.countBytesInFilter() != num_rows && total_rows_per_granule != num_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Number of rows {} doesn't match neither filter 1s count {} nor total_rows_per_granule {}",
            num_rows, final_filter.countBytesInFilter(), total_rows_per_granule);

    /// Check that additional columns have the same number of rows as the main columns.
    if (!additional_columns.empty() && additional_columns.rows() != num_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Number of rows in additional columns {} is not equal to number of rows in result columns {}",
            additional_columns.rows(), num_rows);

    /// Check that columns for patches have the same number of rows as the main columns.
    if (!columns_for_patches.empty() && columns_for_patches.rows() != num_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Number of rows in columns for patches {} is not equal to number of rows in result columns {}",
            columns_for_patches.rows(), num_rows);

    for (const auto & column : columns)
    {
        if (column)
            chassert(column->size() == num_rows);
    }
}

MarkRanges MergeTreeRangeReader::ReadResult::computeUnmatchedMarkRanges() const
{
    if (rows_per_granule.empty())
        return {};

    /// The first i_start entries in rows_per_granule come from the in-progress range that was
    /// already being read when startReadingChain began. Their mark numbers are derived from
    /// in_progress_start_mark (set iff the stream was unfinished at entry). The remaining
    /// entries belong to freshly started ranges recorded in started_ranges.
    const size_t i_start = started_ranges.empty() ? rows_per_granule.size()
                                                   : started_ranges[0].num_granules_read_before_start;

    MarkRanges result;

    auto emit = [&](size_t mark)
    {
        if (!result.empty() && result.back().end == mark)
            ++result.back().end;
        else
            result.emplace_back(mark, mark + 1);
    };

    /// In-progress prefix: granules 0 .. i_start-1.
    /// Their marks are in_progress_start_mark, in_progress_start_mark+1, ...
    /// Each entry in rows_per_granule corresponds to exactly one mark advance
    /// (stream.read or stream.toNextMark), so the simple offset holds.
    if (in_progress_start_mark.has_value())
    {
        for (size_t i = 0; i < i_start; ++i)
        {
            if (rows_per_granule[i] == 0)
                emit(*in_progress_start_mark + i);
        }
    }

    /// New-range suffix: granules i_start .. rows_per_granule.size()-1.
    size_t range_idx = 0;
    for (size_t i = i_start; i < rows_per_granule.size(); ++i)
    {
        /// Advance to the started_range that contains granule i.
        /// started_ranges[j].num_granules_read_before_start is the rows_per_granule index
        /// of the first granule in range j, so we move forward while the next range
        /// has already started at or before i.
        while (range_idx + 1 < started_ranges.size()
               && started_ranges[range_idx + 1].num_granules_read_before_start <= i)
            ++range_idx;

        if (rows_per_granule[i] == 0)
        {
            size_t offset = i - started_ranges[range_idx].num_granules_read_before_start;
            emit(started_ranges[range_idx].range.begin + offset);
        }
    }

    return result;
}

MergeTreeRangeReader::ReadResult::NumRows MergeTreeRangeReader::ReadResult::survivingRowsPerGranule() const
{
    /// Without a pending filter, `rows_per_granule` already holds the survivor count of each granule:
    /// a const-true filter keeps the raw rows (all survive), a const-false one is materialized by
    /// `clear`, which zeroes every entry. With a pending filter, `rows_per_granule` may still hold the
    /// raw rows read (filtering of an incomplete trailing granule, or of a not-yet-shrunk block, is
    /// deferred), so the survivor count has to be read from `final_filter`, whose size equals
    /// `total_rows_per_granule` and whose set bits are laid out granule by granule in `rows_per_granule`
    /// order (see `checkInternalConsistency`).
    if (!final_filter.present())
        return rows_per_granule;

    NumRows result(rows_per_granule.size());
    size_t offset = 0;

    if (final_filter.isSparse())
    {
        /// Sparse filter: the set positions are sorted and absolute within [0, total_rows_per_granule).
        const auto & indices = final_filter.getSparseIndices()->getData();
        size_t idx_pos = 0;
        for (size_t i = 0; i < rows_per_granule.size(); ++i)
        {
            const size_t end = offset + rows_per_granule[i];
            size_t survived = 0;
            while (idx_pos < indices.size() && indices[idx_pos] < end)
            {
                ++idx_pos;
                ++survived;
            }
            result[i] = survived;
            offset = end;
        }
    }
    else
    {
        const UInt8 * filter_data = final_filter.getData().data();
        for (size_t i = 0; i < rows_per_granule.size(); ++i)
        {
            result[i] = countBytesInFilter(filter_data, offset, offset + rows_per_granule[i]);
            offset += rows_per_granule[i];
        }
    }

    return result;
}

std::string MergeTreeRangeReader::ReadResult::dumpInfo() const
{
    WriteBufferFromOwnString out;
    out << "num_rows: " << num_rows
        << ", columns: " << columns.size()
        << ", total_rows_per_granule: " << total_rows_per_granule;
    if (final_filter.present())
    {
        out << ", filter size: " << final_filter.size()
        << ", filter 1s: " << final_filter.countBytesInFilter();
    }
    else
    {
        out << ", no filter";
    }
    for (size_t ci = 0; ci < columns.size(); ++ci)
    {
        out << ", column[" << ci << "]: ";
        if (!columns[ci])
            out << " nullptr";
        else
        {
            out << " " << columns[ci]->dumpStructure();
        }
    }
    if (!additional_columns.empty())
    {
        out << ", additional_columns: " << additional_columns.dumpStructure();
    }
    if (!columns_for_patches.empty())
    {
        out << ", columns_for_patches: " << columns_for_patches.dumpStructure();
    }
    return out.str();
}

void MergeTreeRangeReader::ReadResult::setFilterConstTrue()
{
    /// Remove the filter, so newly read columns will not be filtered.
    final_filter = FilterWithCachedCount();
}

static ColumnPtr andFilters(ColumnPtr c1, ColumnPtr c2)
{
    if (c1->size() != c2->size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Size of filters don't match: {} and {}",
            c1->size(), c2->size());

    auto res = ColumnUInt8::create(c1->size());
    auto & res_data = res->getData();
    const auto & c1_data = typeid_cast<const ColumnUInt8&>(*c1).getData();
    const auto & c2_data = typeid_cast<const ColumnUInt8&>(*c2).getData();
    const size_t size = c1->size();
    /// The double NOT operators (!!) convert the non-zeros to the bool value of true (0x01) and zeros to false (0x00).
    /// After casting them to UInt8, '&' could replace '&&' for the 'AND' operation implementation and at the same
    /// time enable the auto vectorization.
    for (size_t i = 0; i < size; ++i)
        res_data[i] = (static_cast<UInt8>(!!c1_data[i]) & static_cast<UInt8>(!!c2_data[i]));
    return res;
}

static ColumnPtr combineFilters(ColumnPtr first, ColumnPtr second);

void MergeTreeRangeReader::ReadResult::applyFilter(const FilterWithCachedCount & filter)
{
    if (filter.size() != num_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Filter size {} doesn't match number of rows {}",
            filter.size(), num_rows);

    LOG_TEST(log, "ReadResult::applyFilter() num_rows before: {}", num_rows);

    filterColumns(columns, filter);
    filterBlock(additional_columns, filter);
    filterBlock(columns_for_patches, filter);
    filterBlock(patch_versions_block, filter);

    if (part_offsets_for_patches)
    {
        Columns part_offsets{part_offsets_for_patches};
        filterColumns(part_offsets, filter);
        part_offsets_for_patches = part_offsets.front();
    }

    num_rows = filter.countBytesInFilter();

    LOG_TEST(log, "ReadResult::applyFilter() num_rows after: {}", num_rows);
}

void MergeTreeRangeReader::ReadResult::optimize(const FilterWithCachedCount & current_filter, bool can_read_incomplete_granules_, bool must_apply_filter)
{
    checkInternalConsistency();

    /// Combine new filter with the previous one if it is present.
    /// This filter has the size of total_rows_per granule. It is applied after reading contiguous chunks from
    /// the start of each granule.
    FilterWithCachedCount filter = current_filter;
    if (final_filter.present())
    {
        /// If current filter has the same size as the final filter, it means that the final filter has not been applied.
        /// In this case we AND current filter with the existing final filter.
        /// In other case, when the final filter has been applied, the size of current step filter will be equal to number of ones
        /// in the final filter. In this case we combine current filter with the final filter.
        ColumnPtr combined_filter;
        if (current_filter.size() == final_filter.size())
            combined_filter = andFilters(final_filter.getColumn(), current_filter.getColumn());
        else
            combined_filter = combineFilters(final_filter.getColumn(), current_filter.getColumn());

        filter = FilterWithCachedCount(combined_filter);
    }

    if (total_rows_per_granule == 0 || !filter.present())
        return;

    NumRows zero_tails;
    auto total_zero_rows_in_tails = filter.isSparse()
        ? countZeroTailsFromSparse(*filter.getSparseIndices(), zero_tails, can_read_incomplete_granules_)
        : countZeroTails(filter.getData(), zero_tails, can_read_incomplete_granules_);

    LOG_TEST(log, "ReadResult::optimize() before: {}", dumpInfo());

    SCOPE_EXIT(
        if (!std::uncaught_exceptions())
        {
            checkInternalConsistency();
            LOG_TEST(log, "ReadResult::optimize() after: {}", dumpInfo());
        }
    );

    if (total_zero_rows_in_tails == filter.size())
    {
        LOG_TEST(log, "ReadResult::optimize() combined filter is const False");
        clear();
        return;
    }
    if (total_zero_rows_in_tails == 0 && filter.countBytesInFilter() == filter.size())
    {
        LOG_TEST(log, "ReadResult::optimize() combined filter is const True");
        setFilterConstTrue();
        return;
    }
    /// Shrinking a tail ends the current delayed read and forces a fresh seek
    /// for the next granule, so it only pays off when enough rows are dropped
    /// to outweigh the extra seek and misaligned filesystem-cache segment.
    /// A chain that cannot read incomplete granules (Compact parts) only has whole-granule tails,
    /// and its reader seeks to each column of each granule anyway, so dropping one costs no seek.
    if (2 * total_zero_rows_in_tails > filter.size() || (!can_read_incomplete_granules_ && total_zero_rows_in_tails > 0))
    {
        const NumRows rows_per_granule_previous = rows_per_granule;
        const size_t total_rows_per_granule_previous = total_rows_per_granule;

        for (auto i : collections::range(0, rows_per_granule.size()))
        {
            rows_per_granule[i] -= zero_tails[i];
        }
        num_rows_to_skip_in_last_granule += rows_per_granule_previous.back() - rows_per_granule.back();
        total_rows_per_granule = total_rows_per_granule_previous - total_zero_rows_in_tails;

        /// Check if const 1 after shrink.
        /// We can apply shrink only if after the previous step the number of rows in the result
        /// matches the rows_per_granule info. Otherwise we will not be able to match newly added zeros in granule tails.
        if (num_rows == total_rows_per_granule_previous
            && filter.countBytesInFilter() + total_zero_rows_in_tails == total_rows_per_granule_previous) /// All zeros are in tails?
        {
            setFilterConstTrue();

            /// If all zeros are in granule tails, we can use shrink to filter out rows.
            shrink(columns, rows_per_granule_previous); /// shrink acts as filtering in such case
            shrink(additional_columns, rows_per_granule_previous);
            shrink(columns_for_patches, rows_per_granule_previous);
            shrink(patch_versions_block, rows_per_granule_previous);

            if (part_offsets_for_patches)
            {
                Columns part_offsets{part_offsets_for_patches};
                shrink(part_offsets, rows_per_granule_previous);
                part_offsets_for_patches = part_offsets.front();
            }

            num_rows = total_rows_per_granule;

            LOG_TEST(log, "ReadResult::optimize() after shrink {}", dumpInfo());
        }
        else
        {
            auto new_filter = ColumnUInt8::create(filter.size() - total_zero_rows_in_tails);
            IColumn::Filter & new_data = new_filter->getData();

            /// Shorten the filter by removing zeros from granule tails
            collapseZeroTails(filter.getData(), rows_per_granule_previous, new_data);
            if (total_rows_per_granule != new_filter->size())
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "New filter size {} doesn't match number of rows to be read {}",
                    new_filter->size(),
                    total_rows_per_granule);

            /// Need to apply combined filter here before replacing it with shortened one because otherwise
            /// the filter size will not match the number of rows in the result columns.
            if (num_rows == total_rows_per_granule_previous)
            {
                /// Filter from the previous steps has not been applied yet, do it now.
                applyFilter(filter);
            }
            else
            {
                /// Filter was applied before, so apply only new filter from the current step.
                applyFilter(current_filter);
            }

            final_filter = FilterWithCachedCount(new_filter->getPtr());
            if (num_rows != final_filter.countBytesInFilter())
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Count of 1s in final filter {} doesn't match number of rows {}",
                    final_filter.countBytesInFilter(),
                    num_rows);

            LOG_TEST(log, "ReadResult::optimize() after colapseZeroTails {}", dumpInfo());
        }
    }
    else
    {
        /// Check if we have rows already filtered at the previous step. In such case we must apply the filter because
        /// otherwise num_rows doesn't match total_rows_per_granule and the next read step will not know how to filter
        /// newly read columns to match the num_rows.
        if (num_rows != total_rows_per_granule)
        {
            applyFilter(current_filter);
        }
        /// Another guess, if it's worth filtering at PREWHERE
        else if (must_apply_filter || (static_cast<double>(filter.countBytesInFilter()) < 0.6 * static_cast<double>(filter.size())))
        {
            applyFilter(filter);
        }

        final_filter = std::move(filter);
    }
}

size_t MergeTreeRangeReader::ReadResult::countZeroTails(IColumn::FilterView filter_vec, NumRows & zero_tails, bool can_read_incomplete_granules_) const
{
    zero_tails.resize(0);
    zero_tails.reserve(rows_per_granule.size());

    const auto * filter_data = filter_vec.data();

    size_t total_zero_rows_in_tails = 0;

    for (auto rows_to_read : rows_per_granule)
    {
        /// Count the number of zeros at the end of filter for rows were read from current granule.
        size_t zero_tail = numZerosInTail(filter_data, filter_data + rows_to_read);
        if (!can_read_incomplete_granules_ && zero_tail != rows_to_read)
            zero_tail = 0;
        zero_tails.push_back(zero_tail);
        total_zero_rows_in_tails += zero_tails.back();
        filter_data += rows_to_read;
    }

    return total_zero_rows_in_tails;
}

size_t MergeTreeRangeReader::ReadResult::countZeroTailsFromSparse(
    const ColumnUInt64 & sparse_indices, NumRows & zero_tails, bool can_read_incomplete_granules_) const
{
    zero_tails.resize(0);
    zero_tails.reserve(rows_per_granule.size());

    const auto & idx = sparse_indices.getData();
    size_t total_zero_rows_in_tails = 0;
    size_t granule_start = 0;
    const auto * it = idx.begin();

    for (auto rows_to_read : rows_per_granule)
    {
        const size_t granule_end = granule_start + rows_to_read;
        const auto * it_end = std::lower_bound(it, idx.end(), granule_end);
        size_t zero_tail = 0;
        if (it == it_end)
            zero_tail = rows_to_read;
        else
            zero_tail = granule_end - (*(it_end - 1) + 1);

        if (!can_read_incomplete_granules_ && zero_tail != rows_to_read)
            zero_tail = 0;

        zero_tails.push_back(zero_tail);
        total_zero_rows_in_tails += zero_tail;
        it = it_end;
        granule_start = granule_end;
    }

    return total_zero_rows_in_tails;
}

void MergeTreeRangeReader::ReadResult::collapseZeroTails(IColumn::FilterView filter_vec, const NumRows & rows_per_granule_previous, IColumn::Filter & new_filter_vec) const
{
    const auto * filter_data = filter_vec.data();
    auto * new_filter_data = new_filter_vec.data();

    for (auto i : collections::range(0, rows_per_granule.size()))
    {
        memcpySmallAllowReadWriteOverflow15(new_filter_data, filter_data, rows_per_granule[i]);
        filter_data += rows_per_granule_previous[i];
        new_filter_data += rows_per_granule[i];
    }

    new_filter_vec.resize(new_filter_data - new_filter_vec.data());
}

DECLARE_X86_64_V4_SPECIFIC_CODE(
static size_t numZerosInTail(const UInt8 * begin, const UInt8 * end)
{
    size_t count = 0;
    const __m512i zero64 = _mm512_setzero_epi32();
    while (end - begin >= 64)
    {
        end -= 64;
        const auto * pos = end;
        UInt64 val = static_cast<UInt64>(_mm512_cmp_epi8_mask(
                        _mm512_loadu_si512(reinterpret_cast<const __m512i *>(pos)),
                        zero64,
                        _MM_CMPINT_EQ));
        val = ~val;
        if (val == 0)
            count += 64;
        else
        {
            count += std::countl_zero(val);
            return count;
        }
    }
    while (end > begin && end[-1] == 0)
    {
        --end;
        ++count;
    }
    return count;
}
)

size_t MergeTreeRangeReader::ReadResult::numZerosInTail(const UInt8 * begin, const UInt8 * end)
{
#if USE_X86_64_MULTITARGET_CODE
    /// check if cpu support avx512 dynamically, haveAVX512BW contains check of haveAVX512F
    if (isArchSupported(TargetArch::x86_64_v4))
        return TargetSpecific::x86_64_v4::numZerosInTail(begin, end);
#endif

    size_t count = 0;

#if defined(__AVX2__)
    const __m256i zero32 = _mm256_setzero_si256();
    while (end - begin >= 64)
    {
        end -= 64;
        const auto * pos = end;
        UInt64 val =
            (static_cast<UInt64>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(
                        _mm256_loadu_si256(reinterpret_cast<const __m256i *>(pos)),
                        zero32))) & 0xffffffffu)
            | (static_cast<UInt64>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(
                        _mm256_loadu_si256(reinterpret_cast<const __m256i *>(pos + 32)),
                        zero32))) << 32u);

        val = ~val;
        if (val == 0)
            count += 64;
        else
        {
            count += std::countl_zero(val);
            return count;
        }
    }
    while (end > begin && end[-1] == 0)
    {
        --end;
        ++count;
    }
    return count;
#elif CH_SIMD_ARM
    const uint8x16_t bitmask = {0x01, 0x02, 0x4, 0x8, 0x10, 0x20, 0x40, 0x80, 0x01, 0x02, 0x4, 0x8, 0x10, 0x20, 0x40, 0x80};
    while (end - begin >= 64)
    {
        end -= 64;
        const auto * src = reinterpret_cast<const unsigned char *>(end);
        const uint8x16_t p0 = vceqzq_u8(vld1q_u8(src));
        const uint8x16_t p1 = vceqzq_u8(vld1q_u8(src + 16));
        const uint8x16_t p2 = vceqzq_u8(vld1q_u8(src + 32));
        const uint8x16_t p3 = vceqzq_u8(vld1q_u8(src + 48));
        uint8x16_t t0 = vandq_u8(p0, bitmask);
        uint8x16_t t1 = vandq_u8(p1, bitmask);
        uint8x16_t t2 = vandq_u8(p2, bitmask);
        uint8x16_t t3 = vandq_u8(p3, bitmask);
        uint8x16_t sum0 = vpaddq_u8(t0, t1);
        uint8x16_t sum1 = vpaddq_u8(t2, t3);
        sum0 = vpaddq_u8(sum0, sum1);
        sum0 = vpaddq_u8(sum0, sum0);
        UInt64 val = vgetq_lane_u64(vreinterpretq_u64_u8(sum0), 0);
        val = ~val;
        if (val == 0)
            count += 64;
        else
        {
            count += std::countl_zero(val);
            return count;
        }
    }
    while (end > begin && end[-1] == 0)
    {
        --end;
        ++count;
    }
    return count;
#else

    while (end > begin && end[-1] == 0)
    {
        --end;
        ++count;
    }
    return count;
#endif
}

MergeTreeRangeReader::MergeTreeRangeReader(
    IMergeTreeReader * merge_tree_reader_,
    Block prev_reader_header_,
    const PrewhereExprStep * prewhere_info_,
    ReadStepPerformanceCountersPtr performance_counters_,
    bool main_reader_,
    bool can_read_incomplete_granules_)
    : merge_tree_reader(merge_tree_reader_)
    , index_granularity(&(merge_tree_reader->data_part_info_for_read->getIndexGranularity()))
    , prewhere_info(prewhere_info_)
    , performance_counters(std::move(performance_counters_))
    , main_reader(main_reader_)
    , can_read_incomplete_granules(can_read_incomplete_granules_)
{
    result_sample_block = std::move(prev_reader_header_);

    for (const auto & name_and_type : merge_tree_reader->getColumns())
    {
        read_sample_block.insert({name_and_type.type->createColumn(), name_and_type.type, name_and_type.name});
        result_sample_block.insert({name_and_type.type->createColumn(), name_and_type.type, name_and_type.name});
    }

    /// A column of the table hides the virtual column of the same name: it is read from the part or gets its default.
    const auto & storage_columns = merge_tree_reader->getStorageSnapshot()->metadata->getColumns();
    auto find_virtual_column_position = [&](const String & name) -> std::optional<size_t>
    {
        if (storage_columns.has(name))
            return {};
        return read_sample_block.findPositionByName(name);
    };

    part_offset_position = find_virtual_column_position("_part_offset");
    block_offset_position = read_sample_block.findPositionByName(BlockOffsetColumn::name);
    part_granule_offset_position = find_virtual_column_position("_part_granule_offset");
    distance_position = find_virtual_column_position("_distance");

    table_has_part_offset_column = storage_columns.has("_part_offset");

    if (prewhere_info)
    {
        const auto & step = *prewhere_info;
        /// Must match the runtime behavior: `executePrewhereActionsAndFilterColumns`
        /// returns early for `None`-type steps (e.g. text index read steps) without
        /// executing actions or removing filter columns.  If we execute them here on
        /// the sample block, the column order diverges from the actual data, causing
        /// column type mismatches in downstream filter steps.
        if (step.type != PrewhereExprStep::None)
        {
            if (step.actions)
                step.actions->execute(result_sample_block, true);

            if (step.remove_filter_column)
                result_sample_block.erase(step.filter_column_name);
        }
    }
}

size_t MergeTreeRangeReader::numReadRowsInCurrentGranule() const
{
    return stream.numReadRowsInCurrentGranule();
}

size_t MergeTreeRangeReader::numPendingRowsInCurrentGranule() const
{
    auto pending_rows = stream.numPendingRowsInCurrentGranule();

    if (pending_rows)
        return pending_rows;

    return numRowsInCurrentGranule();
}

size_t MergeTreeRangeReader::numRowsInCurrentGranule() const
{
    /// Use `current_mark_index_granularity` if the stream is initialized;
    /// otherwise, fallback to the granularity of the first mark from the reader.
    if (stream.current_mark_index_granularity)
        return stream.current_mark_index_granularity;
    else
        return index_granularity->getMarkRows(merge_tree_reader->getFirstMarkToRead());
}

size_t MergeTreeRangeReader::currentMark() const
{
    return stream.currentMark();
}

[[clang::no_destroy]] const NameSet MergeTreeRangeReader::virtuals_to_fill = {"_part_offset", "_block_offset", "_distance", "_part_granule_offset"};

size_t MergeTreeRangeReader::Stream::numPendingRows() const
{
    size_t rows_between_marks = index_granularity->getRowsCountInRange(current_mark, last_mark);
    return rows_between_marks - offset_after_current_mark;
}

UInt64 MergeTreeRangeReader::Stream::currentPartOffset() const
{
    return index_granularity->getMarkStartingRow(current_mark) + offset_after_current_mark;
}

UInt64 MergeTreeRangeReader::Stream::lastPartOffset() const
{
    return index_granularity->getMarkStartingRow(last_mark);
}


size_t MergeTreeRangeReader::Stream::ceilRowsToCompleteGranules(size_t rows_num) const
{
    /// Find the first occurrence of mark that satisfies getRowsCountInRange(left, mark + 1) >= rows_num
    /// in [current_mark, last_mark).
    chassert(current_mark + 1 <= last_mark);
    size_t left_mark = current_mark;
    size_t right_mark = last_mark;
    while (left_mark < right_mark)
    {
        size_t mid_mark = left_mark + (right_mark - left_mark) / 2;
        if (index_granularity->getRowsCountInRange(current_mark, mid_mark + 1) >= rows_num)
            right_mark = mid_mark;
        else
            left_mark = mid_mark + 1;
    }
    size_t end_mark = (left_mark == last_mark) ? left_mark : left_mark + 1;
    return index_granularity->getRowsCountInRange(current_mark, end_mark);
}

/// The rows from the current position to the end of the stripe of the columns cache that is the
/// closest to `rows_num`, but at most a quarter farther; `rows_num` if the range has no such stripe end.
/// A block that is a whole stripe is served from the cache and written to it without a copy.
/// A stripe that is served from the cache, or written to it, is read whole even if `rows_num` is
/// less: the block shares the columns of the cache, so it is not copied. But not beyond twice
/// `max_stripe_block_rows`, see `MergeTreeReadTask::read`. Only if every reader of the chain can: the
/// columns a later reader reads from disk would make the block as large.
size_t MergeTreeRangeReader::Stream::alignRowsToColumnsCacheStripes(
    size_t rows_num, size_t stripe_marks, size_t max_stripe_block_rows, std::span<IMergeTreeReader * const> columns_cache_readers) const
{
    const size_t rows = alignRowsToColumnsCacheStripesImpl(rows_num, stripe_marks);
    const size_t stripe_end = (current_mark / stripe_marks + 1) * stripe_marks;
    if (offset_after_current_mark != 0 || current_mark % stripe_marks != 0 || stripe_end > last_mark)
        return rows;
    const size_t stripe_rows = index_granularity->getRowsCountInRange(current_mark, stripe_end);
    /// `stripe_rows > 2 * max_stripe_block_rows` without overflowing for a huge `max_block_size`
    /// (`stripe_rows` is positive here, because `rows >= stripe_rows` otherwise).
    if (rows >= stripe_rows || (stripe_rows - 1) / 2 >= max_stripe_block_rows)
        return rows;
    for (auto * reader : columns_cache_readers)
    {
        if (!reader->canReadWholeColumnsCacheStripe(current_mark))
            return rows;
    }
    return stripe_rows;
}

size_t MergeTreeRangeReader::Stream::alignRowsToColumnsCacheStripesImpl(size_t rows_num, size_t stripe_marks) const
{
    size_t rows = 0;
    size_t below = 0;
    for (size_t mark = current_mark; mark < last_mark; ++mark)
    {
        rows += mark == current_mark ? numPendingRowsInCurrentGranule() : index_granularity->getMarkRows(mark);
        if ((mark + 1) % stripe_marks != 0)
            continue;
        if (rows < rows_num)
        {
            below = rows;
            continue;
        }
        if (below && rows_num - below <= rows - rows_num)
            return below;
        /// The block grows to end at a stripe, but only by a quarter. A block of up to twice the rows asked for
        /// doubles the memory of everything computed from it: e.g. with blocks of one granule, the last two
        /// granules of every stripe came as one block. Otherwise the block is what was asked for, and a later
        /// one ends at the stripe. A whole stripe is read when the cache serves or keeps it,
        /// see `alignRowsToColumnsCacheStripes`.
        if (rows - rows_num <= rows_num / 4)
            return rows;
        return below ? below : rows_num;
    }
    return rows_num;
}

bool MergeTreeRangeReader::isCurrentRangeFinished() const
{
    return stream.isFinished();
}

static size_t getBytesInColumn(const IColumn & column)
{
    if (const auto * col_str = typeid_cast<const ColumnString *>(&column))
    {
        /// This function is used to estimate the number of bytes read from disk. For String column offsets might actually take
        /// more memory than chars, so blindly assuming that each offset takes 8 bytes might overestimate the actual bytes read.
        return col_str->getChars().size() + col_str->getOffsets().size() * getLengthOfVarUInt(col_str->getOffsets().back());
    }
    else if (const auto * col_sparse = typeid_cast<const ColumnSparse *>(&column))
    {
        /// Same logic as ColumnString for sparse columns.
        const auto & values = col_sparse->getValuesColumn();
        const auto & offsets = col_sparse->getOffsetsColumn();

        if (offsets.empty())
            return 0;

        /// Offsets are stored as VarInt; estimate their total size using the last offset's length.
        return getBytesInColumn(values)
            + offsets.size() * getLengthOfVarInt(offsets.getInt(offsets.size() - 1));
    }
    else if (const auto * col_replicated = typeid_cast<const ColumnReplicated *>(&column))
    {
        /// The values that the deduplication on read (`deduplicate_strings_on_read`) did not store twice were read
        /// from the disk as well. So every row counts with the value it refers to, the same way as in a full column:
        /// otherwise the limits on the bytes to read would depend on the representation of the column in memory.
        const size_t num_rows = col_replicated->size();
        if (num_rows == 0)
            return 0;

        const IColumn & nested = *col_replicated->getNestedColumn();
        ColumnUInt64::Container rows_per_value(nested.size(), 0);
        col_replicated->getIndexes().countRowsInIndexedData(rows_per_value);

        if (const auto * nested_str = typeid_cast<const ColumnString *>(&nested))
        {
            const auto & nested_offsets = nested_str->getOffsets();
            size_t chars_size = 0;
            for (size_t i = 0; i < rows_per_value.size(); ++i)
                chars_size += rows_per_value[i] * (nested_offsets[i] - nested_offsets[static_cast<ssize_t>(i) - 1]);

            /// The last offset of the full column would be the size of its chars (see above).
            return chars_size + num_rows * getLengthOfVarUInt(chars_size);
        }

        size_t bytes = 0;
        for (size_t i = 0; i < rows_per_value.size(); ++i)
            bytes += rows_per_value[i] * nested.byteSizeAt(i);
        return bytes;
    }
    else
    {
        return column.byteSize();
    }
}

static size_t getTotalBytesInColumns(const Columns & columns, const IMergeTreeReader & reader)
{
    size_t total_bytes = 0;
    for (size_t pos = 0; pos < columns.size(); ++pos)
    {
        const auto & column = columns[pos];
        if (!column)
            continue;

        /// A reader that deduplicated the values of a column has counted the bytes while reading them.
        if (const auto bytes = reader.tryGetBytesReadIntoDeduplicatedColumn(pos, *column))
            total_bytes += *bytes;
        else
            total_bytes += getBytesInColumn(*column);
    }
    return total_bytes;
}

MergeTreeRangeReader::ReadResult MergeTreeRangeReader::startReadingChain(
    size_t max_rows, MarkRanges & ranges, size_t max_stripe_block_rows, std::span<IMergeTreeReader * const> columns_cache_readers)
{
    IMergeTreeReader * const this_reader[] = {merge_tree_reader};
    if (columns_cache_readers.empty())
        columns_cache_readers = this_reader;

    ReadResult result(log);
    /// Read into uniquely-owned mutable columns; move them into the shared result.columns once reading is finished.
    /// The columns the reader shares with the columns cache come separately, already immutable.
    MutableColumns read_columns(merge_tree_reader->getResultColumnCount());
    Columns shared_columns(read_columns.size());

    /// The stream could be unfinished by the previous read request because of max_rows limit.
    /// In this case it will have some rows from the previously started range. We need to save current_mark
    /// to properly fill ReadRange for query condition cache.
    std::optional<size_t> current_mark;
    if (!stream.isFinished())
    {
        current_mark = stream.current_mark;
        result.in_progress_start_mark = stream.current_mark;
    }

    /// There should be no delayed rows from the previous read request.
    /// (If it's so then the previous read request didn't call stream.finalize().)
    stream.checkNoDelayedRows();

    /// Stream is lazy. result.num_added_rows is the number of rows added to block which is not equal to
    /// result.num_rows_read until call to stream.finalize(). Also result.num_added_rows may be less than
    /// result.num_rows_read if the last granule in range also the last in part (so we have to adjust last granule).
    {
        bool use_query_condition_cache = merge_tree_reader->getMergeTreeReaderSettings().use_query_condition_cache;
        result.debug_max_rows = max_rows;
        result.debug_use_query_condition_cache = use_query_condition_cache;
        result.debug_can_read_incomplete_granules = can_read_incomplete_granules;
        size_t space_left = max_rows;
        /// The readers of a chain read the same part, so those that use the columns cache agree on its stripes.
        size_t stripe_marks = 0;
        for (const auto * reader : columns_cache_readers)
            stripe_marks = std::max(stripe_marks, reader->getColumnsCacheStripeMarks());
        bool aligned_to_stripes = stripe_marks <= 1;
        while (space_left && (!stream.isFinished() || !ranges.empty()))
        {
            if (stream.isFinished())
            {
                size_t finalized = stream.finalize(read_columns, shared_columns);
                result.debug_rows_from_finalize_in_loop += finalized;
                result.addRows(finalized);
                if (current_mark && *current_mark < stream.last_mark)
                    result.addReadRange(MarkRange(*current_mark, stream.last_mark));

                stream = Stream(ranges.front().begin, ranges.front().end, merge_tree_reader);
                result.addRange(ranges.front());
                ranges.pop_front();
                current_mark = stream.current_mark;
                ++result.debug_num_ranges_processed;

                /// The new range starts anywhere in a stripe: its blocks are aligned anew.
                aligned_to_stripes = stripe_marks <= 1;
            }

            if (merge_tree_reader->canSkipMark(currentMark()))
            {
                result.addGranule(0, {0, 0} /* unused when granule has no rows to read */);
                stream.toNextMark();
                ++result.debug_skipped_marks;
                continue;
            }

            if (!aligned_to_stripes)
            {
                space_left = stream.alignRowsToColumnsCacheStripes(space_left, stripe_marks, max_stripe_block_rows, columns_cache_readers);
                aligned_to_stripes = true;
            }

            size_t current_space = space_left;

            /// If any reader in chain can't read part of granule, or query condition cache
            /// requires complete marks, we have to increase number of reading rows to read
            /// complete granules and exceed max_rows a bit.
            if (use_query_condition_cache || !can_read_incomplete_granules
                || merge_tree_reader->getMergeTreeReaderSettings().force_read_complete_granules)
                current_space = stream.ceilRowsToCompleteGranules(space_left);

            auto rows_to_read = std::min(current_space, stream.numPendingRowsInCurrentGranule());

            bool last = rows_to_read == space_left;
            UInt64 starting_offset = stream.currentPartOffset();
            UInt64 granule_offset = stream.current_mark;
            size_t read_rows = stream.read(read_columns, shared_columns, rows_to_read, !last);
            result.debug_rows_from_read_in_loop += read_rows;
            result.addRows(read_rows);
            result.addGranule(rows_to_read, {starting_offset, granule_offset});
            space_left = (rows_to_read > space_left ? 0 : space_left - rows_to_read);
        }
    }

    {
        size_t finalized = stream.finalize(read_columns, shared_columns);
        result.debug_rows_from_finalize_post_loop += finalized;
        result.addRows(finalized);
    }

    /// Reading is finished: hand the columns over as shared ColumnPtr.
    result.columns.reserve(read_columns.size());
    for (size_t i = 0; i < read_columns.size(); ++i)
    {
        if (read_columns[i])
            result.columns.push_back(std::move(read_columns[i]));
        else
            result.columns.push_back(std::move(shared_columns[i]));
    }

    size_t last_mark = stream.isFinished() ? stream.last_mark : stream.current_mark;
    if (current_mark && current_mark < last_mark)
        result.addReadRange(MarkRange{*current_mark, last_mark});

    /// Last granule may be incomplete.
    if (!result.rows_per_granule.empty())
        result.adjustLastGranule();

    fillVirtualColumns(result.columns, result);

    /// A step that materializes no on-disk column (constant PREWHERE, or a filter over a column
    /// absent from the part) reports no rows read, though the granule sizes taken from the index
    /// are correct and those rows flow on through the chain. Only this front step accumulates it.
    if (result.numReadRows() == 0)
        result.addRows(result.total_rows_per_granule);

    result.num_rows = result.numReadRows();

    updatePerformanceCounters(result.numReadRows());

    if (merge_tree_reader->producesFilterOnly())
    {
        chassert(result.columns.size() == 1);

        /// Use the filter column provided by the index reader, if available.
        if (result.columns.front() != nullptr)
        {
            auto current_filter = FilterWithCachedCount(result.columns.front());
            result.columns.clear();
            result.optimize(current_filter, can_read_incomplete_granules, merge_tree_reader->mustApplyFilter());
        }
        else
        {
            result.columns.clear();
        }
    }

    result.addNumBytesRead(getTotalBytesInColumns(result.columns, *merge_tree_reader));

    return result;
}

void MergeTreeRangeReader::fillVirtualColumns(Columns & columns, ReadResult & result)
{
    ColumnPtr part_offset_column;

    auto add_part_offset_column = [&](size_t pos)
    {
        chassert(pos < columns.size());

        /// Column may be persisted in part.
        if (columns[pos])
            return;

        if (!part_offset_column)
            part_offset_column = createPartOffsetColumn(result);
        columns[pos] = part_offset_column;
    };

    if (part_offset_position)
        add_part_offset_column(*part_offset_position);

    /// Column _block_offset is the same as _part_offset if it's not persisted in part.
    if (block_offset_position)
        add_part_offset_column(*block_offset_position);

    if (need_part_offsets_for_patches && table_has_part_offset_column)
    {
        if (!part_offset_column)
            part_offset_column = createPartOffsetColumn(result);
        result.part_offsets_for_patches = part_offset_column;
    }

    if (part_granule_offset_position)
    {
        chassert(*part_granule_offset_position < columns.size());
        if (!columns[*part_granule_offset_position])
            columns[*part_granule_offset_position] = createPartGranuleOffsetColumn(result);
    }

    const auto & read_hints = merge_tree_reader->getReadHints();
    /// Rescoring row filtering belongs only to the final reader. Earlier readers may
    /// share the same read hints but must not shrink the block before later stages.
    const bool apply_rescoring_row_filter = main_reader && read_hints.use_vector_search_result_filter;
    bool is_vector_search = read_hints.vector_search_results.has_value()
        && (distance_position || apply_rescoring_row_filter);
    if (is_vector_search)
    {
        ColumnPtr part_offsets_auto_column = createPartOffsetColumn(result);
        fillDistanceColumnAndFilterForVectorSearch(columns, result, part_offsets_auto_column);
    }
    else if (distance_position)
    {
        /// Fill `_distance` with a default value when vector search is not active
        /// but the column was requested (e.g. via SELECT * with asterisk_include_virtual_columns).
        auto pos = *distance_position;
        if (!columns[pos])
            columns[pos] = ColumnFloat32::create(result.total_rows_per_granule, Float32(0));
    }

    /// Always compute min/max part offset from granule offsets.
    /// Patch parts reading (MergeTreePatchReaderMerge) requires these values
    /// to determine which patches are relevant for the current block,
    /// even when `_part_offset` column is not explicitly requested.
    if (!result.min_part_offset.has_value())
    {
        if (result.granule_offsets.empty())
        {
            result.min_part_offset = 0;
            result.max_part_offset = 0;
        }
        else if (result.total_rows_per_granule == 0)
        {
            result.min_part_offset = 0;
            result.max_part_offset = 0;
        }
        else
        {
            result.min_part_offset = result.granule_offsets.front().starting_offset;

            /// Find the last granule with non-zero rows to avoid unsigned underflow in `rows_per_granule[i] - 1`.
            /// Zero-row granules can appear after `adjustLastGranule` subtracts all rows or after `clear`.
            size_t last = result.rows_per_granule.size();
            while (last > 0 && result.rows_per_granule[last - 1] == 0)
                --last;

            chassert(last > 0); /// total_rows_per_granule > 0 guarantees at least one non-zero granule
            result.max_part_offset = result.granule_offsets[static_cast<ssize_t>(last) - 1].starting_offset + result.rows_per_granule[last - 1] - 1;
        }
    }
}

void MergeTreeRangeReader::fillDistanceColumnAndFilterForVectorSearch(Columns & columns, ReadResult & /*result*/, ColumnPtr & part_offsets_auto_column)
{
    /// Populate the `_distance` virtual column from the distances we got from vector index
    /// only when the query plan requested it. Rescoring queries still use the row filter
    /// below, while the SQL pipeline computes the exact distance expression.
    const bool fill_distance = distance_position.has_value();
    MutableColumnPtr distance_column;
    Float32 * distances = nullptr;
    if (fill_distance)
    {
        auto mutable_distance_column = ColumnFloat32::create(part_offsets_auto_column->size(), Float32(999999.99));
        distances = mutable_distance_column->getData().data();
        distance_column = std::move(mutable_distance_column);
    }

    /// Populate a filter that is True only for the exact "neighbour" part offsets we got from vector index
    auto filter_data = ColumnUInt8::create(part_offsets_auto_column->size(), UInt8(0));
    IColumn::Filter & filter = filter_data->getData();

    const auto & read_hints = merge_tree_reader->getReadHints();
    const auto & offsets_and_distances = read_hints.vector_search_results.value();
    auto row_offsets_from_index = offsets_and_distances.rows;

    /// Stash the distance for an offset before sorting the offsets
    std::unordered_map<UInt64, Float32> offset_to_distance;
    if (fill_distance)
    {
        if (!offsets_and_distances.distances.has_value())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Vector search read hints must contain distances");

        const auto & distances_from_index = offsets_and_distances.distances.value();
        if (row_offsets_from_index.size() != distances_from_index.size())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Vector search read hints size mismatch: {} row offsets and {} distances",
                row_offsets_from_index.size(),
                distances_from_index.size());

        for (size_t i = 0; i < distances_from_index.size(); ++i)
            offset_to_distance[row_offsets_from_index[i]] = distances_from_index[i];
    }

    std::sort(row_offsets_from_index.begin(), row_offsets_from_index.end());

    const auto & offsets  = typeid_cast<const ColumnUInt64&>(*part_offsets_auto_column).getData();
    size_t j = 0;
    for (size_t i = 0; i < part_offsets_auto_column->size(); ++i)
    {
        while (j < row_offsets_from_index.size() && offsets[i] > row_offsets_from_index[j])
            j++;

        if (j >= row_offsets_from_index.size())
            break;

        if (offsets[i] == row_offsets_from_index[j])
        {
            filter[i] = true;
            if (fill_distance)
            {
                auto distance_it = offset_to_distance.find(offsets[i]);
                if (distance_it == offset_to_distance.end())
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Vector search read hints do not contain distance for row offset {}", offsets[i]);

                distances[i] = distance_it->second;
            }
            j++;
        }
    }

    if (fill_distance)
    {
        columns[*distance_position] = std::move(distance_column);
    }
    part_offsets_filter_for_vector_search = FilterWithCachedCount(std::move(filter_data));
}

ColumnPtr MergeTreeRangeReader::createPartOffsetColumn(ReadResult & result)
{
    auto column = ColumnUInt64::create(result.total_rows_per_granule);
    ColumnUInt64::Container & vec = column->getData();

    UInt64 * pos = vec.begin();
    const auto & rows_per_granule = result.rows_per_granule;
    const auto & granule_offsets = result.granule_offsets;

    for (size_t i = 0; i < rows_per_granule.size(); ++i)
    {
        iota(pos, rows_per_granule[i], granule_offsets[i].starting_offset);
        pos += rows_per_granule[i];
    }

    if (vec.empty())
    {
        result.min_part_offset = 0;
        result.max_part_offset = 0;
    }
    else
    {
        result.min_part_offset = vec.front();
        result.max_part_offset = vec.back();
    }

    chassert(pos == vec.end());
    return column;
}

ColumnPtr MergeTreeRangeReader::createPartGranuleOffsetColumn(ReadResult & result)
{
    auto column = ColumnUInt64::create(result.total_rows_per_granule);
    ColumnUInt64::Container & vec = column->getData();

    UInt64 * pos = vec.begin();
    const auto & rows_per_granule = result.rows_per_granule;
    const auto & granule_offsets = result.granule_offsets;

    for (size_t i = 0; i < rows_per_granule.size(); ++i)
    {
        UInt64 * next_pos = pos + rows_per_granule[i];
        std::fill(pos, next_pos, granule_offsets[i].granule_offset);
        pos = next_pos;
    }

    chassert(pos == vec.end());
    return column;
}

Columns MergeTreeRangeReader::continueReadingChain(ReadResult & result, size_t & num_rows)
{
    Columns columns;
    num_rows = 0;

    /// No columns need to be read at this step? (only more filtering)
    if (merge_tree_reader->getColumns().empty())
        return columns;

    if (result.rows_per_granule.empty())
    {
        /// If zero rows were read on prev step, there is no more rows to read.
        /// Last granule may have less rows than index_granularity, so finish reading manually.
        stream.finish();
        return columns;
    }

    /// Read into uniquely-owned mutable columns; move them into the shared result once reading is finished.
    /// The columns the reader shares with the columns cache come separately, already immutable.
    MutableColumns read_columns(merge_tree_reader->numColumnsInResult());
    Columns shared_columns(read_columns.size());

    /// If the previous steps have filtered the rows of the block, the columns of this step are filtered right
    /// after they are read (see `MergeTreeReadersChain::executeActionsBeforePrewhere`), so the values of the rows
    /// that did not pass are not needed. A reader that can skip the work on such values is told which they are.
    const bool rows_are_filtered = merge_tree_reader->usesRowsFilter()
        && result.final_filter.present()
        && result.num_rows != result.total_rows_per_granule
        && result.final_filter.size() == result.total_rows_per_granule
        && result.final_filter.countBytesInFilter() == result.num_rows;

    if (rows_are_filtered)
    {
        const auto filter = result.final_filter.getData();
        merge_tree_reader->setRowsFilter({.data = filter.data(), .size = filter.size(), .num_needed = result.num_rows});
    }

    SCOPE_EXIT({
        if (rows_are_filtered)
            merge_tree_reader->setRowsFilter({});
    });

    const auto & rows_per_granule = result.rows_per_granule;
    const auto & started_ranges = result.started_ranges;

    size_t next_range_to_start = 0;

    auto size = rows_per_granule.size();
    for (auto i : collections::range(0, size))
    {
        if (next_range_to_start < started_ranges.size()
            && i == started_ranges[next_range_to_start].num_granules_read_before_start)
        {
            num_rows += stream.finalize(read_columns, shared_columns);
            const auto & range = started_ranges[next_range_to_start].range;
            ++next_range_to_start;
            stream = Stream(range.begin, range.end, merge_tree_reader);
        }

        /// If it's not the last granule, skip remaining (filtered-out) rows to align to the next mark.
        /// This is necessary because prewhere filtering may reduce rows_per_granule[i].
        bool last = i + 1 == size;
        num_rows += stream.read(read_columns, shared_columns, rows_per_granule[i], !last);
    }

    /// The last granule may be incomplete by nature, not due to PREWHERE filtering,
    /// so we must skip an exact number of rows instead of jumping to the next mark.
    stream.skip(result.num_rows_to_skip_in_last_granule);
    num_rows += stream.finalize(read_columns, shared_columns);

    /// num_rows may be zero if current step only contains virtual columns to read.
    if (num_rows == 0)
        num_rows = result.total_rows_per_granule;

    if (num_rows != result.total_rows_per_granule)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "RangeReader read {} rows, but {} expected.",
                        num_rows, result.total_rows_per_granule);

    columns.reserve(read_columns.size());
    for (size_t i = 0; i < read_columns.size(); ++i)
    {
        if (read_columns[i])
            columns.push_back(std::move(read_columns[i]));
        else
            columns.push_back(std::move(shared_columns[i]));
    }

    fillVirtualColumns(columns, result);

    updatePerformanceCounters(num_rows);
    result.addNumBytesRead(getTotalBytesInColumns(columns, *merge_tree_reader));

    return columns;
}

void MergeTreeRangeReader::updatePerformanceCounters(size_t num_rows_read)
{
    ProfileEvents::increment(ProfileEvents::RowsReadByMainReader, main_reader * num_rows_read);
    ProfileEvents::increment(ProfileEvents::RowsReadByPrewhereReaders, (!main_reader) * num_rows_read);
    /// Null when predicate_statistics_sample_rate = 0 (default): skip the counter work.
    if (performance_counters)
        performance_counters->rows_read += num_rows_read;
}

static void checkCombinedFiltersSize(size_t bytes_in_first_filter, size_t second_filter_size)
{
    if (bytes_in_first_filter != second_filter_size)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Cannot combine filters because number of bytes in a first filter ({}) "
            "does not match second filter size ({})", bytes_in_first_filter, second_filter_size);
}

DECLARE_X86_ICELAKE_SPECIFIC_CODE(
inline void combineFiltersImpl(UInt8 * first_begin, const UInt8 * first_end, const UInt8 * second_begin)
{
    constexpr size_t AVX512_VEC_SIZE_IN_BYTES = 64;

    while (static_cast<size_t>(first_end - first_begin) >= AVX512_VEC_SIZE_IN_BYTES)
    {
        UInt64 mask = bytes64MaskToBits64Mask(first_begin);
        __m512i src = _mm512_loadu_si512(reinterpret_cast<void *>(first_begin));
        __m512i dst = _mm512_mask_expandloadu_epi8(src, static_cast<__mmask64>(mask), reinterpret_cast<const void *>(second_begin));
        _mm512_storeu_si512(reinterpret_cast<void *>(first_begin), dst);

        first_begin += AVX512_VEC_SIZE_IN_BYTES;
        second_begin += std::popcount(mask);
    }

    for (/* empty */; first_begin < first_end; ++first_begin)
    {
        if (*first_begin)
        {
            *first_begin = *second_begin;
            ++second_begin;
        }
    }
}
)

/* For each 8-bit mask of non-zero bytes of the first filter, `combine_filters_expand_table` holds a byte shuffle control
 * that moves the next bytes of the second filter to the set positions. The control byte 0x80 yields zero for both
 * `pshufb` (high bit set) and `tbl` (index out of range), also after adding up to 8 to it.
 *
 * Do not replace this with `_pdep_u64`: it is microcoded on AMD Zen 1 and Zen 2, where it is slower than the scalar loop.
 *
 * The shuffle is `SIMD::shuffleBytes` (`pshufb` or `tbl`). Other targets keep the scalar loop: a per-lane
 * `source[control[i]]` loop in place of the shuffle is ~2x slower (the table layout also assumes little-endian).
 *
 * Both filters are `PaddedPODArray`, so loading 16 bytes at `second_begin` is safe near the end.
 */
#if defined(__SSSE3__) || CH_SIMD_ARM
static constexpr auto combine_filters_expand_table = []
{
    std::array<UInt64, 256> table{};
    for (size_t mask = 0; mask < 256; ++mask)
    {
        UInt64 source_index = 0;
        for (size_t i = 0; i < 8; ++i)
        {
            if ((mask >> i) & 1)
            {
                table[mask] |= source_index << (8 * i);
                ++source_index;
            }
            else
                table[mask] |= static_cast<UInt64>(0x80) << (8 * i);
        }
    }
    return table;
}();

inline void combineFiltersImpl(UInt8 * first_begin, const UInt8 * first_end, const UInt8 * second_begin)
{
    while (first_end - first_begin >= 64)
    {
        UInt64 mask = bytes64MaskToBits64Mask(first_begin);
        for (size_t i = 0; i < 4; ++i, mask >>= 16)
        {
            UInt64 low = mask & 0xFF;
            UInt64 high = (mask >> 8) & 0xFF;
            /// The second half takes its bytes after the ones taken by the first half.
            UInt64x2 control = {
                combine_filters_expand_table[low],
                combine_filters_expand_table[high] + static_cast<UInt64>(std::popcount(low)) * 0x0101010101010101ULL};

            UInt8x16 source;
            SIMD::load(source, second_begin);
            SIMD::store(first_begin, SIMD::shuffleBytes(source, __builtin_bit_cast(UInt8x16, control)));

            first_begin += 16;
            second_begin += std::popcount(mask & 0xFFFF);
        }
    }

    for (/* empty */; first_begin < first_end; ++first_begin)
    {
        if (*first_begin)
        {
            *first_begin = *second_begin;
            ++second_begin;
        }
    }
}
#endif

/// Second filter size must be equal to number of 1s in the first filter.
/// The result has size equal to first filter size and contains 1s only where both filters contain 1s.
static ColumnPtr combineFilters(ColumnPtr first, ColumnPtr second)
{
    ConstantFilterDescription first_const_descr(*first);

    if (first_const_descr.always_true)
    {
        checkCombinedFiltersSize(first->size(), second->size());
        return second;
    }

    if (first_const_descr.always_false)
    {
        checkCombinedFiltersSize(0, second->size());
        return first;
    }

    FilterDescription first_descr(*first);

    size_t bytes_in_first_filter = countBytesInFilter(*first_descr.data);
    checkCombinedFiltersSize(bytes_in_first_filter, second->size());

    ConstantFilterDescription second_const_descr(*second);

    if (second_const_descr.always_true)
        return first;

    if (second_const_descr.always_false)
        return second->cloneResized(first->size());

    FilterDescription second_descr(*second);

    MutableColumnPtr mut_first;
    if (first_descr.data_holder)
        mut_first = IColumn::mutate(std::move(first_descr.data_holder));
    else
        mut_first = IColumn::mutate(std::move(first));

    auto & first_data = typeid_cast<ColumnUInt8 *>(mut_first.get())->getData();
    const auto * second_data = second_descr.data->data();

#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_icelake))
    {
        TargetSpecific::x86_64_icelake::combineFiltersImpl(first_data.begin(), first_data.end(), second_data);
    }
    else
#endif
    {
#if defined(__SSSE3__) || CH_SIMD_ARM
        combineFiltersImpl(first_data.begin(), first_data.end(), second_data);
#else
        for (auto & val : first_data)
        {
            if (val)
            {
                val = *second_data;
                ++second_data;
            }
        }
#endif
    }

    return mut_first;
}

void MergeTreeRangeReader::executePrewhereActionsAndFilterColumns(
    ReadResult & result, const Block & previous_header, bool keep_additional_columns, bool & actions_failed) const
{
    result.checkInternalConsistency();

    /// The vector index has returned the exact row offsets of the nearest neighbours. We use the saved Filter
    /// to only output those rows from this reader to the next Sorting step.
    const auto & read_hints = merge_tree_reader->getReadHints();
    /// Rescoring row filtering belongs only to the final reader. Earlier readers may
    /// share the same read hints but must not shrink the block before later stages.
    const bool apply_rescoring_row_filter = main_reader && read_hints.use_vector_search_result_filter;
    bool is_vector_search = read_hints.vector_search_results.has_value()
        && (distance_position || apply_rescoring_row_filter);
    if (is_vector_search && (part_offsets_filter_for_vector_search.size() == result.total_rows_per_granule))
    {
        auto current_filter = part_offsets_filter_for_vector_search;
        if (result.final_filter.present() && result.filterWasApplied() && result.num_rows != result.total_rows_per_granule)
        {
            auto filtered_column = part_offsets_filter_for_vector_search.getColumn()->filter(result.final_filter.getData(), result.num_rows);
            current_filter = FilterWithCachedCount(filtered_column);
        }

        /// No later step re-evaluates the candidates, so the filter must not be left in final_filter.
        result.optimize(current_filter, can_read_incomplete_granules, /*must_apply_filter=*/ true);
    }

    if (!prewhere_info || prewhere_info->type == PrewhereExprStep::None)
        return;

    const auto & header = read_sample_block;
    size_t num_columns = header.columns();

    /// Check that we have columns from previous steps and newly read required columns
    if (result.columns.size() < num_columns)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Invalid number of columns passed to MergeTreeRangeReader. Expected {}, got {}",
                        num_columns, result.columns.size());

    /// Restore block from columns list.
    Block block;
    size_t pos = 0;

    for (const auto & column : previous_header)
    {
        block.insert({result.columns[pos], column.type, column.name});
        ++pos;
    }

    for (auto name_and_type = header.begin(); name_and_type != header.end() && pos < result.columns.size(); ++pos, ++name_and_type)
        block.insert({result.columns[pos], name_and_type->type, name_and_type->name});

    {
        /// Columns might be projected out. A later step may need them to evaluate defaults of columns missing in the part.
        Block additional_columns;
        if (keep_additional_columns)
        {
            additional_columns = block;

            /// Carry over columns projected out at earlier steps.
            for (const auto & col : result.additional_columns)
            {
                if (!additional_columns.has(col.name))
                    additional_columns.insert(col);
            }
        }

        if (prewhere_info->actions)
        {
            const String dummy_column = addDummyColumnWithRowCount(block, result.num_rows);

            LOG_TEST(log, "Executing prewhere actions on block: {}", block.dumpStructure());

            actions_failed = true;
            prewhere_info->actions->execute(block);
            actions_failed = false;

            if (!dummy_column.empty())
                block.erase(dummy_column);
        }

        result.additional_columns.clear();

        if (keep_additional_columns)
        {
            const bool filter_column_is_removed = prewhere_info->type == PrewhereExprStep::Filter && prewhere_info->remove_filter_column;

            for (auto & col : additional_columns)
            {
                /// Exclude columns that are present in the result block to avoid storing them and filtering twice.
                /// TODO: also need to exclude the columns that are not needed for the next steps.
                ///
                /// The filter column is still in the block here but is erased from the result further down,
                /// so it does not survive as a result column and has to be stored like a projected-out one.
                /// Otherwise a single-step `PREWHERE` over a column that is itself the condition loses it,
                /// and a later step cannot evaluate the DEFAULT expression of a column missing in the part:
                /// `SELECT b FROM t PREWHERE a` with `b DEFAULT a % 13` filled `b` with the type default.
                if (block.has(col.name) && !(filter_column_is_removed && col.name == prewhere_info->filter_column_name))
                    continue;
                result.additional_columns.insert(col);
            }
        }
    }

    result.columns.clear();
    result.columns.reserve(block.columns());
    for (auto & col : block)
        result.columns.emplace_back(std::move(col.column));

    if (prewhere_info->type == PrewhereExprStep::Filter)
    {
        /// Filter computed at the current step. Its size is equal to num_rows which is <= total_rows_per_granule
        size_t filter_column_pos = block.getPositionByName(prewhere_info->filter_column_name);
        auto current_step_filter = result.columns[filter_column_pos];

        /// In case when we are returning prewhere column the caller expects it to serve as a final filter:
        /// it must contain 0s not only from the current step but also from all the previous steps.
        /// One way to achieve this is to apply the final_filter if we know that the final_filter was not applied at
        /// several previous steps but was accumulated instead.
        result.can_return_prewhere_column_without_filtering = result.filterWasApplied();

        if (prewhere_info->remove_filter_column)
            result.columns.erase(result.columns.begin() + filter_column_pos);

        FilterWithCachedCount current_filter(current_step_filter);

        /// PREWHERE ProfileEvents: the number of rows this step filters out. The granule-level counters
        /// (GranulesReadByPrewhereReaders / GranulesSkippedByPrewhereReaders) are computed once per part by
        /// `MergeTreeReadersChain` from the final, all-steps-applied result, because a granule may be split
        /// across read blocks and a later PREWHERE step may drop a granule that an earlier one did not.
        /// Rows that survived the previous steps and therefore enter this one. When an earlier step deferred its
        /// filter, `num_rows` is still the full block size, so the survivor count has to be read from final_filter.
        const size_t rows_before_prewhere_filter
            = result.final_filter.present() ? result.final_filter.countBytesInFilter() : result.num_rows;

        result.optimize(current_filter, can_read_incomplete_granules, false);
        /// Null when predicate_statistics_sample_rate = 0 (default). Counts the rows that passed all steps so far.
        if (performance_counters)
            performance_counters->rows_passed_filter += result.final_filter.present() ? result.final_filter.countBytesInFilter() : result.num_rows;

        if (prewhere_info->need_filter && !result.filterWasApplied())
        {
            /// Depending on whether the final filter was applied at the previous step or not we need to apply either
            /// just the current step filter or the accumulated filter.
            FilterWithCachedCount filter_to_apply =
                current_filter.size() == result.total_rows_per_granule
                    ? result.final_filter
                    : current_filter;

            result.applyFilter(filter_to_apply);
        }

        /// Rows that this step filtered out: those that entered the step minus those that still survive
        /// (mirrors the survivor count used for `rows_passed_filter` above). Summed over all steps, this is
        /// the total number of rows dropped by PREWHERE. Counted only for the query's PREWHERE predicate, so a
        /// row-level-security filter, a lightweight-delete mask, or an on-fly mutation is not attributed to it.
        if (prewhere_info->is_query_prewhere)
        {
            const size_t rows_after_prewhere_filter
                = result.final_filter.present() ? result.final_filter.countBytesInFilter() : result.num_rows;
            ProfileEvents::increment(ProfileEvents::RowsSkippedByPrewhereReaders, rows_before_prewhere_filter - rows_after_prewhere_filter);
        }
    }

    LOG_TEST(log, "After execute prewhere {}", result.dumpInfo());
}

std::string PrewhereExprInfo::dump() const
{
    WriteBufferFromOwnString s;

    const char indent[] = "\n      ";
    for (size_t i = 0; i < steps.size(); ++i)
    {
        s << "STEP " << i << ":\n"
            << "  ACTIONS: " << (steps[i]->actions ?
                (indent + boost::replace_all_copy(steps[i]->actions->dumpActions(), "\n", indent)) :
                "nullptr") << "\n"
            << "  COLUMN: " << steps[i]->filter_column_name << "\n"
            << "  REMOVE_COLUMN: " << steps[i]->remove_filter_column << "\n"
            << "  NEED_FILTER: " << steps[i]->need_filter << "\n\n";
    }

    return s.str();
}

std::string PrewhereExprInfo::dumpConditions() const
{
    WriteBufferFromOwnString s;

    for (size_t i = 0; i < steps.size(); ++i)
        s << (i == 0 ? "\"" : ", \"") << steps[i]->filter_column_name << "\"";

    return s.str();
}

}
