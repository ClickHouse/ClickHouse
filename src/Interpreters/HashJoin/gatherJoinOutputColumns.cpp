#include <Interpreters/HashJoin/gatherJoinOutputColumns.h>
#include <Interpreters/HashJoin/gatherJoinOutputLowCardinality.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/RowDataStore.h>
#include <Common/PODArray.h>
#include <Common/assert_cast.h>
#include <Common/memcpySmall.h>
#include <Common/typeid_cast.h>
#include <base/PackedStringRef.h>
#include <base/unaligned.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <base/sanitizer_defs.h>
#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

/// Buffers shared by all output columns of one emit call, since expanding a selection gives the same
/// answer for every column. A column stored as `ColumnReplicated` is the exception: its row remap is
/// per column, so it gets its own `remapped` pass over `flat`.
struct EmitScratch
{
    PaddedPODArray<UInt64> flat;
    PaddedPODArray<UInt64> remapped;
    GatherRanges ranges;
    bool flat_ready = false;
    bool ranges_ready = false;
};

/// Expands a list shaped selection into flat words a batch at a time.
// A batch boundary can fall inside a key's run, so the iterator into
/// the word being expanded carries over to the next call.
class FlatWordCursor
{
public:
    FlatWordCursor(const RefWordSelection & selection, UInt64 * flat_)
        : word(selection.begin), words_end(selection.end), refs(RowRefList::fromWord(0)), flat(flat_)
    {
    }

    const UInt64 * next(size_t batch_size)
    {
        size_t count = 0;
        while (count < batch_size)
        {
            if (!refs.ok())
            {
                if (word == words_end)
                    break;
                const UInt64 next_word = *word;
                ++word;
                if (!next_word)
                {
                    flat[count] = 0;
                    ++count;
                    continue;
                }
                refs = RowRefList::ForwardIterator(refsOf(next_word));
            }
            for (; count < batch_size && refs.ok(); ++refs)
            {
                flat[count] = *refs;
                ++count;
            }
        }
        chassert(count == batch_size);
        return flat;
    }

private:
    const UInt64 * word;
    const UInt64 * words_end;
    RowRefList::ForwardIterator refs;
    UInt64 * flat;
};

/// 32 rows of lead cover one source row's memory latency.
constexpr size_t look_ahead = 32;

/// A `Nullable`'s null map byte for an unmatched row: `insertDefault` inserts NULL.
constexpr char null_map_default = 1;

/// What a string run expects next while none is open. No word equals 1: a word is zero or carries
/// the inline flag. A default row sets the expectation to 1 as well, so it closes any open run.
constexpr UInt64 no_open_run = 1;

/// `STRIDE` is 0 when the width is only known at run time, as for a `FixedString(n)` of arbitrary `n`.
/// A compile-time width turns the copy into one load and one store. `default_pattern` is the `stride`
/// bytes a zero ref word writes.
/// `from_row_store` reads the plane as a row store's field: `row_store_row_length` bytes from one row's
/// value to the next, instead of the values sitting back to back.
template <bool from_row_list, bool from_row_store, size_t STRIDE>
void gatherFixedStride(
    IColumn & dst,
    const void * const * sources,
    size_t dynamic_stride,
    std::optional<size_t> row_store_row_length,
    const UInt64 * row_refs_begin,
    const UInt64 * row_refs_end,
    size_t rows_to_add,
    const char * default_pattern)
{
    const size_t stride = STRIDE ? STRIDE : dynamic_stride;
    const size_t row_step = from_row_store ? *row_store_row_length : stride;
    const std::span<char> out_span = dst.insertRawUninitialized(rows_to_add);
    chassert(out_span.size() == rows_to_add * stride);

    char * out = out_span.data();

    auto source_at = [&](UInt64 ref_word)
    {
        return static_cast<const char *>(sources[refWordBlockNo(ref_word)])
            + static_cast<size_t>(refWordRowNo(ref_word)) * row_step;
    };

    auto copy_ref = [&](UInt64 ref_word)
    {
        memcpy(out, source_at(ref_word), stride);
        out += stride;
    };

    const size_t num_refs = row_refs_end - row_refs_begin;
    for (size_t i = 0; i < num_refs; ++i)
    {
        if (i + look_ahead < num_refs)
        {
            /// Only an inline word carries a (block_no, row_number) address.
            const UInt64 ahead = row_refs_begin[i + look_ahead];
            if (refWordIsInline(ahead))
                __builtin_prefetch(source_at(ahead));
        }

        const UInt64 word = row_refs_begin[i];
        if (!word)
        {
            memcpy(out, default_pattern, stride);
            out += stride;
            continue;
        }

        if constexpr (from_row_list)
        {
            for (const UInt64 ref_word : refsOf(word))
                copy_ref(ref_word);
        }
        else
        {
            chassert(refWordIsInline(word));
            copy_ref(word);
        }
    }

    chassert(out == out_span.data() + out_span.size());
}

/// Calls `f.operator()<STRIDE>()` with `stride` as a compile-time width, or 0 for one the kernels
/// only know at run time.
template <typename F>
ALWAYS_INLINE void withStride(size_t stride, F && f)
{
    switch (stride)
    {
        case 1: f.template operator()<1>(); break;
        case 2: f.template operator()<2>(); break;
        case 4: f.template operator()<4>(); break;
        case 8: f.template operator()<8>(); break;
        case 16: f.template operator()<16>(); break;
        case 32: f.template operator()<32>(); break;
        default: f.template operator()<0>(); break;
    }
}

template <bool from_row_list>
void gatherFixedDispatch(
    IColumn & dst,
    const void * const * sources,
    size_t stride,
    std::optional<size_t> row_store_row_length,
    const UInt64 * row_refs_begin,
    const UInt64 * row_refs_end,
    size_t rows_to_add,
    const char * default_pattern)
{
    withStride(
        stride,
        [&]<size_t STRIDE>
        {
            if (row_store_row_length)
                gatherFixedStride<from_row_list, true, STRIDE>(
                    dst, sources, stride, row_store_row_length, row_refs_begin, row_refs_end, rows_to_add, default_pattern);
            else
                gatherFixedStride<from_row_list, false, STRIDE>(
                    dst, sources, stride, row_store_row_length, row_refs_begin, row_refs_end, rows_to_add, default_pattern);
        });
}

/// `row' = indexes[row]`, so the word addresses the replicated block's nested column. An identity
/// entry - a block storing the column plainly - passes the word through.
ALWAYS_INLINE UInt64 remapFlatWord(UInt64 word, const GatherRowRemap * remap_by_block)
{
    const GatherRowRemap & remap = remap_by_block[refWordBlockNo(word)];
    if (!remap.indexes_data)
        return word;
    const size_t row = refWordRowNo(word);
    size_t mapped = 0;
    switch (remap.index_width)
    {
        case 1: mapped = static_cast<const UInt8 *>(remap.indexes_data)[row]; break;
        case 2: mapped = static_cast<const UInt16 *>(remap.indexes_data)[row]; break;
        case 4: mapped = static_cast<const UInt32 *>(remap.indexes_data)[row]; break;
        default: mapped = static_cast<const UInt64 *>(remap.indexes_data)[row]; break;
    }
    /// `resolveEmitColumns` rejects a nested column with more rows than this when it takes the block.
    chassert(mapped <= std::numeric_limits<UInt32>::max());
    return (word & 0xFFFFFFFF00000000ull) | static_cast<UInt32>(mapped);
}

/// Extends the last range when the run adjoins it, so adjoining runs become a single copy.
void appendGatherRange(GatherRanges & ranges, UInt32 block_no, UInt64 begin, UInt64 length)
{
    if (!ranges.empty() && ranges.back().block_no == block_no
        && (block_no == GatherRange::default_rows || ranges.back().begin + ranges.back().length == begin))
        ranges.back().length += length;
    else
        ranges.push_back(GatherRange{.block_no = block_no, .begin = begin, .length = length});
}

/// One inline-or-zero word per output row, expanded once per emit call for every kernel to share.
const UInt64 * flatWords(const RefWordSelection & selection, const GatherRowRemap * remap_by_block, EmitScratch & scratch)
{
    const UInt64 * flat = selection.begin;
    if (selection.shape != RefWordShape::Flat)
    {
        if (!scratch.flat_ready)
        {
            scratch.flat.resize(selection.rows);
            UInt64 * out = scratch.flat.data();
            for (const UInt64 * word_i = selection.begin; word_i != selection.end; ++word_i)
            {
                if (!*word_i)
                {
                    *out = 0;
                    ++out;
                }
                else
                    for (const UInt64 ref_word : refsOf(*word_i))
                    {
                        *out = ref_word;
                        ++out;
                    }
            }
            chassert(out == scratch.flat.data() + selection.rows);
            scratch.flat_ready = true;
        }
        flat = scratch.flat.data();
    }

    if (!remap_by_block)
        return flat;

    scratch.remapped.resize(selection.rows);
    for (size_t i = 0; i < selection.rows; ++i)
        scratch.remapped[i] = flat[i] ? remapFlatWord(flat[i], remap_by_block) : 0;
    return scratch.remapped.data();
}

/// The selection as runs of source rows. A range word is either an inline ref, which is how the
/// rerange stores a single-row key, or a range node. A zero word is a run of one unmatched row.
const GatherRanges & rangesOf(const RefWordSelection & selection, EmitScratch & scratch)
{
    if (!scratch.ranges_ready)
    {
        for (const UInt64 * word_i = selection.begin; word_i != selection.end; ++word_i)
        {
            if (!*word_i)
            {
                appendGatherRange(scratch.ranges, GatherRange::default_rows, 0, 1);
                continue;
            }
            const RowRefList ref_list = RowRefList::fromWord(*word_i);
            /// A non-range list node would be mis-emitted here as a run of consecutive rows.
            chassert(ref_list.isInline() || ref_list.asBatch()->is_range);
            const UInt64 start_word = ref_list.firstWord();
            appendGatherRange(scratch.ranges, refWordBlockNo(start_word), refWordRowNo(start_word), ref_list.rows());
        }
        scratch.ranges_ready = true;
    }
    return scratch.ranges;
}

/// Rebase a range's source offsets onto a destination ending at `cursor`; returns the run of the
/// nested plane the range covers.
/// `cursor - base` is a signed shift carried in unsigned, and adding it back to each offset
/// undoes the wrap, so the result is correct modulo 2^64 whenever it is in range.
GatherRange NO_SANITIZE_UNSIGNED_OVERFLOW rebaseOffsets(const UInt64 * offsets, const GatherRange & range, UInt64 *& out_offsets, UInt64 cursor)
{
    const UInt64 base = offsets[static_cast<ssize_t>(range.begin) - 1];
    const UInt64 rebase = cursor - base;
    for (UInt64 row = range.begin; row < range.begin + range.length; ++row)
    {
        *out_offsets = offsets[row] + rebase;
        ++out_offsets;
    }
    return {.block_no = range.block_no, .begin = base, .length = offsets[range.begin + range.length - 1] - base};
}

/// One bulk copy per range from a per-block plane of `stride`-byte values; a run of unmatched rows
/// writes `default_pattern` per row. `STRIDE` is specialized for that per-row default write, which a
/// compile-time width turns into a single store.
template <size_t STRIDE>
void gatherRawRangesStride(
    IColumn & dst,
    const void * const * bases,
    size_t dynamic_stride,
    const GatherRanges & ranges,
    size_t total_rows,
    const char * default_pattern)
{
    const size_t stride = STRIDE ? STRIDE : dynamic_stride;
    const std::span<char> out_span = dst.insertRawUninitialized(total_rows);
    chassert(out_span.size() == total_rows * stride);
    char * out = out_span.data();
    for (const GatherRange & range : ranges)
    {
        if (range.isDefault())
        {
            for (UInt64 i = 0; i < range.length; ++i, out += stride)
                memcpy(out, default_pattern, stride);
            continue;
        }
        const size_t bytes = range.length * stride;
        memcpy(out, static_cast<const char *>(bases[range.block_no]) + range.begin * stride, bytes);
        out += bytes;
    }
    chassert(out == out_span.data() + out_span.size());
}

void gatherRawRanges(
    IColumn & dst,
    const void * const * bases,
    size_t stride,
    const GatherRanges & ranges,
    size_t total_rows,
    const char * default_pattern)
{
    withStride(stride, [&]<size_t STRIDE> { gatherRawRangesStride<STRIDE>(dst, bases, stride, ranges, total_rows, default_pattern); });
}

void gatherNodeRows(
    IColumn & dst, const GatherNode & node, const UInt64 * words, size_t count,
    std::optional<size_t> row_store_row_length = std::nullopt);
void gatherNodeRanges(IColumn & dst, const GatherNode & node, const GatherRanges & ranges, size_t total_rows);

/// The unmatched row of a `Kind::Rows` node. Below a `Nullable` the row is NULL and the enclosing
/// `insertDefault` owns the nested value, so the destination column's own default applies.
void insertRowsDefault(IColumn & dst, const GatherNode & node)
{
    if (node.type)
        node.type->insertDefaultInto(dst);
    else
        dst.insertDefault();
}

/// A run of one goes through `insertFrom`, because `LowCardinality`'s range form builds a used-keys
/// mapping that costs far more than translating one key.
void copyRows(IColumn & dst, const IColumn & src, size_t begin, size_t length)
{
    if (length == 1)
        dst.insertFrom(src, begin);
    else
        dst.insertRangeFrom(src, begin, length);
}

/// `Nullable` over a fixed-width column in one pass: each word is read once and serves both planes,
/// with one lead prefetch per plane, instead of a null-map pass and a value pass over the same words.
/// In the row store, the null byte and the value are adjacent bytes of the same row.
template <bool from_row_store, size_t STRIDE>
void gatherNullableFixedStride(
    ColumnNullable & dst, const GatherNode & node, const UInt64 * words, size_t count, std::optional<size_t> row_store_row_length)
{
    const GatherNode & nested = node.children[0];
    const size_t stride = STRIDE ? STRIDE : nested.stride;
    const size_t null_step = from_row_store ? *row_store_row_length : 1;
    const size_t value_step = from_row_store ? *row_store_row_length : stride;
    const void * const * null_by_block = node.data_by_block.data();
    const void * const * value_by_block = nested.data_by_block.data();
    const char * default_pattern = nested.default_pattern.data();

    const std::span<char> null_span = dst.getNullMapColumn().insertRawUninitialized(count);
    const std::span<char> value_span = dst.getNestedColumn().insertRawUninitialized(count);
    chassert(null_span.size() == count && value_span.size() == count * stride);
    char * null_out = null_span.data();
    char * value_out = value_span.data();

    for (size_t i = 0; i < count; ++i)
    {
        if (i + look_ahead < count)
        {
            const UInt64 ahead = words[i + look_ahead];
            if (ahead)
            {
                const UInt32 ahead_block = refWordBlockNo(ahead);
                const size_t ahead_row = refWordRowNo(ahead);
                __builtin_prefetch(static_cast<const char *>(null_by_block[ahead_block]) + ahead_row * null_step);
                if constexpr (!from_row_store)
                    __builtin_prefetch(static_cast<const char *>(value_by_block[ahead_block]) + ahead_row * value_step);
            }
        }
        const UInt64 word = words[i];
        if (!word)
        {
            null_out[i] = null_map_default;
            memcpy(value_out, default_pattern, stride);
            value_out += stride;
            continue;
        }
        const UInt32 block_no = refWordBlockNo(word);
        const size_t row = refWordRowNo(word);
        const size_t null_offset = row * null_step;
        /// `value_by_block` already points at the byte after the null flag at the same offset.
        const size_t value_offset = from_row_store ? null_offset : row * value_step;
        null_out[i] = static_cast<const char *>(null_by_block[block_no])[null_offset];
        memcpy(value_out, static_cast<const char *>(value_by_block[block_no]) + value_offset, stride);
        value_out += stride;
    }
    chassert(value_out == value_span.data() + value_span.size());
}

void gatherNullableRows(
    ColumnNullable & dst, const GatherNode & node, const UInt64 * words, size_t count,
    std::optional<size_t> row_store_row_length = std::nullopt)
{
    const GatherNode & nested = node.children[0];
    if (nested.kind == GatherNode::Kind::Fixed)
    {
        withStride(
            nested.stride,
            [&]<size_t STRIDE>
            {
                if (row_store_row_length)
                    gatherNullableFixedStride<true, STRIDE>(dst, node, words, count, row_store_row_length);
                else
                    gatherNullableFixedStride<false, STRIDE>(dst, node, words, count, row_store_row_length);
            });
        return;
    }
    gatherFixedDispatch<false>(
        dst.getNullMapColumn(), node.data_by_block.data(), 1, row_store_row_length, words, words + count, count, &null_map_default);
    gatherNodeRows(dst.getNestedColumn(), nested, words, count, row_store_row_length);
}

/// The characters of `gatherStringRows`, one copy per run of consecutive rows of one block. `row_no`
/// is in the low bits of the encoding, so the next row of one block is exactly `word + 1`. A scattered
/// selection degrades to runs of one for one compare per row. Only one key's rows ever form a run,
/// and only if the build side stored them next to each other.
void gatherStringChars(
    UInt8 * out_chars, const UInt8 * chars_end, const UInt64 * words, size_t count,
    const void * const * offsets_by_block, const void * const * chars_by_block)
{
    const UInt64 * run_offsets = nullptr; /// non-null while a run is open
    const UInt8 * run_chars = nullptr;
    size_t run_first_row = 0;
    size_t run_last_row = 0;
    UInt64 expected_word = no_open_run;

    /// A run of one row is usually a short value. Both chars arrays are padded, so it can take the
    /// copy that reads and writes up to 15 bytes past the end.
    auto flush_run = [&]
    {
        const UInt64 from = run_offsets[static_cast<ssize_t>(run_first_row) - 1];
        const UInt64 bytes = run_offsets[run_last_row] - from;
        if (run_first_row == run_last_row)
            memcpySmallAllowReadWriteOverflow15(out_chars, run_chars + from, bytes);
        else if (bytes)
            memcpy(out_chars, run_chars + from, bytes);
        out_chars += bytes;
    };

    for (size_t i = 0; i < count; ++i)
    {
        if (i + look_ahead < count)
        {
            const UInt64 ahead = words[i + look_ahead];
            if (ahead)
            {
                const UInt32 ahead_block = refWordBlockNo(ahead);
                const UInt64 * ahead_offsets = static_cast<const UInt64 *>(offsets_by_block[ahead_block]);
                __builtin_prefetch(
                    static_cast<const UInt8 *>(chars_by_block[ahead_block]) + ahead_offsets[static_cast<ssize_t>(refWordRowNo(ahead)) - 1]);
            }
        }
        const UInt64 word = words[i];

        if (word == expected_word)
        {
            ++run_last_row;
            ++expected_word;
            continue;
        }
        if (run_offsets)
            flush_run();
        /// A carry into `block_no` would span two blocks. `setRange` rejects a range leaving
        /// its block, and no block holds 2^32 rows, so it cannot happen.
        expected_word = word + 1;
        if (!word)
        {
            /// An unmatched row is the empty string, and pass 1 already left its offset in place.
            run_offsets = nullptr;
            continue;
        }
        const UInt32 block_no = refWordBlockNo(word);
        run_offsets = static_cast<const UInt64 *>(offsets_by_block[block_no]);
        run_chars = static_cast<const UInt8 *>(chars_by_block[block_no]);
        run_first_row = refWordRowNo(word);
        run_last_row = run_first_row;
    }

    if (run_offsets)
        flush_run();
    chassert(out_chars == chars_end);
}

void gatherStringRows(ColumnString & dst, const GatherNode & node, const UInt64 * words, size_t count)
{
    const void * const * offsets_by_block = node.data_by_block.data();
    const void * const * chars_by_block = node.aux_by_block.data();

    ColumnString::Offsets & dst_offsets = dst.getOffsets();
    ColumnString::Chars & dst_chars = dst.getChars();
    const size_t old_rows = dst_offsets.size();
    dst_offsets.resize(old_rows + count);
    UInt64 * out_offsets = dst_offsets.data() + old_rows;
    /// `offsets[-1]` is the zeroed left padding, the usual "offset before the first row" idiom.
    UInt64 cursor = dst_offsets[static_cast<ssize_t>(old_rows) - 1];
    chassert(cursor == dst_chars.size());

    /// Pass 1: row lengths become destination offsets; a zero word is an empty string.
    for (size_t i = 0; i < count; ++i)
    {
        if (i + look_ahead < count)
        {
            const UInt64 ahead = words[i + look_ahead];
            if (ahead)
                __builtin_prefetch(static_cast<const UInt64 *>(offsets_by_block[refWordBlockNo(ahead)]) + refWordRowNo(ahead));
        }
        const UInt64 word = words[i];
        if (word)
        {
            const UInt64 * offsets = static_cast<const UInt64 *>(offsets_by_block[refWordBlockNo(word)]);
            const size_t row = refWordRowNo(word);
            cursor += offsets[row] - offsets[static_cast<ssize_t>(row) - 1];
        }
        out_offsets[i] = cursor;
    }

    /// The offsets are cache-resident from pass 1, so the lead prefetch targets the characters.
    const size_t old_chars = dst_chars.size();
    dst_chars.resize(cursor);
    UInt8 * const out_chars = dst_chars.data() + old_chars;
    UInt8 * const out_chars_end = dst_chars.data() + dst_chars.size();
    gatherStringChars(out_chars, out_chars_end, words, count, offsets_by_block, chars_by_block);
}

/// A row store string column is gathered in two steps per batch: the 16-byte refs are copied out, then the chars.
/// The chars are reserved once for every value at the largest inline length. A block that needs more stops
/// copying, keeps the refs of its remaining rows, and copies at the end.
struct RowStoreStringRefs
{
    ColumnString * strings = nullptr;
    IColumn * null_map = nullptr;
    const GatherNode * null_node = nullptr;
    const GatherNode * value_node = nullptr;
    size_t row_length = 0;
    PaddedPODArray<UnhashedPackedStringRef> values;
    UInt64 cursor = 0;
    size_t staged_rows = 0;
    size_t total_rows = 0;
    /// Set when the chars ran out: from then on the refs are kept in `tail`, and copied from `prefix_chars` at the end.
    bool overflowed = false;
    size_t prefix_chars = 0;
    PaddedPODArray<UnhashedPackedStringRef> tail;
};

RowStoreStringRefs initRowStoreStringRefs(IColumn & column, const GatherNode & node, size_t rows, size_t batch_rows, size_t row_length)
{
    RowStoreStringRefs refs;
    refs.value_node = node.kind == GatherNode::Kind::Nullable ? &node.children.front() : &node;
    chassert(refs.value_node->kind == GatherNode::Kind::String);
    refs.row_length = row_length;
    if (node.kind == GatherNode::Kind::Nullable)
    {
        auto & nullable_column = assert_cast<ColumnNullable &>(column);
        refs.null_map = &nullable_column.getNullMapColumn();
        refs.null_node = &node;
        refs.strings = &assert_cast<ColumnString &>(nullable_column.getNestedColumn());
    }
    else
        refs.strings = &assert_cast<ColumnString &>(column);

    refs.values.resize(std::min(rows, batch_rows));
    refs.total_rows = rows;
    refs.cursor = refs.strings->getChars().size();
    refs.strings->getChars().reserve_exact(refs.cursor + rows * UnhashedPackedStringRef::MAX_SMALL_LEN);
    return refs;
}

void gatherColumnStringOffsetsAndRefs(RowStoreStringRefs & refs, const UInt64 * words, size_t count)
{
    if (refs.null_map)
        gatherFixedDispatch<false>(
            *refs.null_map, refs.null_node->data_by_block.data(), 1, refs.row_length, words, words + count, count, &null_map_default);

    const void * const * values_by_block = refs.value_node->data_by_block.data();
    auto value_at = [&](UInt64 word)
    {
        return static_cast<const char *>(values_by_block[refWordBlockNo(word)]) + static_cast<size_t>(refWordRowNo(word)) * refs.row_length;
    };

    ColumnString::Offsets & offsets = refs.strings->getOffsets();
    const size_t old_rows = offsets.size();
    offsets.resize(old_rows + count);
    UnhashedPackedStringRef * batch_values = refs.values.data() + refs.staged_rows;
    UInt64 * batch_offsets = offsets.data() + old_rows;
    UInt64 batch_cursor = refs.cursor;
    for (size_t i = 0; i < count; ++i)
    {
        if (i + look_ahead < count)
        {
            const UInt64 ahead = words[i + look_ahead];
            if (ahead)
                __builtin_prefetch(value_at(ahead));
        }
        const UInt64 word = words[i];
        if (word)
        {
            batch_values[i] = unalignedLoad<UnhashedPackedStringRef>(value_at(word));
            batch_cursor += batch_values[i].size();
        }
        else
            batch_values[i] = {}; /// An unmatched row is the empty string.
        batch_offsets[i] = batch_cursor;
    }
    refs.cursor = batch_cursor;
    refs.staged_rows += count;
}

void gatherColumnStringChars(RowStoreStringRefs & refs, size_t rows_before)
{
    ColumnString::Chars & chars = refs.strings->getChars();
    const size_t old_chars = chars.size();
    const size_t batch_rows = refs.staged_rows;
    refs.staged_rows = 0;
    if (!refs.overflowed && refs.cursor > chars.capacity())
    {
        refs.overflowed = true;
        refs.prefix_chars = old_chars;
        refs.tail.reserve_exact(refs.total_rows - rows_before);
    }
    if (refs.overflowed)
    {
        refs.tail.insert(refs.values.begin(), refs.values.begin() + batch_rows);
        return;
    }
    if (refs.cursor == old_chars)
        return;
    chars.resize(refs.cursor);
    UInt8 * out_chars = chars.data() + old_chars;
    for (size_t i = 0; i < batch_rows; ++i)
        out_chars = refs.values[i].copyTo(out_chars);
    chassert(out_chars == chars.data() + chars.size());
}

/// After the last batch: an overflowed column is resized once to its exact size.
void finishColumnStringChars(RowStoreStringRefs & refs)
{
    ColumnString::Chars & chars = refs.strings->getChars();
    if (refs.overflowed)
    {
        chars.resize_exact(refs.cursor);
        UInt8 * out_chars = chars.data() + refs.prefix_chars;
        for (const auto & value : refs.tail)
            out_chars = value.copyTo(out_chars);
        chassert(out_chars == chars.data() + chars.size());
    }
    else if (chars.capacity() > chars.size())
        chars.shrink_to_fit();
}

void gatherArrayRows(ColumnArray & dst, const GatherNode & node, const UInt64 * words, size_t count)
{
    const void * const * offsets_by_block = node.data_by_block.data();

    ColumnArray::Offsets & dst_offsets = dst.getOffsets();
    const size_t old_rows = dst_offsets.size();
    dst_offsets.resize(old_rows + count);
    UInt64 * out_offsets = dst_offsets.data() + old_rows;
    UInt64 cursor = dst_offsets[static_cast<ssize_t>(old_rows) - 1];

    GatherRanges child_ranges;
    child_ranges.reserve(count);
    size_t child_rows = 0;
    for (size_t i = 0; i < count; ++i)
    {
        if (i + look_ahead < count)
        {
            const UInt64 ahead = words[i + look_ahead];
            if (ahead)
                __builtin_prefetch(static_cast<const UInt64 *>(offsets_by_block[refWordBlockNo(ahead)]) + refWordRowNo(ahead));
        }
        const UInt64 word = words[i];
        if (word)
        {
            const UInt32 block_no = refWordBlockNo(word);
            const size_t row = refWordRowNo(word);
            const UInt64 * offsets = static_cast<const UInt64 *>(offsets_by_block[block_no]);
            const UInt64 from = offsets[static_cast<ssize_t>(row) - 1];
            const UInt64 length = offsets[row] - from;
            cursor += length;
            child_rows += length;
            if (length)
                appendGatherRange(child_ranges, block_no, from, length);
        }
        out_offsets[i] = cursor;
    }

    gatherNodeRanges(dst.getData(), node.children[0], child_ranges, child_rows);
}

void gatherTupleRows(ColumnTuple & dst, const GatherNode & node, const UInt64 * words, size_t count, std::optional<size_t> row_store_row_length)
{
    for (size_t i = 0; i < node.children.size(); ++i)
        gatherNodeRows(dst.getColumn(i), node.children[i], words, count, row_store_row_length);
}

void gatherVariantRows(ColumnVariant & dst, const GatherNode & node, const UInt64 * words, size_t count)
{
    const size_t num_variants = node.children.size();
    const void * const * discriminators_by_block = node.data_by_block.data();
    const void * const * offsets_by_block = node.aux_by_block.data();

    /// Local discriminator orders may differ between stored blocks, hence the per-block remap.
    std::array<ColumnVariant::Discriminator, ColumnVariant::NULL_DISCRIMINATOR> dst_local_by_global{};
    for (size_t g = 0; g < num_variants; ++g)
        dst_local_by_global[g] = dst.localDiscriminatorByGlobal(static_cast<ColumnVariant::Discriminator>(g));

    auto & dst_discriminators = dst.getLocalDiscriminators();
    auto & dst_offsets = dst.getOffsets();
    dst_discriminators.reserve(dst_discriminators.size() + count);
    dst_offsets.reserve(dst_offsets.size() + count);

    /// The rows of one global variant are collected as (block, in-variant row) words and gathered
    /// per child in a second step. The children read them like any other flat words.
    std::vector<PaddedPODArray<UInt64>> child_words(num_variants);
    std::vector<UInt64> child_sizes(num_variants);
    for (size_t g = 0; g < num_variants; ++g)
        child_sizes[g] = dst.getVariantByGlobalDiscriminator(g).size();

    /// Hoisted, because the hardened `std::vector` indexing re-checks bounds on every row.
    const UInt8 * local_to_global = node.local_to_global_by_block.data();
    PaddedPODArray<UInt64> * child_words_by_global = child_words.data();
    UInt64 * child_sizes_by_global = child_sizes.data();

    for (size_t i = 0; i < count; ++i)
    {
        if (i + look_ahead < count)
        {
            const UInt64 ahead = words[i + look_ahead];
            if (ahead)
            {
                const UInt32 ahead_block = refWordBlockNo(ahead);
                __builtin_prefetch(static_cast<const UInt8 *>(discriminators_by_block[ahead_block]) + refWordRowNo(ahead));
                __builtin_prefetch(static_cast<const UInt64 *>(offsets_by_block[ahead_block]) + refWordRowNo(ahead));
            }
        }
        const UInt64 word = words[i];
        ColumnVariant::Discriminator local = ColumnVariant::NULL_DISCRIMINATOR;
        UInt32 block_no = 0;
        size_t row = 0;
        if (word)
        {
            block_no = refWordBlockNo(word);
            row = refWordRowNo(word);
            local = static_cast<const UInt8 *>(discriminators_by_block[block_no])[row];
        }
        if (local == ColumnVariant::NULL_DISCRIMINATOR)
        {
            /// `ColumnVariant::insertDefault`: a NULL row with a zero offset.
            dst_discriminators.push_back(ColumnVariant::NULL_DISCRIMINATOR);
            dst_offsets.push_back(0);
            continue;
        }
        const UInt8 global = local_to_global[block_no * num_variants + local];
        const UInt64 value_row = static_cast<const UInt64 *>(offsets_by_block[block_no])[row];
        dst_discriminators.push_back(dst_local_by_global[global]);
        dst_offsets.push_back(child_sizes_by_global[global]);
        ++child_sizes_by_global[global];
        child_words_by_global[global].push_back(RowRef(block_no, value_row).encode());
    }

    for (size_t g = 0; g < num_variants; ++g)
        if (!child_words[g].empty())
            gatherNodeRows(dst.getVariantByGlobalDiscriminator(g), node.children[g], child_words[g].data(), child_words[g].size());
}

/// One `insertRangeFrom` per run of consecutive source rows in one block, instead of one
/// `insertFrom` per row. A key whose rows were stored contiguously forms one run; a scattered build
/// degrades to runs of one for the cost of one comparison per ref.
void gatherRowsByRuns(IColumn & dst, const GatherNode & node, const UInt64 * words, size_t count)
{
    /// This kernel appends run by run rather than sizing the destination up front.
    dst.reserve(dst.size() + count);

    const void * const * sources = node.data_by_block.data();
    UInt32 run_block = 0;
    size_t run_begin = 0;
    size_t run_length = 0;

    auto flush_run = [&]
    {
        if (run_length)
            copyRows(dst, *static_cast<const IColumn *>(sources[run_block]), run_begin, run_length);
        run_length = 0;
    };

    for (size_t i = 0; i < count; ++i)
    {
        const UInt64 word = words[i];
        if (!word)
        {
            flush_run();
            insertRowsDefault(dst, node);
            continue;
        }
        const UInt32 block_no = refWordBlockNo(word);
        const size_t row = refWordRowNo(word);
        if (run_length && block_no == run_block && row == run_begin + run_length)
        {
            ++run_length;
        }
        else
        {
            flush_run();
            run_block = block_no;
            run_begin = row;
            run_length = 1;
        }
    }
    flush_run();
}

void gatherNullableRanges(ColumnNullable & dst, const GatherNode & node, const GatherRanges & ranges, size_t total_rows)
{
    gatherRawRanges(dst.getNullMapColumn(), node.data_by_block.data(), 1, ranges, total_rows, &null_map_default);
    gatherNodeRanges(dst.getNestedColumn(), node.children[0], ranges, total_rows);
}

void gatherStringRanges(ColumnString & dst, const GatherNode & node, const GatherRanges & ranges, size_t total_rows)
{
    ColumnString::Offsets & dst_offsets = dst.getOffsets();
    ColumnString::Chars & dst_chars = dst.getChars();
    const size_t old_rows = dst_offsets.size();
    dst_offsets.resize(old_rows + total_rows);
    UInt64 * out_offsets = dst_offsets.data() + old_rows;
    UInt64 cursor = dst_offsets[static_cast<ssize_t>(old_rows) - 1];
    chassert(cursor == dst_chars.size());

    /// Pass 1: per-row destination offsets. An unmatched row is the empty string.
    for (const GatherRange & range : ranges)
    {
        if (range.isDefault())
        {
            for (UInt64 i = 0; i < range.length; ++i)
            {
                *out_offsets = cursor;
                ++out_offsets;
            }
            continue;
        }
        cursor += rebaseOffsets(static_cast<const UInt64 *>(node.data_by_block[range.block_no]), range, out_offsets, cursor).length;
    }
    chassert(out_offsets == dst_offsets.data() + dst_offsets.size());

    const size_t old_chars = dst_chars.size();
    dst_chars.resize(cursor);
    UInt8 * out_chars = dst_chars.data() + old_chars;
    for (const GatherRange & range : ranges)
    {
        if (range.isDefault())
            continue;
        const UInt64 * offsets = static_cast<const UInt64 *>(node.data_by_block[range.block_no]);
        const UInt64 from = offsets[static_cast<ssize_t>(range.begin) - 1];
        const UInt64 bytes = offsets[range.begin + range.length - 1] - from;
        if (bytes)
            memcpy(out_chars, static_cast<const UInt8 *>(node.aux_by_block[range.block_no]) + from, bytes);
        out_chars += bytes;
    }
    chassert(out_chars == dst_chars.data() + dst_chars.size());
}

void gatherArrayRanges(ColumnArray & dst, const GatherNode & node, const GatherRanges & ranges, size_t total_rows)
{
    ColumnArray::Offsets & dst_offsets = dst.getOffsets();
    const size_t old_rows = dst_offsets.size();
    dst_offsets.resize(old_rows + total_rows);
    UInt64 * out_offsets = dst_offsets.data() + old_rows;
    UInt64 cursor = dst_offsets[static_cast<ssize_t>(old_rows) - 1];

    GatherRanges child_ranges;
    child_ranges.reserve(ranges.size());
    size_t child_rows = 0;
    for (const GatherRange & range : ranges)
    {
        if (range.isDefault())
        {
            for (UInt64 i = 0; i < range.length; ++i)
            {
                *out_offsets = cursor;
                ++out_offsets;
            }
            continue;
        }
        const GatherRange nested
            = rebaseOffsets(static_cast<const UInt64 *>(node.data_by_block[range.block_no]), range, out_offsets, cursor);
        cursor += nested.length;
        child_rows += nested.length;
        if (nested.length)
            appendGatherRange(child_ranges, nested.block_no, nested.begin, nested.length);
    }
    chassert(out_offsets == dst_offsets.data() + dst_offsets.size());

    gatherNodeRanges(dst.getData(), node.children[0], child_ranges, child_rows);
}

void gatherTupleRanges(ColumnTuple & dst, const GatherNode & node, const GatherRanges & ranges, size_t total_rows)
{
    for (size_t i = 0; i < node.children.size(); ++i)
        gatherNodeRanges(dst.getColumn(i), node.children[i], ranges, total_rows);
}

void gatherVariantRanges(ColumnVariant & dst, const GatherNode & node, const GatherRanges & ranges, size_t total_rows)
{
    /// A variant dispatches per row anyway, so expanding the ranges to flat words loses nothing.
    PaddedPODArray<UInt64> words;
    words.resize(total_rows);
    UInt64 * out = words.data();
    for (const GatherRange & range : ranges)
    {
        if (range.isDefault())
            for (UInt64 i = 0; i < range.length; ++i)
            {
                *out = 0;
                ++out;
            }
        else
            for (UInt64 row = range.begin; row < range.begin + range.length; ++row)
            {
                *out = RowRef(range.block_no, row).encode();
                ++out;
            }
    }
    chassert(out == words.data() + total_rows);
    gatherVariantRows(dst, node, words.data(), total_rows);
}

void gatherRowsByRanges(IColumn & dst, const GatherNode & node, const GatherRanges & ranges, size_t total_rows)
{
    dst.reserve(dst.size() + total_rows);

    for (const GatherRange & range : ranges)
    {
        if (range.isDefault())
            for (UInt64 i = 0; i < range.length; ++i)
                insertRowsDefault(dst, node);
        else
            copyRows(dst, *static_cast<const IColumn *>(node.data_by_block[range.block_no]), range.begin, range.length);
    }
}

void gatherNodeRows(IColumn & dst, const GatherNode & node, const UInt64 * words, size_t count, std::optional<size_t> row_store_row_length)
{
    using enum GatherNode::Kind;
    switch (node.kind)
    {
        case Fixed:
            gatherFixedDispatch<false>(
                dst, node.data_by_block.data(), node.stride, row_store_row_length, words, words + count, count,
                node.default_pattern.data());
            break;
        case Nullable: gatherNullableRows(assert_cast<ColumnNullable &>(dst), node, words, count, row_store_row_length); break;
        case String: gatherStringRows(assert_cast<ColumnString &>(dst), node, words, count); break;
        case Array: gatherArrayRows(assert_cast<ColumnArray &>(dst), node, words, count); break;
        case Tuple: gatherTupleRows(assert_cast<ColumnTuple &>(dst), node, words, count, row_store_row_length); break;
        case Variant: gatherVariantRows(assert_cast<ColumnVariant &>(dst), node, words, count); break;
        case Map: gatherNodeRows(assert_cast<ColumnMap &>(dst).getNestedColumn(), node.children[0], words, count); break;
        case LowCardinality: gatherLowCardinalityRows(assert_cast<ColumnLowCardinality &>(dst), node, words, count); break;
        case Rows: gatherRowsByRuns(dst, node, words, count); break;
    }
}

void gatherNodeRanges(IColumn & dst, const GatherNode & node, const GatherRanges & ranges, size_t total_rows)
{
    using enum GatherNode::Kind;
    switch (node.kind)
    {
        case Fixed:
            gatherRawRanges(dst, node.data_by_block.data(), node.stride, ranges, total_rows, node.default_pattern.data());
            break;
        case Nullable: gatherNullableRanges(assert_cast<ColumnNullable &>(dst), node, ranges, total_rows); break;
        case String: gatherStringRanges(assert_cast<ColumnString &>(dst), node, ranges, total_rows); break;
        case Array: gatherArrayRanges(assert_cast<ColumnArray &>(dst), node, ranges, total_rows); break;
        case Tuple: gatherTupleRanges(assert_cast<ColumnTuple &>(dst), node, ranges, total_rows); break;
        case Variant: gatherVariantRanges(assert_cast<ColumnVariant &>(dst), node, ranges, total_rows); break;
        case Map:
            gatherNodeRanges(assert_cast<ColumnMap &>(dst).getNestedColumn(), node.children[0], ranges, total_rows);
            break;
        case LowCardinality: gatherLowCardinalityRanges(assert_cast<ColumnLowCardinality &>(dst), node, ranges, total_rows); break;
        case Rows: gatherRowsByRanges(dst, node, ranges, total_rows); break;
    }
}

/// `ColumnConst` and `ColumnSparse` are normalized away at the build boundary, so getting here means
/// the plan disagrees with the stored data - not that a slower path is wanted.
[[noreturn]] void throwNoGatherKernel(const IDataType & type, const IColumn & column, std::string_view reason)
{
    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "Join emit cannot read a right column of type {} stored as {}: {}",
        type.getName(),
        column.getFamilyName(),
        reason);
}

/// The emitted type has to be the same shape as the stored column at every level.
[[noreturn]] void throwTypeDisagrees(const IDataType & type, const IColumn & column)
{
    throwNoGatherKernel(type, column, "the emitted type and the stored column are different shapes");
}

/// The `stride` bytes an unmatched row of a fixed-width column writes. Held as data rather than
/// derived, because a fixed-width default is not always bitwise zero - an `Enum`'s is its first value.
/// `type` is null below a `Nullable`, where `insertDefault` fills the nested planes from the nested
/// *column*'s default instead; the two differ for an `Enum`, and `assumeNotNull` sees it.
std::vector<char> fixedDefaultPattern(const IColumn & column, const IDataType * type)
{
    MutableColumnPtr default_row = column.cloneEmpty();
    if (type)
        type->insertDefaultInto(*default_row);
    else
        default_row->insertDefault();
    const std::string_view default_bytes = default_row->getRawData();
    return {default_bytes.begin(), default_bytes.end()};
}

/// The declared types of the columns `ColumnPlanes::children` holds for a column of `type`.
DataTypes childTypes(ColumnPlanes::Shape shape, const IDataType & type)
{
    using enum ColumnPlanes::Shape;
    switch (shape)
    {
        case Nullable: return {assert_cast<const DataTypeNullable &>(type).getNestedType()};
        case Array: return {assert_cast<const DataTypeArray &>(type).getNestedType()};
        case Map: return {assert_cast<const DataTypeMap &>(type).getNestedType()};
        case LowCardinality: return {removeNullable(assert_cast<const DataTypeLowCardinality &>(type).getDictionaryType())};
        case Tuple: return assert_cast<const DataTypeTuple &>(type).getElements();
        case Variant: return assert_cast<const DataTypeVariant &>(type).getVariants();
        case Fixed:
        case String:
        case Rows: return {};
    }
}

void gatherColumn(
    IColumn & dst, const GatherColumn & src, const RefWordSelection & selection, EmitScratch & scratch,
    std::optional<size_t> row_store_row_length = std::nullopt)
{
    chassert(src.node);
    const GatherNode & node = *src.node;

    /// Keeping a sorted build side's runs as runs is the whole point of having reranged it. A
    /// replicated source is the exception: `row' = indexes[row]` breaks any run.
    if (selection.shape == RefWordShape::Ranges && !src.remap_by_block)
    {
        chassert(!row_store_row_length);
        gatherNodeRanges(dst, node, rangesOf(selection, scratch), selection.rows);
    }

    /// The dominant case - fixed width, no replicated block - reads the flat and list shapes as
    /// they are. Every other kernel needs the one word per row that `flatWords` produces.
    else if (node.kind == GatherNode::Kind::Fixed && !src.remap_by_block)
    {
        if (selection.shape == RefWordShape::Flat)
            gatherFixedDispatch<false>(
                dst, node.data_by_block.data(), node.stride, row_store_row_length, selection.begin, selection.end, selection.rows,
                node.default_pattern.data());
        else
            gatherFixedDispatch<true>(
                dst, node.data_by_block.data(), node.stride, row_store_row_length, selection.begin, selection.end, selection.rows,
                node.default_pattern.data());
    }
    else
    {
        gatherNodeRows(dst, node, flatWords(selection, src.remap_by_block, scratch), selection.rows, row_store_row_length);
    }
}
}

void resolveGatherNode(
    GatherNode & node,
    const DataTypePtr & type,
    const IColumn & column,
    size_t block_no,
    size_t num_blocks,
    bool default_from_type)
{
    using enum GatherNode::Kind;

    const bool first = !node.column_type;
    if (first)
    {
        /// The emit writes into the type's own column class, so the stored class has to be it.
        const MutableColumnPtr emit_column = type->createColumn();
        const IColumn & emit_column_ref = *emit_column;
        if (!typeidEquals(typeid(emit_column_ref), typeid(column)))
            throwTypeDisagrees(*type, column);
        node.column_type = &typeid(column);
    }
    else if (typeid(column) != *node.column_type)
        throwNoGatherKernel(*type, column, "the stored blocks hold it as different column classes");

    const ColumnPlanes planes = column.getPlanes();
    const DataTypes child_types = childTypes(planes.shape, *type);
    if (child_types.size() != planes.children.size())
        throwTypeDisagrees(*type, column);

    if (first)
    {
        node.kind = planes.shape;
        node.stride = planes.stride;
        node.children.resize(planes.children.size());
        node.data_by_block.resize(num_blocks);
        switch (planes.shape)
        {
            case Fixed:
                node.default_pattern = fixedDefaultPattern(column, default_from_type ? type.get() : nullptr);
                chassert(node.default_pattern.size() == node.stride);
                break;
            case String: node.aux_by_block.resize(num_blocks); break;
            case Variant:
                if (planes.children.empty() || planes.children.size() > ColumnVariant::MAX_NESTED_COLUMNS)
                    throwNoGatherKernel(*type, column, "the local discriminator does not fit beside the NULL one");
                node.aux_by_block.resize(num_blocks);
                node.local_to_global_by_block.resize(num_blocks * planes.children.size());
                break;
            case Rows: node.type = default_from_type ? type : nullptr; break;
            case LowCardinality:
                node.aux_by_block.resize(num_blocks);
                node.index_width_by_block.resize(num_blocks);
                node.shared_dictionary_by_block.resize(num_blocks);
                node.dictionary_id_by_block.resize(num_blocks);
                node.nullable_dictionary = assert_cast<const DataTypeLowCardinality &>(*type).getDictionaryType()->isNullable();
                break;
            case Nullable:
            case Array:
            case Tuple:
            case Map: break;
        }
    }
    else if ((planes.shape != LowCardinality && planes.stride != node.stride) || planes.children.size() != node.children.size())
        throwNoGatherKernel(*type, column, "the stored blocks hold it at different widths");

    node.data_by_block[block_no] = planes.data;
    if (!node.aux_by_block.empty())
        node.aux_by_block[block_no] = planes.aux;
    if (planes.shape == LowCardinality)
    {
        if (static_cast<const IColumnUnique *>(planes.aux)->nestedColumnIsNullable() != node.nullable_dictionary)
            throwTypeDisagrees(*type, column);
        node.index_width_by_block[block_no] = static_cast<UInt8>(planes.stride);
        node.shared_dictionary_by_block[block_no] = assert_cast<const ColumnLowCardinality &>(column).isSharedDictionary();
        node.dictionary_id_by_block[block_no] = node.dictionary_ids.try_emplace(planes.aux, static_cast<UInt32>(block_no)).first->second;
    }
    if (planes.shape == Variant)
    {
        /// A ref word's row field is 32 bits, and below an `Array` it names an element index, which
        /// `addBlockToJoin`'s per-block row limit does not cover. This is that limit in elements.
        if (column.size() > std::numeric_limits<UInt32>::max())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Too many Variant elements in right table block for HashJoin: {}", column.size());
        std::ranges::copy(planes.local_to_global, node.local_to_global_by_block.begin() + block_no * planes.children.size());
    }

    /// `ColumnNullable::insertDefault` leaves the nested planes at the nested *column*'s default, not
    /// the type's. They differ for an `Enum`, and `assumeNotNull` sees it. An array's or a variant's
    /// unmatched row has no nested rows at all. Only a tuple's elements keep writing the type's default.
    for (size_t i = 0; i < planes.children.size(); ++i)
        resolveGatherNode(
            node.children[i], child_types[i], *planes.children[i], block_no, num_blocks, default_from_type && planes.shape == Tuple);
}

void resolveRowStoreGatherNode(
    GatherNode & node,
    const DataTypePtr & type,
    const RowDataStore & row_store,
    const RowDataStore::FieldLayout & field,
    size_t block_no,
    size_t num_blocks,
    bool default_from_type)
{
    using enum GatherNode::Kind;
    using FieldShape = RowDataStore::FieldPlanes::Shape;

    const RowDataStore::FieldPlanes planes = row_store.getPlanes(field);

    GatherNode * value_node = &node;
    DataTypePtr value_type = type;
    bool value_default_from_type = default_from_type;
    if (planes.null_map.has_value())
    {
        if (!node.column_type)
        {
            const MutableColumnPtr emit_column = type->createColumn();
            const IColumn & emit_column_ref = *emit_column;
            if (!typeid_cast<const ColumnNullable *>(&emit_column_ref))
                throwTypeDisagrees(*type, emit_column_ref);

            node.column_type = &typeid(emit_column_ref);
            node.kind = Nullable;
            node.children.resize(1);
            node.data_by_block.resize(num_blocks);
        }
        node.data_by_block[block_no] = *planes.null_map;

        value_node = &node.children.front();
        value_type = removeNullable(type);
        value_default_from_type = false;
    }

    const bool first = !value_node->column_type;
    if (first)
    {
        const MutableColumnPtr emit_column = value_type->createColumn();
        const IColumn & emit_column_ref = *emit_column;
        if (typeid_cast<const ColumnNullable *>(&emit_column_ref))
            throwTypeDisagrees(*value_type, emit_column_ref);

        switch (planes.shape)
        {
            case FieldShape::Fixed:
                if (!emit_column_ref.isFixedAndContiguous() || emit_column_ref.sizeOfValueIfFixed() != planes.stride)
                    throwNoGatherKernel(*value_type, emit_column_ref, "the row store holds it at another width");
                value_node->kind = Fixed;
                value_node->default_pattern = fixedDefaultPattern(emit_column_ref, value_default_from_type ? value_type.get() : nullptr);
                chassert(value_node->default_pattern.size() == planes.stride);
                break;
            case FieldShape::String:
                if (!typeid_cast<const ColumnString *>(&emit_column_ref) || planes.stride != sizeof(UnhashedPackedStringRef))
                    throwNoGatherKernel(*value_type, emit_column_ref, "the row store holds it as an `UnhashedPackedStringRef`");
                value_node->kind = String;
                break;
            case FieldShape::Tuple:
            {
                const auto * emit_tuple = typeid_cast<const ColumnTuple *>(&emit_column_ref);
                if (!emit_tuple || emit_tuple->tupleSize() != planes.children.size())
                    throwTypeDisagrees(*value_type, emit_column_ref);
                value_node->kind = Tuple;
                break;
            }
        }

        value_node->column_type = &typeid(emit_column_ref);
        value_node->stride = planes.stride;
        value_node->children.resize(planes.children.size());
        value_node->data_by_block.resize(num_blocks);
    }
    else if (value_node->stride != planes.stride || value_node->children.size() != planes.children.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Join emit cannot read a right column of type {} from the row store: the stored blocks lay it out differently",
            type->getName());

    value_node->data_by_block[block_no] = planes.data;

    const DataTypes child_types = childTypes(value_node->kind, *value_type);
    for (size_t i = 0; i < planes.children.size(); ++i)
        resolveRowStoreGatherNode(value_node->children[i], child_types[i], row_store, *planes.children[i], block_no, num_blocks, value_default_from_type);
}

void gatherJoinOutputColumns(
    MutableColumns & columns,
    std::span<const GatherColumn> gather,
    const RefWordSelection & selection,
    std::optional<size_t> row_store_row_length)
{
    chassert(columns.size() == gather.size());

    /// A join of an empty block reaches here with nothing recorded and nothing to append.
    if (selection.begin == selection.end)
        return;

    EmitScratch scratch;
    for (size_t dst_idx = 0; dst_idx < gather.size(); ++dst_idx)
    {
        if (!gather[dst_idx].node || gather[dst_idx].in_row_store)
            continue;

        gatherColumn(*columns[dst_idx], gather[dst_idx], selection, scratch);
    }

    if (!row_store_row_length.has_value())
        return;

    const size_t batch_rows = rowStoreBatchSize(*row_store_row_length);

    /// The column-major pass above expands the whole selection for any column that is not plain
    /// fixed width, so reuse its array when it is there and expand a batch at a time when it is not.
    const bool flatten_per_batch = selection.shape != RefWordShape::Flat && !scratch.flat_ready;
    if (flatten_per_batch)
        scratch.flat.resize(std::min(batch_rows, selection.rows));

    const UInt64 * flat = flatten_per_batch ? nullptr : flatWords(selection, /*remap_by_block=*/ nullptr, scratch);

    auto is_string_node = [](const GatherNode & node)
    {
        const GatherNode & value_node = node.kind == GatherNode::Kind::Nullable ? node.children.front() : node;
        return value_node.kind == GatherNode::Kind::String;
    };

    std::vector<std::optional<RowStoreStringRefs>> string_refs(gather.size());

    FlatWordCursor cursor{selection, scratch.flat.data()};
    for (size_t batch_begin = 0; batch_begin < selection.rows; batch_begin += batch_rows)
    {
        const size_t rows = std::min(batch_rows, selection.rows - batch_begin);
        const UInt64 * words = flatten_per_batch ? cursor.next(rows) : flat + batch_begin;
        const RefWordSelection batch{
            .begin = words, .end = words + rows, .rows = rows, .shape = RefWordShape::Flat};

        EmitScratch batch_scratch;
        for (size_t dst_idx = 0; dst_idx < gather.size(); ++dst_idx)
        {
            if (!gather[dst_idx].in_row_store)
                continue;
            /// Sized once for the whole selection, as every batch appends to the same column.
            if (batch_begin == 0)
            {
                columns[dst_idx]->reserve(columns[dst_idx]->size() + selection.rows);
                if (is_string_node(*gather[dst_idx].node))
                    string_refs[dst_idx] = initRowStoreStringRefs(
                        *columns[dst_idx], *gather[dst_idx].node, selection.rows, batch_rows, *row_store_row_length);
            }

            if (string_refs[dst_idx])
            {
                gatherColumnStringOffsetsAndRefs(*string_refs[dst_idx], words, rows);
                gatherColumnStringChars(*string_refs[dst_idx], batch_begin);
            }
            else
                gatherColumn(*columns[dst_idx], gather[dst_idx], batch, batch_scratch, row_store_row_length);
        }
    }

    for (auto & refs : string_refs)
        if (refs)
        {
            finishColumnStringChars(*refs);
            refs.reset();
        }
}

}
