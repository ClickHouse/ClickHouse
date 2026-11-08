#pragma once

#include <Columns/IColumn.h>
#include <base/types.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>

#include <span>
#include <utility>

/// Typed kernels that split a column into exact-capacity pieces by per-row piece ID (`UInt16` or `UInt64`).

namespace DB::ColumnsScatter
{

/// True if `column` has a typed single-source `scatter` kernel: `ColumnVector`, `ColumnDecimal`, `ColumnFixedString`,
/// `ColumnString`, and `ColumnNullable` or `ColumnArray` over a supported column. `ColumnTuple` is supported when nested
/// inside `ColumnNullable` or `ColumnArray` and all its elements are supported; wrapped columns (`Const`, `Sparse`,
/// `Replicated`) are rejected.
bool hasKernel(const IColumn & column);

/// Splits `column` like `IColumn::scatterWithCounts`: row `i` goes to piece `selector[i]`, where `counts[k]` is the
/// number of rows with `selector[i] == k`. Requires `hasKernel(column)`.
template <typename Id>
VectorWithMemoryTracking<MutableColumnPtr> scatter(
    const IColumn & column, const PaddedPODArray<Id> & selector, std::span<const size_t> counts);

/// Splits `sources` of one column type into one piece per element of `counts`: row `j` of `sources[b]` goes to piece
/// `ids[b][j]` in source order, and `counts[k]` is the total row count for piece `k`. A single source matches
/// `IColumn::scatterWithCounts`. When several sources are all `ColumnConst` with byte-equal values, the pieces are
/// `ColumnConst` too; otherwise `convertToFullIfWrapped` removes the wrappers first. `allow_combining` is passed to
/// `chooseStoreMode` for row-wise fixed-width columns. Throws `LOGICAL_ERROR` on empty `sources`, mismatched sizes,
/// counts that do not sum to the row count, incompatible source types or structures, or more than 65536 pieces with
/// `UInt16` IDs. Only debug and sanitizer builds check each count against `ids`.
template <typename Id>
VectorWithMemoryTracking<MutableColumnPtr> scatter(
    std::span<const IColumn * const> sources,
    std::span<const std::span<const Id>> ids,
    std::span<const size_t> counts,
    bool allow_combining = false);

/// Counts occurrences of each piece ID `k` in `[0, num_pieces)` across `ids`. Throws `LOGICAL_ERROR` if any ID is
/// `>= num_pieces`, or if `Id` is `UInt16` and `num_pieces > 65536`.
template <typename Id>
VectorWithMemoryTracking<size_t> countRowsPerPiece(std::span<const std::span<const Id>> ids, size_t num_pieces);

/// Above this fanout, the 4 histogram lanes take more cache than breaking the dependency chain is worth.
constexpr size_t HIST_INTERLEAVE_MAX_FANOUT = 2048;

/// Rows of one scatter batch for `fanout` pieces: at least 256 Ki, and enough 8-byte rows to fill 64 cache lines per piece.
size_t scatterBatchRowsTarget(size_t fanout);

enum class StoreMode : UInt8
{
    Direct, /// Write each row directly to its piece cursor.
    Combined, /// Stage rows in 64-byte per-piece lines and flush full lines (widths 1, 2, 4, 8, 16).
};

/// Selects `StoreMode::Combined` when `allow_combining` is true and the target architecture, `width`, `pieces`, and
/// total column `rows` benefit from staged cache-line writes; returns `StoreMode::Direct` otherwise.
StoreMode chooseStoreMode(size_t width, size_t pieces, size_t rows, bool allow_combining);

/// Per-worker write cursors (and per-piece staging lines in `StoreMode::Combined`) for chunked fixed-width scatter.
/// Call `init`, `seed` each non-empty piece, call `scatterPidChunk` per chunk, then call `drain` before reading pieces
/// or reusing the scratch for the next column.
struct ScatterScratch
{
    /// In `StoreMode::Combined`, extra capacity after `cursors` holds per-piece fill offsets and 64-byte staging lines.
    PaddedPODArray<char *> cursors;

    [[nodiscard]] StoreMode mode() const
    {
        return cursors.capacity() > cursors.size() ? StoreMode::Combined : StoreMode::Direct;
    }

    void init(size_t fanout, StoreMode mode_);

    /// In `StoreMode::Combined`, seed each piece at most once per `init` or `drain`, or its staged rows are lost.
    void seed(size_t piece, char * cursor);

    /// Flushes staged bytes, fences non-temporal stores, and resets all cursors to null.
    void drain();
};

/// Scatters `n` rows of `width` bytes from `data`, writing row `i` to piece `pids[i]` according to `scratch.mode` and
/// advancing cursors by `width`. In `StoreMode::Combined`, rows may remain staged until `drain`, and `LOGICAL_ERROR` is
/// thrown unless `width` is 1, 2, 4, 8, or 16 and every cursor is aligned to `width`.
void scatterPidChunk(size_t width, const UInt16 * pids, const char * data, size_t n, ScatterScratch & scratch);

/// Accumulates counts for `pids[0 .. n)` into `hist` when `lanes` is null, or into 4 interleaved lanes (`4 * fanout`
/// counters) reduced into `hist` by `reduceHistogramLanes`. Caller zeroes both buffers beforehand.
void histogramPidChunk(const UInt16 * pids, size_t n, UInt64 * hist, UInt64 * lanes, size_t fanout);
void reduceHistogramLanes(UInt64 * hist, const UInt64 * lanes, size_t fanout);

/// Clones fixed-width `sample` to `rows` uninitialized rows with exact capacity and returns the column and raw buffer.
std::pair<MutableColumnPtr, std::span<char>> allocateUninitializedFixed(const IColumn & sample, size_t rows);

}
