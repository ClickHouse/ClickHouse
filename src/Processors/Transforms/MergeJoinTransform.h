#pragma once

#include <cstddef>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <utility>
#include <vector>
#include <array>
#include <absl/container/inlined_vector.h>

#include <boost/core/noncopyable.hpp>

#include <Columns/findEqualRangeEndAssumeSorted.h>
#include <Core/SortCursor.h>
#include <Core/SortDescription.h>
#include <IO/ReadBuffer.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Processors/Chunk.h>
#include <Processors/Merges/Algorithms/IMergingAlgorithm.h>
#include <Processors/Merges/IMergingTransform.h>
#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>
#include <Interpreters/TableJoin.h>

namespace Poco { class Logger; }

namespace DB
{

class IJoin;
using JoinPtr = std::shared_ptr<IJoin>;

class FullMergeJoinCursor;

/// Used instead of storing previous block
struct JoinKeyRow
{
    JoinKeyRow() = default;

    JoinKeyRow(const FullMergeJoinCursor & cursor, size_t pos);

    [[nodiscard]] bool equals(const FullMergeJoinCursor & cursor) const;
    [[nodiscard]] bool asofMatch(const FullMergeJoinCursor & cursor, ASOFJoinInequality asof_inequality) const;

    void reset();

    Columns row;
};

struct MatchedRows
{
    size_t left = 0;
    size_t right = 0;

    size_t & side(size_t source_num) { return source_num == 0 ? left : right; }
};

struct MatchedRanges
{
    JoinKeyRow left;
    JoinKeyRow right;

    JoinKeyRow & side(size_t source_num) { return source_num == 0 ? left : right; }
};

/// Remembers previous key if it was joined in previous block
class AnyJoinState : boost::noncopyable
{
public:
    void set(size_t source_num, const FullMergeJoinCursor & cursor);
    void setValue(Chunk value_);

    void reset(size_t source_num);

    [[nodiscard]] bool empty() const;

    /// current keys
    JoinKeyRow keys[2];

    /// for LEFT/RIGHT join use previously joined row from other table.
    Chunk value;

    bool count_matches = false;
    /// key of the last equal range of each side that found a partner on the other side
    MatchedRanges matched;
};

/// Rows of one key on both sides. The side with fewer collected rows is read until a side has all its
/// rows of the key; then the collected rows of the other side are joined with them and dropped.
class AllJoinState : boost::noncopyable
{
public:
    struct Range
    {
        Range() = default;

        explicit Range(Chunk chunk_, size_t begin_, size_t length_)
            : begin(begin_)
            , length(length_)
            , current(begin_)
            , chunk(std::move(chunk_))
        {
            chassert(length > 0 && begin + length <= chunk.getNumRows());
        }

        size_t begin{};
        size_t length{};

        size_t current{};
        Chunk chunk;
    };

    AllJoinState(const FullMergeJoinCursor & lcursor, size_t lpos,
                 const FullMergeJoinCursor & rcursor, size_t rpos)
        : keys{JoinKeyRow(lcursor, lpos), JoinKeyRow(rcursor, rpos)}
    {
    }

    void addRange(size_t source_num, Chunk chunk, size_t begin, size_t length)
    {
        num_rows[source_num] += length;
        if (source_num == 0)
            left.emplace_back(std::move(chunk), begin, length);
        else
            right.emplace_back(std::move(chunk), begin, length);
    }

    bool next()
    {
        /// advance right to one row, when right finished, advance left to next block
        chassert(!left.empty() && !right.empty());

        if (finished())
            return false;

        bool has_next_right = nextRight();
        if (has_next_right)
            return true;

        return nextLeft();
    }

    [[nodiscard]] bool finished() const { return lidx >= left.size(); }
    [[nodiscard]] bool empty() const { return left.empty() || right.empty(); }

    void dropIncompleteSide()
    {
        chassert(complete[0] != complete[1]);
        size_t side = complete[0] ? 1 : 0;
        (side == 0 ? left : right).clear();
        num_rows[side] = 0;
        lidx = 0;
        ridx = 0;
    }

    Chunk takeOutput()
    {
        Chunk chunk(std::move(output), output_rows);
        output.clear();
        output_rows = 0;
        return chunk;
    }

    [[nodiscard]] size_t numRows(size_t source_num) const { return num_rows[source_num]; }
    [[nodiscard]] size_t blocksStored() const { return left.size() + right.size(); }
    [[nodiscard]] const Range & getLeft() const { return left[lidx]; }
    [[nodiscard]] const Range & getRight() const { return right[ridx]; }

    /// Left and right types can be different because of nullable
    JoinKeyRow keys[2];

    bool complete[2] = {false, false};
    bool emitting = false;

    /// Joined rows not returned yet: the products of the dropped ranges are collected up to `min_joined_block_size_rows/bytes`.
    MutableColumns output;
    size_t output_rows = 0;

private:
    bool nextLeft()
    {
        lidx += 1;
        return lidx < left.size();
    }

    bool nextRight()
    {
        /// cycle through right rows
        right[ridx].current += 1;
        if (right[ridx].current >= right[ridx].begin + right[ridx].length)
        {
            /// reset current row index to the beginning, because range will be accessed again
            right[ridx].current = right[ridx].begin;
            ridx += 1;
            if (ridx >= right.size())
            {
                ridx = 0;
                return false;
            }
        }
        return true;
    }
    VectorWithMemoryTracking<Range> left;
    VectorWithMemoryTracking<Range> right;
    size_t num_rows[2] = {0, 0};

    size_t lidx = 0;
    size_t ridx = 0;
};


class AsofJoinState : boost::noncopyable
{
public:
    void set(const FullMergeJoinCursor & rcursor, size_t rpos);
    void reset();

    [[nodiscard]] bool hasMatch(const FullMergeJoinCursor & cursor, ASOFJoinInequality asof_inequality) const
    {
        if (value.empty())
            return false;
        return key.asofMatch(cursor, asof_inequality);
    }

    JoinKeyRow key;
    Chunk value;
    size_t value_row = 0;
};

/*
 * Wrapper for SortCursorImpl
 */
class FullMergeJoinCursor
{
public:
    constexpr static bool has_null_maps = true;

    FullMergeJoinCursor() = default;
    explicit FullMergeJoinCursor(VectorWithMemoryTracking<size_t> key_indices_, bool is_asof_);

    FullMergeJoinCursor(FullMergeJoinCursor &&) = default;
    FullMergeJoinCursor & operator=(FullMergeJoinCursor &&) noexcept = default;
    FullMergeJoinCursor(const FullMergeJoinCursor &) = delete;
    FullMergeJoinCursor & operator=(const FullMergeJoinCursor &) = delete;

    [[nodiscard]] bool fullyCompleted() const;
    void setCompleted() { received_all_blocks = true; }
    [[nodiscard]] const Chunk & getCurrent() const;
    void setChunk(Chunk && chunk);

    absl::InlinedVector<ColumnPtr, 4> sort_columns;
    absl::InlinedVector<ColumnPtr, 4> null_maps;
    SortedKeyRuns key_runs;
    ColumnPtr asof_column = nullptr;
    size_t pos = 0;
    size_t rows = 0;

    [[nodiscard]] bool empty() const { return rows == 0; }
    [[nodiscard]] size_t getRow() const { return pos; }
    [[nodiscard]] bool isLast() const { return pos + 1 >= rows; }
    [[nodiscard]] bool isValid() const { return pos < rows; }
    void next() { ++pos; }
    [[nodiscard]] size_t rowsLeft() const { return rows - pos; }

    [[nodiscard]] const IColumn & getSortColumn(size_t index) const { return *sort_columns[index]; }

private:
    Chunk current_chunk;
    bool received_all_blocks = false;

    VectorWithMemoryTracking<size_t> key_indices;
    bool is_asof = false;
};

/*
 * This class is used to join chunks from two sorted streams.
 * It is used in MergeJoinTransform.
 */
class MergeJoinAlgorithm final : public IMergingAlgorithm
{
public:
    MergeJoinAlgorithm(JoinKind kind_,
                       JoinStrictness strictness_,
                       const TableJoin::JoinOnClause & on_clause_,
                       SharedHeaders & input_headers,
                       size_t max_block_size_,
                       JoinAnalyzeMode analyze_mode_ = JoinAnalyzeMode::None);

    MergeJoinAlgorithm(JoinPtr join_ptr, SharedHeaders & input_headers, size_t max_block_size_);

    [[nodiscard]] const char * getName() const override { return "MergeJoinAlgorithm"; }
    void initialize(Inputs inputs) override;
    void consume(Input & input, size_t source_num) override;
    Status merge() override;

    void setAsofInequality(ASOFJoinInequality asof_inequality_);

    void logElapsed(double seconds);
    [[nodiscard]] MergedStats getMergedStats() const override;

    /// Participation counters for EXPLAIN ANALYZE -- total and matched rows per side
    [[nodiscard]] JoinAnalysisCounters getJoinAnalysisCounters() const;

private:
    std::optional<Status> handleAnyJoinState();
    Status anyJoin();

    std::optional<Status> handleAllJoinState();
    Status allJoin();

    std::optional<Status> handleAsofJoinState();
    Status asofJoin();

    void getEmptyResultColumns(MutableColumns & result_cols, size_t pos) const;
    [[nodiscard]] MutableColumns getEmptyResultColumns() const;
    [[nodiscard]] Columns getEmptyResultColumns(size_t pos) const;
    /// Types of the columns produced by getEmptyResultColumns() (left header ++ right header),
    /// used to fill non-joined rows with the proper type default instead of a raw zero.
    [[nodiscard]] DataTypes getOutputTypes() const;

    Chunk createBlockWithDefaults(size_t source_num);
    [[nodiscard]] Chunk createBlockWithDefaults(size_t source_num, size_t start, size_t num_rows) const;

    SharedHeaders input_headers;

    /// For `USING` join key columns should have values from right side instead of defaults
    UnorderedMapWithMemoryTracking<size_t, size_t> left_to_right_key_remap;

    std::array<FullMergeJoinCursor, 2> cursors;
    ASOFJoinInequality asof_inequality = ASOFJoinInequality::None;

    /// Keep some state to make handle data from different blocks
    AnyJoinState any_join_state;
    std::unique_ptr<AllJoinState> all_join_state;
    AsofJoinState asof_join_state;

    JoinKind kind;
    JoinStrictness strictness;
    JoinAnalyzeMode analyze_mode;

    size_t max_block_size;
    size_t min_block_rows = 0;
    size_t min_block_bytes = 0;
    int null_direction_hint = 1;

    struct Statistic
    {
        size_t num_blocks[2] = {0, 0};
        size_t num_rows[2] = {0, 0};
        size_t num_bytes[2] = {0, 0};

        /// Rows of each side that found a partner on the other side.
        MatchedRows matched_rows;

        size_t max_blocks_loaded = 0;
    };

    Statistic stat;

    LoggerPtr log;
};

class MergeJoinTransform final : public IMergingTransform<MergeJoinAlgorithm>
{
    using Base = IMergingTransform<MergeJoinAlgorithm>;

public:
    MergeJoinTransform(
        JoinPtr table_join,
        SharedHeaders & input_headers,
        SharedHeader output_header,
        size_t max_block_size,
        UInt64 limit_hint = 0);

    MergeJoinTransform(
        JoinKind kind_,
        JoinStrictness strictness_,
        const TableJoin::JoinOnClause & on_clause_,
        SharedHeaders & input_headers,
        SharedHeader output_header,
        size_t max_block_size,
        UInt64 limit_hint_ = 0);

    String getName() const override { return "MergeJoinTransform"; }

    void setAsofInequality(ASOFJoinInequality asof_inequality_) { algorithm.setAsofInequality(asof_inequality_); }

    JoinAnalysisCounters getJoinAnalysisCounters() const { return algorithm.getJoinAnalysisCounters(); }

protected:
    void onFinish() override;
};

/// INNER ALL join of N inputs sorted by the same key tuple, in one pass. Every output row combines
/// one row of every input with an equal key. The output is sorted by the key, like that of
/// `MergeJoinAlgorithm`.
class MultiwayMergeJoinAlgorithm final : public IMergingAlgorithm
{
public:
    /// Where an output column comes from.
    struct OutputColumn
    {
        size_t input = 0;
        size_t position = 0;
    };

    MultiwayMergeJoinAlgorithm(
        const SharedHeaders & input_headers,
        const VectorWithMemoryTracking<Names> & key_names,
        VectorWithMemoryTracking<OutputColumn> output_columns_,
        size_t max_block_size_,
        int null_direction_hint_);

    ~MultiwayMergeJoinAlgorithm() override;

    [[nodiscard]] const char * getName() const override { return "MultiwayMergeJoinAlgorithm"; }
    void initialize(Inputs inputs) override;
    void consume(Input & input, size_t source_num) override;
    Status merge() override;

    void logElapsed(double seconds) const;
    [[nodiscard]] MergedStats getMergedStats() const override;

private:
    /// Rows of one input that go to the current output block.
    struct InputBatch
    {
        /// While the rows are consecutive they are kept as a range, and `indices` stays empty.
        bool contiguous = true;
        size_t begin = 0;
        size_t size = 0;
        PaddedPODArray<UInt64> indices;

        void appendRange(size_t from, size_t count);
        void appendRepeated(size_t row, size_t count);
        void clear();

    private:
        void materialize();
    };

    struct RangeState;

    bool align(size_t & target, ssize_t & required_source);
    [[nodiscard]] size_t alignedUniqueRun(size_t limit) const;
    void appendProduct(const VectorWithMemoryTracking<size_t> & starts, const VectorWithMemoryTracking<size_t> & lengths);
    Chunk emitBatch(size_t num_rows);
    std::optional<Status> handleRangeState();

    VectorWithMemoryTracking<FullMergeJoinCursor> cursors;
    VectorWithMemoryTracking<InputBatch> batches;
    VectorWithMemoryTracking<OutputColumn> output_columns;
    std::unique_ptr<RangeState> range_state;

    size_t max_block_size;
    int null_direction_hint;
    /// Equal keys of these types have equal bytes, so aligned runs can be found with `memcmp`.
    bool fast_path_key_types = true;

    struct Statistic
    {
        size_t num_blocks = 0;
        size_t num_rows = 0;
        size_t num_bytes = 0;
    };
    Statistic stat;

    LoggerPtr log;
};

class MultiwayMergeJoinTransform final : public IMergingTransform<MultiwayMergeJoinAlgorithm>
{
public:
    MultiwayMergeJoinTransform(
        const SharedHeaders & input_headers,
        SharedHeader output_header,
        const VectorWithMemoryTracking<Names> & key_names,
        VectorWithMemoryTracking<MultiwayMergeJoinAlgorithm::OutputColumn> output_columns,
        size_t max_block_size,
        int null_direction_hint);

    String getName() const override { return "MultiwayMergeJoinTransform"; }

protected:
    void onFinish() override;
};

}
