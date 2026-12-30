#pragma once

#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnReplicated.h>
#include <base/defines.h>
#include <Common/PODArray.h>
#include <Interpreters/RowDataStore.h>
#include <Interpreters/RowRefs.h>
#include <Processors/Chunk.h>

#include <Poco/Logger.h>
#include <Common/logger_useful.h>

#include <span>
#include <boost/noncopyable.hpp>
#include <fmt/ranges.h>

namespace DB
{

using IColumnFilter = PaddedPODArray<UInt8>;

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace detail
{

/// Splitting an input block into sub-blocks by hash with IColumn::scatter would copy every column.
/// To avoid copying of columns, we introduce a new class ScatteredBlock that holds a block and a selector.
/// So now each threads get a copy of the source input block and a selector that tells which rows are meant for the given thread.
/// Selector can be seen as just a list of indexes or rows that belong to the given thread.
/// One optimization is to use a continuous range instead of explicit list of indexes when selector contains all indexes from [L, R).
class Selector
{
public:
    using Range = std::pair<size_t, size_t>;
    using Indexes = ColumnUInt64;
    using IndexesPtr = ColumnUInt64::MutablePtr;

    /// [begin, end)
    Selector(size_t begin, size_t end) : data(Range{begin, end}) { }
    Selector() : Selector(0, 0) { }
    explicit Selector(size_t size) : Selector(0, size) { }

    explicit Selector(IndexesPtr && selector_) : data(initializeFromSelector(std::move(selector_))) { }

    class Iterator
    {
    public:
        using iterator_category = std::forward_iterator_tag;
        using value_type = size_t;
        using difference_type = std::ptrdiff_t;
        using pointer = size_t *;
        using reference = size_t &;

        Iterator(const Selector & selector_, size_t idx_) : selector(selector_), idx(idx_) { }

        size_t ALWAYS_INLINE operator*() const
        {
            chassert(idx < selector.size());
            if (idx >= selector.size())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Index {} out of range size {}", idx, selector.size());
            return selector[idx];
        }

        Iterator & ALWAYS_INLINE operator++()
        {
            if (idx >= selector.size())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Index {} out of range size {}", idx, selector.size());
            ++idx;
            return *this;
        }

        bool ALWAYS_INLINE operator!=(const Iterator & other) const { return idx != other.idx; }

    private:
        const Selector & selector;
        size_t idx;
    };

    [[nodiscard]] Iterator begin() const { return Iterator(*this, 0); }

    [[nodiscard]] Iterator end() const { return Iterator(*this, size()); }

    size_t ALWAYS_INLINE operator[](size_t idx) const
    {
        chassert(idx < size());

        if (std::holds_alternative<Range>(data))
        {
            const auto range = std::get<Range>(data);
            return range.first + idx;
        }
        else
        {
            return std::get<IndexesPtr>(data)->getData()[idx];
        }
    }

    static size_t size(const Range & range) { return range.second - range.first; }
    static size_t size(const Indexes & indexes) { return indexes.size(); }

    [[nodiscard]] size_t size() const
    {
        if (std::holds_alternative<Range>(data))
            return size(std::get<Range>(data));
        else
            return size(*std::get<IndexesPtr>(data));
    }

    /// First selector contains first `num_rows` rows, second selector contains the rest
    std::pair<Selector, Selector> split(size_t num_rows)
    {
        chassert(num_rows <= size());

        if (std::holds_alternative<Range>(data))
        {
            const auto range = std::get<Range>(data);

            if (num_rows == 0)
                return {Selector(), Selector{range.first, range.second}};

            if (num_rows == size())
                return {Selector{range.first, range.second}, Selector()};

            return {Selector(range.first, range.first + num_rows), Selector(range.first + num_rows, range.second)};
        }
        else
        {
            const auto & selector = std::get<IndexesPtr>(data)->getData();
            auto && left = Selector(Indexes::create(selector.begin(), selector.begin() + num_rows));
            auto && right = Selector(Indexes::create(selector.begin() + num_rows, selector.end()));
            return {std::move(left), std::move(right)};
        }
    }

    [[nodiscard]] bool isContinuousRange() const { return std::holds_alternative<Range>(data); }

    [[nodiscard]] Range getRange() const
    {
        chassert(isContinuousRange());
        return std::get<Range>(data);
    }

    [[nodiscard]] const Indexes & getIndexes() const
    {
        chassert(!isContinuousRange());
        return *std::get<IndexesPtr>(data);
    }

    [[nodiscard]] std::string toString() const
    {
        if (std::holds_alternative<Range>(data))
        {
            const auto range = std::get<Range>(data);
            return fmt::format("[{}, {})", range.first, range.second);
        }
        else
        {
            const auto & selector = std::get<IndexesPtr>(data)->getData();
            return fmt::format("({})", fmt::join(selector, ","));
        }
    }

private:
    using Data = std::variant<Range, IndexesPtr>;

    Data initializeFromSelector(IndexesPtr && selector_)
    {
        const auto & selector = selector_->getData();
        if (selector.empty())
            return Range{0, 0};

        /// selector represents continuous range
        if (selector.back() == selector.front() + selector.size() - 1)
            return Range{selector.front(), selector.front() + selector.size()};

        return std::move(selector_);
    }

    Data data;
};

}

/// Source block + list of selected rows. See detail::Selector for more details.
struct ScatteredBlock : private boost::noncopyable
{
    using Selector = detail::Selector;
    using Indexes = Selector::Indexes;
    using IndexesPtr = Selector::IndexesPtr;

    ScatteredBlock() = default;

    explicit ScatteredBlock(Chunk chunk_) : chunk(std::move(chunk_)), selector(chunk.getNumRows()) { }

    ScatteredBlock(Chunk chunk_, Selector selector_) : chunk(std::move(chunk_)), selector(std::move(selector_)) { }

    ScatteredBlock(ScatteredBlock && other) noexcept : chunk(std::move(other.chunk)), selector(std::move(other.selector))
    {
        other.chunk.clear();
        other.selector = {};
    }

    ScatteredBlock & operator=(ScatteredBlock && other) noexcept
    {
        if (this != &other)
        {
            chunk = std::move(other.chunk);
            selector = std::move(other.selector);

            other.chunk.clear();
            other.selector = {};
        }
        return *this;
    }

    [[nodiscard]] const Chunk & getSourceChunk() const & { return chunk; }

    Chunk && getSourceChunk() && { return std::move(chunk); }

    [[nodiscard]] const auto & getSelector() const { return selector; }
    std::pair<Chunk, Selector> detachData() && { return {std::move(chunk), std::move(selector)}; }

    /// Accounts only selected rows
    [[nodiscard]] size_t rows() const { return selector.size(); }

    /// Whether `chunk` was scattered, i.e. `selector` != [0, chunk.getNumRows())
    [[nodiscard]] bool wasScattered() const
    {
        return selector.size() != chunk.getNumRows();
    }

    void filter(std::span<UInt64> matched_rows)
    {
        if (matched_rows.empty())
        {
            selector = Selector();
            return;
        }
        else if (matched_rows.size() == rows())
            return;

        IndexesPtr new_selector = Indexes::create(matched_rows.size());
        auto & data = new_selector->getData();
        size_t i = 0;
        for (const auto pos : matched_rows)
        {
            data[i] = selector[pos];
            ++i;
        }
        selector = Selector(std::move(new_selector));
    }

    /// Keeps the rows at positions `rows_to_keep`, in the order of `rows_to_keep`. Requires a selector that is one range
    /// starting at row 0.
    void gather(IColumn::Offsets && rows_to_keep, bool lazy)
    {
        if (!selector.isContinuousRange() || selector.getRange().first != 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected gather of a block that is not one range starting at row 0");
        auto indexes = Indexes::create();
        indexes->getData() = std::move(rows_to_keep);
        applyIndexes(std::move(indexes), lazy);
    }

    /// Applies `selector` to the `chunk` in-place. With `lazy`, a selector of indexes wraps the non-constant columns in
    /// `ColumnReplicated` instead of copying them.
    void filterBySelector(bool lazy = false)
    {
        if (!chunk.hasColumns() || !wasScattered())
            return;

        if (selector.isContinuousRange())
        {
            const auto range = selector.getRange();
            const size_t num_rows = range.second - range.first;
            auto columns = chunk.detachColumns();
            transformColumnsWithSharedIndex(
                columns,
                [&](const ColumnPtr & col) { return col->cut(range.first, num_rows); });
            chunk.setColumns(std::move(columns), num_rows);
            selector = Selector(num_rows);
            return;
        }
        applyIndexes(selector.getIndexes().getPtr(), lazy);
    }

    /// Cuts first `num_rows` rows from `chunk` in place and returns a block with the remaining rows
    ScatteredBlock cut(size_t num_rows)
    {
        if (num_rows >= rows())
        {
            filterBySelector();
            return ScatteredBlock{Chunk{}};
        }

        chassert(chunk.hasColumns());

        auto && [first_num_rows, remaining_selector] = selector.split(num_rows);

        auto remaining = ScatteredBlock{chunk.clone(), std::move(remaining_selector)};

        selector = std::move(first_num_rows);
        filterBySelector();

        return remaining;
    }

private:
    void applyIndexes(ColumnPtr indexes, bool lazy)
    {
        const size_t num_rows = indexes->size();
        auto columns = chunk.detachColumns();
        auto select = [&](const ColumnPtr & col) { return col->index(*indexes, /*limit*/ 0); };
        transformColumnsWithSharedIndex(columns, select, [&](ColumnPtr & col)
        {
            if (lazy && !col->isConst())
                col = ColumnReplicated::create(col, indexes);
            else
                col = select(col);
        });
        chunk.setColumns(std::move(columns), num_rows);
        selector = Selector(num_rows);
    }

    Chunk chunk;
    Selector selector;
};

/// A right-side block as stored by HashJoin for the build/probe lifetime. Owns the (already projected)
/// columns together with the row count `rows` and the `block_no` that row refs (`RowRef`)
/// index through `StoredColumnsIndex`. Replaces the former `ColumnsInfo` + `ScatteredColumns` split:
/// the column bundle is inlined here, so the emit path can resolve a column to a direct `IColumn *`
/// (see `StoredColumnsIndex::EmitColumn`) instead of going through a `ColumnsInfo` wrapper.
struct StoredBlock
{
    Columns columns;
    /// For each column: a pointer to it as `ColumnReplicated` if it is one, otherwise nullptr. Lets the
    /// emit loop insert from a replicated column without a per-row virtual call / cast.
    PODArray<const ColumnReplicated *> replicated_columns;
    /// Rows charged to the join. `ASOF` excludes null times but addresses the original row
    /// numbers. `ConstantJoin` can store a count without storing any columns.
    size_t rows = 0;
    UInt32 block_no = 0;

    /// Row-major store for fixed size contiguous columns.
    RowDataStorePtr row_store;

    StoredBlock() = default;
    StoredBlock(Columns columns_, size_t rows_, RowDataStorePtr row_store_ = nullptr);

    /// Must be called after `columns` are replaced in-place (e.g. by cloneResized). The raw pointers in
    /// `replicated_columns` point into the old column objects and dangle once those objects are released.
    void rebuildReplicatedColumns();

    [[nodiscard]] bool hasRowStore() const;

    [[nodiscard]] size_t allocatedBytes() const;
    [[nodiscard]] size_t blockRows() const;
};
}
