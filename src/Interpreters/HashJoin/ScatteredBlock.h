#pragma once

#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnReplicated.h>
#include <Core/Block.h>
#include <base/defines.h>
#include <Common/PODArray.h>
#include <Interpreters/RowDataStore.h>
#include <Interpreters/RowRefs.h>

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

    explicit ScatteredBlock(Block block_) : block(std::move(block_)), selector(block.rows()) { }

    ScatteredBlock(Block block_, IndexesPtr && selector_) : block(std::move(block_)), selector(std::move(selector_)) { }

    ScatteredBlock(Block block_, Selector selector_) : block(std::move(block_)), selector(std::move(selector_)) { }

    ScatteredBlock(ScatteredBlock && other) noexcept : block(std::move(other.block)), selector(std::move(other.selector))
    {
        other.block.clear();
        other.selector = {};
    }

    ScatteredBlock & operator=(ScatteredBlock && other) noexcept
    {
        if (this != &other)
        {
            block = std::move(other.block);
            selector = std::move(other.selector);

            other.block.clear();
            other.selector = {};
        }
        return *this;
    }

    Block & getSourceBlock() & { return block; }
    [[nodiscard]] const Block & getSourceBlock() const & { return block; }

    Block && getSourceBlock() && { return std::move(block); }

    [[nodiscard]] const auto & getSelector() const { return selector; }
    std::pair<Block, Selector> detachData() && { return {std::move(block), std::move(selector)}; }

    [[nodiscard]] bool empty() const { return block.empty(); }

    /// Accounts only selected rows
    [[nodiscard]] size_t rows() const { return selector.size(); }

    /// In case of scattered block we account proportional share of the source block bytes.
    /// For not scattered columns it will be trivial (bytes * N / N) calculation.
    [[nodiscard]] size_t allocatedBytes() const { return block.rows() ? block.allocatedBytes() * rows() / block.rows() : 0; }

    [[nodiscard]] ScatteredBlock shrinkToFit() const
    {
        if (wasScattered())
        {
            LOG_TEST(getLogger("HashJoin"), "shrinkToFit() is not supported for ScatteredBlock because blocks are shared");
            return ScatteredBlock{block};
        }
        return ScatteredBlock{block.shrinkToFit()};
    }

    [[nodiscard]] ScatteredBlock compress() const
    {
        if (wasScattered())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot compress ScatteredBlock");
        return ScatteredBlock{block.compress()};
    }

    [[nodiscard]] const auto & getByPosition(size_t i) const { return block.getByPosition(i); }

    /// Whether `block` was scattered, i.e. `selector` != [0, block.rows())
    [[nodiscard]] bool wasScattered() const
    {
        return selector.size() != block.rows();
    }

    [[nodiscard]] const ColumnWithTypeAndName & getByName(const std::string & name) const
    {
        return block.getByName(name);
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
            data[i++] = selector[pos];
        selector = Selector(std::move(new_selector));
    }

    /// Creates ColumnReplicated to lazily apply index from `selector` to the `block`
    void filterBySelectorLazily()
    {
        if (block.empty() || !wasScattered())
            return;

        if (selector.isContinuousRange())
        {
            filterBySelector();
            return;
        }

        /// The general case when `selector` is non-trivial (likely the result of applying a filter)
        auto indexes_col = selector.getIndexes().getPtr();
        auto columns = block.getColumns();
        transformColumnsWithSharedIndex(
            columns,
            [&](const ColumnPtr & index) { return index->index(selector.getIndexes(), /*limit*/ 0); },
            [&](ColumnPtr & col)
            {
                if (col->isConst())
                    col = col->index(selector.getIndexes(), /*limit*/ 0);
                else
                    col = ColumnReplicated::create(col, indexes_col);
            }
        );
        block.setColumns(columns);
        selector = Selector(block.rows());
    }

    /// Applies `selector` to the `block` in-place
    void filterBySelector()
    {
        if (block.empty() || !wasScattered())
            return;

        if (selector.isContinuousRange())
        {
            const auto range = selector.getRange();
            auto columns = block.getColumns();
            transformColumnsWithSharedIndex(
                columns,
                [&](const ColumnPtr & col) { return col->cut(range.first, range.second - range.first); });
            block.setColumns(columns);
            selector = Selector(block.rows());
            return;
        }

        /// The general case when `selector` is non-trivial (likely the result of applying a filter)
        auto columns = block.getColumns();
        transformColumnsWithSharedIndex(
            columns,
            [&](const ColumnPtr & col) { return col->index(selector.getIndexes(), /*limit*/ 0); });
        block.setColumns(columns);
        selector = Selector(block.rows());
    }

    /// Cuts first `num_rows` rows from `block` in place and returns a block with the remaining rows
    ScatteredBlock cut(size_t num_rows)
    {
        if (num_rows >= rows())
        {
            filterBySelector();
            return ScatteredBlock{Block{}};
        }

        chassert(!block.empty());

        auto && [first_num_rows, remaining_selector] = selector.split(num_rows);

        auto remaining = ScatteredBlock{block, std::move(remaining_selector)};

        selector = std::move(first_num_rows);
        filterBySelector();

        return remaining;
    }

private:
    Block block;
    Selector selector;
};

using ScatteredBlocks = std::vector<ScatteredBlock>;

/// A right-side block as stored by HashJoin for the build/probe lifetime. Owns the (already projected)
/// columns together with the partition `selector` and the `block_no` that row refs (`RowRef`)
/// index through `StoredColumnsIndex`. Replaces the former `ColumnsInfo` + `ScatteredColumns` split:
/// the column bundle is inlined here, so the emit path can resolve a column to a direct `IColumn *`
/// (see `StoredColumnsIndex::EmitColumn`) instead of going through a `ColumnsInfo` wrapper.
struct StoredBlock
{
    Columns columns;
    /// For each column: a pointer to it as `ColumnReplicated` if it is one, otherwise nullptr. Lets the
    /// emit loop insert from a replicated column without a per-row virtual call / cast.
    PODArray<const ColumnReplicated *> replicated_columns;
    detail::Selector selector;
    UInt32 block_no = 0;

    /// Row-major store for fixed size contiguous columns.
    RowDataStorePtr row_store;

    /// Rows with the same key and the same right columns of the additional filter as a row in the hash table. Only that row is
    /// in the hash table, and it gets the join result of the whole group. For each row: the next row of its group, or
    /// `NO_GROUP_MEMBER`. The groups start at the rows in the hash table. Empty when the block has no groups.
    PODArray<UInt32> next_group_member;
    static constexpr UInt32 NO_GROUP_MEMBER = std::numeric_limits<UInt32>::max();

    /// Calls `func` for each other row of the group that starts at `row`.
    template <typename Func>
    void forEachGroupMember(UInt32 row, Func && func) const
    {
        if (next_group_member.empty())
            return;
        for (UInt32 member = next_group_member[row]; member != NO_GROUP_MEMBER; member = next_group_member[member])
            func(member);
    }

    StoredBlock() = default;
    explicit StoredBlock(Columns columns_, RowDataStorePtr row_store_ = nullptr);
    StoredBlock(Columns columns_, detail::Selector selector_, RowDataStorePtr row_store_ = nullptr);

    /// Must be called after `columns` are replaced in-place (e.g. by cloneResized). The raw pointers in
    /// `replicated_columns` point into the old column objects and dangle once those objects are released.
    void rebuildReplicatedColumns();

    [[nodiscard]] bool hasRowStore() const;

    [[nodiscard]] size_t allocatedBytes() const;
    [[nodiscard]] size_t blockRows() const;
};

struct ExtraScatteredBlocks
{
    ScatteredBlocks remaining_blocks;

    [[nodiscard]] bool rows() const
    {
        return std::ranges::any_of(remaining_blocks, [](const auto & bl) { return bl.rows(); });
    }
};
}
