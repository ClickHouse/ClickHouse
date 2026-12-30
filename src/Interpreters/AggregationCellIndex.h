#pragma once

#include <Common/PODArray.h>
#include <base/constexpr_helpers.h>
#include <base/defines.h>
#include <base/types.h>

#include <concepts>
#include <tuple>
#include <utility>


namespace DB
{

/// Groups the cells of a single-level aggregation table by key class and then by hash partition.
/// A spill or merge can read consecutive partitions without walking the table. It reads each key
/// class with its own cell type. The caller chooses the partitions and maps them back. For example,
/// adaptive aggregation nests partitions within two-level buckets, so it finds the cells of a bucket
/// with `AdaptivePartitionLayout::firstPartition`. The index points into the table's buffer, which an
/// insertion may move, so it serves only while the table takes no more keys.
class AggregationCellIndex
{
public:
    /// Indexes the cells of `table` by `partition_of` of their hashes with a counting sort. The caller
    /// guarantees that `partition_of` returns a partition below `num_partitions_`. The index saves each
    /// hash because recomputing it can read all the bytes of a long string key. A table with a separate
    /// `NULL` slot counts it in `size` but skips it when visiting cells. Spills and merges read that slot
    /// directly from the table.
    template <typename Table, typename PartitionOf>
    AggregationCellIndex(Table & table, size_t num_partitions_, PartitionOf && partition_of);

    [[nodiscard]] size_t numPartitions() const { return num_partitions; }

    /// The cells of the partitions from `first_partition` to `end_partition`.
    [[nodiscard]] size_t cellCount(size_t first_partition, size_t end_partition) const
    {
        size_t count = 0;
        for (size_t key_class = 0; key_class < key_classes; ++key_class)
        {
            const UInt64 * class_offsets = offsets.data() + key_class * num_partitions;
            count += class_offsets[end_partition] - class_offsets[first_partition];
        }
        return count;
    }

    /// Calls `callback(key, mapped, hash)` for each cell of the partitions from `first_partition` to
    /// `end_partition`: key class by key class, and within a class partition by partition, in the order of
    /// the table. So the string table hands out its cells submap by submap, as
    /// `StringHashMap::forEachValueWithHash` does. `key` goes into another table with `emplaceIteratedKey`,
    /// and `mapped` is the cell's slot of the states, or a `VoidMapped` placeholder for a set method. `Table`
    /// is the type of the indexed table or of a bucket of its two-level counterpart, whose cells have the
    /// same types.
    template <typename Table, typename Callback>
    void forEachCell(size_t first_partition, size_t end_partition, Callback && callback) const;

private:
    size_t key_classes;
    size_t num_partitions;
    PaddedPODArray<void *> cells;
    PaddedPODArray<UInt64> hashes;

    /// The cells of key class `c` in partition `p` and their hashes are at the positions from
    /// `offsets[c * num_partitions + p]` to `offsets[c * num_partitions + p + 1]`, so the cells of a class in
    /// a run of partitions take a run of positions.
    PaddedPODArray<UInt64> offsets;
};

template <typename Table, typename PartitionOf>
AggregationCellIndex::AggregationCellIndex(Table & table, size_t num_partitions_, PartitionOf && partition_of)
    : key_classes(std::tuple_size_v<typename Table::CellsByKeyClass>)
    , num_partitions(num_partitions_)
{
    using Cells = typename Table::CellsByKeyClass;
    PaddedPODArray<void *> table_cells(table.size());
    PaddedPODArray<UInt64> table_hashes(table.size());
    PaddedPODArray<UInt64> next;
    const size_t num_ranges = key_classes * num_partitions;
    next.resize_fill(num_ranges, 0);
    size_t num_cells = 0;
    size_t previous_key_class = 0;
    table.forEachCellWithHash([&](auto key_class, auto & cell, size_t hash)
    {
        using Cell = std::tuple_element_t<decltype(key_class)::value, Cells>;
        static_assert(std::same_as<decltype(cell), Cell &>);

        /// The placement of the cells below relies on the table handing them out key class by key class.
        chassert(key_class >= previous_key_class);
        previous_key_class = key_class;
        const size_t partition = partition_of(hash);
        chassert(partition < num_partitions);
        table_cells[num_cells] = &cell;
        table_hashes[num_cells] = hash;
        ++num_cells;
        ++next[key_class * num_partitions + partition];
    });

    offsets.resize(num_ranges + 1);
    UInt64 position = 0;
    for (size_t i = 0; i < num_ranges; ++i)
    {
        offsets[i] = position;
        position += std::exchange(next[i], position);
    }
    offsets[num_ranges] = position;

    /// `forEachCellWithHash` visits one key class at a time, so each class occupies the same range
    /// of positions in the table walk and in the index.
    cells.resize(num_cells);
    hashes.resize(num_cells);
    for (size_t key_class = 0; key_class < std::tuple_size_v<Cells>; ++key_class)
    {
        UInt64 * class_next = next.data() + key_class * num_partitions;
        const size_t class_end = offsets[(key_class + 1) * num_partitions];
        for (size_t cell = offsets[key_class * num_partitions]; cell < class_end; ++cell)
        {
            UInt64 & next_position = class_next[partition_of(table_hashes[cell])];
            const UInt64 i = next_position;
            ++next_position;
            cells[i] = table_cells[cell];
            hashes[i] = table_hashes[cell];
        }
    }
}

template <typename Table, typename Callback>
void AggregationCellIndex::forEachCell(size_t first_partition, size_t end_partition, Callback && callback) const
{
    /// `AggregatedDataVariants::indexCells` checks that the cast uses the indexed cell type for each class.
    using Cells = typename Table::CellsByKeyClass;
    chassert(key_classes == std::tuple_size_v<Cells>);
    static_for<size_t{0}, std::tuple_size_v<Cells>>([&](auto class_constant)
    {
        constexpr size_t key_class = decltype(class_constant)::value;
        using Cell = std::tuple_element_t<key_class, Cells>;
        const UInt64 * class_offsets = offsets.data() + key_class * num_partitions;
        for (size_t i = class_offsets[first_partition]; i < class_offsets[end_partition]; ++i)
        {
            Cell & cell = *static_cast<Cell *>(cells[i]);
            callback(Table::template iteratedKey<key_class>(cell), cell.getMapped(), hashes[i]);
        }
    });
}

}
