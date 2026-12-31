#pragma once

#include <Core/Field.h>
#include <Core/NamesAndTypes.h>
#include <Storages/MergeTree/MergeTreePartMinMaxIndex.h>
#include <Common/VectorWithMemoryTracking.h>

#include <optional>

namespace DB
{

class ActionsDAG;
class ColumnsDescription;
class SerializationInfoByName;
struct KeyDescription;

/// `assumeNotNull` returns the value stored under a NULL. A part can lose that value: a sparse `Nullable` column does not
/// store it, and reads give the type default there. The partition value and the skip indexes were calculated before the loss.

/// The names in storage of the columns needed for the outputs of `dag` that read such a value.
Names getColumnsReadUnderNull(const ActionsDAG & dag, const ColumnsDescription & columns);

/// Whether a `Nullable` in one of `columns` is stored sparse in the part.
/// The types must be those of the part: a `Tuple` in the table can have other elements than `infos`.
bool hasSparseNullable(const SerializationInfoByName & infos, const NamesAndTypesList & part_columns, const Names & columns);

/// The partition key of the rows whose values under NULL are lost.
class PartitionKeyOfNullRows
{
public:
    /// `partition_key` is the result of `MergeTreePartition::adjustPartitionKey`.
    explicit PartitionKeyOfNullRows(const KeyDescription & partition_key);

    /// False if the partition key does not read values under NULL.
    [[nodiscard]] bool exists() const;

    /// nullopt if it does not follow from the partition value.
    [[nodiscard]] std::optional<Row> calculate(const Row & partition_value) const;

    [[nodiscard]] bool partMayHaveNulls(const MergeTreePartMinMaxIndexPtr & minmax_idx) const;

    /// Whether this element of the partition key can differ from the partition value in a row of the part.
    [[nodiscard]] bool elementMayDiffer(size_t i, const Row & partition_value, const MergeTreePartMinMaxIndexPtr & minmax_idx) const;

private:
    struct Element
    {
        bool reads_under_null = false;
        /// Calculated from the type default under the NULL. nullopt: not known.
        std::optional<Field> value;
        /// Equal floats can have different bits (`0.` and `-0.`), and a function of the key can tell them apart.
        bool can_contain_float = false;
    };

    VectorWithMemoryTracking<Element> elements;
    bool reads_only_nullable_columns = true;
    /// The columns of the partition key are the first ones in the minmax index of a part.
    size_t num_key_columns = 0;
};

}
