#pragma once

#include <Core/Block.h>
#include <Core/Names.h>
#include <Common/PODArray.h>

#include <map>

namespace DB
{

class IFunctionOverloadResolver;
using FunctionOverloadResolverPtr = std::shared_ptr<IFunctionOverloadResolver>;

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

class DataTypeArray;
class ColumnArray;
std::shared_ptr<const DataTypeArray> getArrayJoinDataType(DataTypePtr type);
const ColumnArray * getArrayJoinColumnRawPtr(const ColumnPtr & column);

/// If input array join column has map type, convert it to array type.
/// Otherwise do nothing.
ColumnWithTypeAndName convertArrayJoinColumn(const ColumnWithTypeAndName & src_col);


class ArrayJoinResultIterator;
using ArrayJoinResultIteratorPtr = std::unique_ptr<ArrayJoinResultIterator>;
class ArrayJoinAction
{
public:
    NameSet columns;
    /// Only the sizes of these arrays are used: the input has the array or its sizes, the result does not have the column.
    NameSet only_sizes_columns;
    bool is_left = false;
    bool is_unaligned = false;
    size_t max_block_size = DEFAULT_BLOCK_SIZE;
    bool enable_lazy_columns_replication = false;

    /// For unaligned [LEFT] ARRAY JOIN
    FunctionOverloadResolverPtr function_length;
    FunctionOverloadResolverPtr function_array_resize;

    /// For LEFT ARRAY JOIN.
    FunctionOverloadResolverPtr function_builder;

    /// Optional element-space filter: drops elements before expansion so they're never replicated
    ExpressionActionsPtr element_filter;
    String element_filter_column_name;

    ArrayJoinAction(const Names & columns_, bool is_left_, bool is_unaligned_, size_t max_block_size_, bool enable_lazy_columns_replication_);
    static void prepare(const NameSet & columns, ColumnsWithTypeAndName & sample);
    static void prepare(const Names & columns, ColumnsWithTypeAndName & sample);
    /// The header of the result.
    static Block transformHeader(const Block & header, const NameSet & columns, const NameSet & only_sizes_columns);

    ArrayJoinResultIteratorPtr execute(Block block);
};

using ArrayJoinActionPtr = std::shared_ptr<ArrayJoinAction>;

class ArrayJoinResultIterator
{
public:
    explicit ArrayJoinResultIterator(const ArrayJoinAction * array_join_, Block block_, bool enable_lazy_columns_replication_);
    ~ArrayJoinResultIterator() = default;

    Block next();
    [[nodiscard]] bool hasNext() const;
    /// The rows of the last block, for a block that has no columns.
    [[nodiscard]] size_t getLastRows() const { return last_rows; }

private:
    /// Element-space filtered variant of next(): runs the element filter over one window (row columns
    /// it reads are broadcast to the elements) and expands only the survivors.
    Block nextWithElementFilter();

    void initAnyArray();
    [[nodiscard]] const PaddedPODArray<UInt64> & anyOffsets() const;
    [[nodiscard]] ColumnPtr cutAnyArray(size_t start, size_t length) const;
    /// Window of the joined column `name` as a full ColumnArray, padded for aligned LEFT ARRAY JOIN.
    [[nodiscard]] ColumnPtr cutArrayJoinColumn(const String & name, const ColumnPtr & column, const ColumnPtr & cut_any_col, size_t window_rows) const;

    const ArrayJoinAction * array_join;
    Block block;
    bool enable_lazy_columns_replication;

    /// Array of the first joined column, padded for LEFT ARRAY JOIN and resized if unaligned.
    ColumnPtr any_array_map_ptr;
    /// Null if the joined column is replicated, then replicated_offsets is used instead.
    const ColumnArray * any_array = nullptr;
    PaddedPODArray<UInt64> replicated_offsets;
    /// If LEFT ARRAY JOIN, then we create columns in which empty arrays are replaced by arrays with one element - the default value.
    std::map<String, ColumnPtr> non_empty_array_columns;

    size_t total_rows;
    size_t current_row;
    size_t last_rows = 0;
};
}
