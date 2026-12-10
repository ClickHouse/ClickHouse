#pragma once
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ArrayJoin.h>

#include <optional>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class ArrayJoinAction;
using ArrayJoinActionPtr = std::shared_ptr<ArrayJoinAction>;

class ArrayJoinStep : public ITransformingStep
{
public:
    ArrayJoinStep(const SharedHeader & input_header_, ArrayJoin array_join_, bool is_unaligned_, size_t max_block_size_, bool enable_lazy_columns_replication_, NameSet only_sizes_columns_ = {});

    ArrayJoinStep(const ArrayJoinStep & other)
        : ITransformingStep(other)
        , array_join(other.array_join)
        , is_unaligned(other.is_unaligned)
        , max_block_size(other.max_block_size)
        , enable_lazy_columns_replication(other.enable_lazy_columns_replication)
        , element_filter(other.element_filter ? std::optional<ActionsDAG>(other.element_filter->clone()) : std::nullopt)
        , element_filter_column_name(other.element_filter_column_name)
        , remove_element_filter_column(other.remove_element_filter_column)
        , has_relaxed_filter_below(other.has_relaxed_filter_below)
        , only_sizes_columns(other.only_sizes_columns)
    {}

    [[nodiscard]] String getName() const override { return "ArrayJoin"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    [[nodiscard]] const Names & getColumns() const { return array_join.columns; }
    [[nodiscard]] bool isLeft() const { return array_join.is_left; }
    [[nodiscard]] bool isUnaligned() const { return is_unaligned; }

    /// array joined columns whose elements nothing reads: the input has the array or its sizes, the output has no such column
    [[nodiscard]] const NameSet & getOnlySizesColumns() const { return only_sizes_columns; }

    /// the step as arrayJoin(col), or arrayJoin(emptyArrayToSingle(col)) for LEFT, empty if it has no such form
    [[nodiscard]] std::optional<ActionsDAG> toActionsDAG() const;

    /// Attach an element-space filter (the fuse-filter pass sets this); the DAG references only joined columns
    void setElementFilter(ActionsDAG filter_dag, String filter_column_name, bool remove_filter_column);
    [[nodiscard]] bool hasElementFilter() const { return element_filter.has_value(); }
    [[nodiscard]] const std::optional<ActionsDAG> & getElementFilter() const { return element_filter; }
    [[nodiscard]] const String & getElementFilterColumnName() const { return element_filter_column_name; }

    /// the filter push down adds a relaxed copy of a filter below the step only one time
    [[nodiscard]] bool hasRelaxedFilterBelow() const { return has_relaxed_filter_below; }
    void setHasRelaxedFilterBelow() { has_relaxed_filter_below = true; }

    void serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const override;
    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    /// Every column of the input is a column of the output in the same order, an array joined column with the type of
    /// its elements. The ones the step reads are always needed: the array joined ones decide how many rows there are,
    /// and the filter of the elements reads row columns as well. The step drops only an array joined column of which
    /// nothing reads the elements: it then uses only the sizes of the arrays.
    [[nodiscard]] bool canRemoveUnusedColumns() const override;
    [[nodiscard]] UnneededInputPositions getUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const override;
    RemoveUnusedColumnsResult removeUnusedColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & inputs) override;

    /// a column the step does not read can come as its subcolumns, a sizes-only array as its size0
    [[nodiscard]] VectorWithMemoryTracking<ColumnsToSubcolumns> getNeededSubcolumns(const ColumnsToSubcolumns & needed) const override;
    ReplacedColumns replaceColumnsWithSubcolumns(const ColumnsToSubcolumns & needed, const VectorWithMemoryTracking<ReplacedColumns> & replaced) override;

private:
    void updateOutputHeader() override;

    /// The columns of the input the step reads: the array joined ones, and the ones the filter of the elements reads.
    [[nodiscard]] NameSet getReadColumns() const;

    /// the position in the input header of each column of the output header
    [[nodiscard]] VectorWithMemoryTracking<size_t> getInputPositionsOfOutputs() const;

    ArrayJoin array_join;
    bool is_unaligned = false;
    size_t max_block_size = DEFAULT_BLOCK_SIZE;
    bool enable_lazy_columns_replication = false;

    std::optional<ActionsDAG> element_filter;
    String element_filter_column_name;
    bool remove_element_filter_column = false;
    bool has_relaxed_filter_below = false;
    NameSet only_sizes_columns;
};

}
