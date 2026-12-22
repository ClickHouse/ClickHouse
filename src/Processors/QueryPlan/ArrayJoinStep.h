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

    /// the step as arrayJoin(col), or arrayJoin(emptyArrayToSingle(col)) for LEFT, empty if it has no such form
    [[nodiscard]] std::optional<ActionsDAG> toActionsDAG() const;

    /// a filter of the elements can move into the step
    [[nodiscard]] bool canFuseElementFilter() const { return !element_filter && only_sizes_columns.empty(); }

    /// adds to a dag over the input the condition that an inner join keeps the row
    [[nodiscard]] const ActionsDAG::Node & addNonEmptyCondition(ActionsDAG & dag) const;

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

    /// the step drops only an array joined column that nothing reads the elements of
    [[nodiscard]] bool canRemoveUnusedColumns() const override;
    [[nodiscard]] UnneededInputPositions getUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const override;
    RemoveUnusedColumnsResult removeUnusedColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & inputs) override;

    /// a column the step does not read passes as subcolumns, a sizes-only array as size0
    [[nodiscard]] VectorWithMemoryTracking<ColumnsToSubcolumns> getNeededSubcolumns(const ColumnsToSubcolumns & needed) const override;
    ReplacedColumns replaceColumnsWithSubcolumns(const ColumnsToSubcolumns & needed, const VectorWithMemoryTracking<ReplacedColumns> & replaced) override;

    /// The columns of the input the step reads: the array joined ones, and the ones the filter of the elements reads.
    [[nodiscard]] NameSet getReadColumns() const;

    /// the input position of each output column, a sizes-only column has no output
    [[nodiscard]] VectorWithMemoryTracking<size_t> getInputPositionsOfOutputs() const;

private:
    void updateOutputHeader() override;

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
