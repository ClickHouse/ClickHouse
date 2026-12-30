#pragma once
#include <Core/ColumnNumbers.h>
#include <Core/SortDescription.h>
#include <Processors/QueryPlan/ITransformingStep.h>

namespace DB
{

/// Executes negative `LIMIT BY` for specified columns. See `NegativeLimitByTransform`. Unlike
/// `LimitByStep`, it keeps its rows in memory and never spills to disk.
class NegativeLimitByStep : public ITransformingStep
{
public:
    explicit NegativeLimitByStep(
            const SharedHeader & input_header_,
            size_t group_length_, size_t group_offset_, const Names & columns_);

    [[nodiscard]] String getName() const override { return "NegativeLimitBy"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    /// Positions of the `LIMIT BY` columns in the input header, and their names there.
    [[nodiscard]] const ColumnNumbers & getColumnPositions() const { return columns; }
    [[nodiscard]] Names getColumns() const;

    void applyOrder(const SortDescription & sort_description);

private:
    void updateOutputHeader() override;

    size_t group_length;
    size_t group_offset;

    ColumnNumbers columns;

    PositionalSortDescription sorted_columns_descr;
};

}
