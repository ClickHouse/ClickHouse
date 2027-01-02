#pragma once

#include <Processors/QueryPlan/ISourceStep.h>

#include <Analyzer/TableExpressionModifiers.h>

#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Names.h>

#include <memory>
#include <optional>

namespace DB
{

struct StorageSnapshot;
using StorageSnapshotPtr = std::shared_ptr<StorageSnapshot>;

/// Create NullSource with specified structure.
class ReadNothingStep : public ISourceStep
{
    ReadNothingStep(SharedHeader output_header_, std::optional<TableExpressionModifiers> table_expression_modifiers_);

public:
    static std::unique_ptr<ReadNothingStep> create(SharedHeader header);
    static std::unique_ptr<ReadNothingStep> create(
        const StorageSnapshotPtr & storage_snapshot,
        const Names & column_names,
        const ColumnsWithTypeAndName & additional_columns,
        std::optional<TableExpressionModifiers> table_expression_modifiers);

    [[nodiscard]] const std::optional<TableExpressionModifiers> & getTableExpressionModifiers() const { return table_expression_modifiers; }

    [[nodiscard]] String getName() const override { return "ReadNothing"; }
    [[nodiscard]] QueryPlanStepPtr clone() const override;
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    [[nodiscard]] bool isSerializable() const override;
    void serialize(Serialization & ctx) const override;
    static QueryPlanStepPtr deserialize(Deserialization & ctx);

private:
    const std::optional<TableExpressionModifiers> table_expression_modifiers;
};

}
