#pragma once
#include <Core/SortDescription.h>
#include <Processors/QueryPlan/ITransformingStep.h>

namespace DB
{

/// Executes LIMIT BY for specified columns. See LimitByTransform.
class LimitByStep : public ITransformingStep
{
public:
    explicit LimitByStep(
            const SharedHeader & input_header_,
            size_t group_length_, size_t group_offset_, Names columns_, bool always_read_till_end_ = false);

    [[nodiscard]] String getName() const override { return "LimitBy"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    [[nodiscard]] bool hasCorrelatedExpressions() const override { return false; }

    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    [[nodiscard]] size_t getGroupLength() const { return group_length; }
    [[nodiscard]] size_t getGroupOffset() const { return group_offset; }
    [[nodiscard]] const Names & getColumns() const { return columns; }
    [[nodiscard]] bool alwaysReadTillEnd() const { return always_read_till_end; }
    /// `length + offset`, saturating.
    [[nodiscard]] UInt64 getGroupLimitEnd() const;

    void applyOrder(const SortDescription & sort_description);

    /// Skip the resize-to-one-stream and run one `LimitByTransform` per input stream.
    /// Set by `optimizeLimitByPerPartition`; assumes upstream streams carry disjoint
    /// partition sets so no `LIMIT BY` group spans two streams.
    void skipStreamMerging() { skip_stream_merging = true; }

    /// Run a `LimitByTransform` keeping `length + offset` rows of each group on every stream before merging them.
    void prefilterEachStream() { prefilter_each_stream = true; }

    /// Set by `optimizeLimitByPerPartition`.
    void disableReadingInOrder() { reading_in_order_disabled = true; }
    [[nodiscard]] bool readingInOrderDisabled() const { return reading_in_order_disabled; }

private:
    void updateOutputHeader() override
    {
        output_header = input_headers.front();
    }

    size_t group_length;
    size_t group_offset;

    Names columns;

    bool always_read_till_end = false;

    SortDescription sorted_columns_descr;

    bool skip_stream_merging = false;
    bool prefilter_each_stream = false;
    bool reading_in_order_disabled = false;
};

}
