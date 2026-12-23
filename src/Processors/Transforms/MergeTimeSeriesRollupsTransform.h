#pragma once

#include <Processors/IAccumulatingTransform.h>
#include <Processors/Merges/Algorithms/TimeSeriesRollupMerger.h>
#include <atomic>

namespace DB
{

class MergeTimeSeriesRollupsTransform final : public IAccumulatingTransform
{
public:
    MergeTimeSeriesRollupsTransform(const SharedHeader & input_header, const SharedHeader & output_header, TimeSeriesRollupReadPtr read);

    String getName() const override { return "MergeTimeSeriesRollupsTransform"; }
    void cancel(CancelReason reason) noexcept override;

private:
    void consume(Chunk chunk) override;
    Chunk generate() override;

    TimeSeriesRollupMerger merger;
    const size_t tags_position;
    const size_t samples_position;
    std::atomic<bool> cancelled{false};
};

}
