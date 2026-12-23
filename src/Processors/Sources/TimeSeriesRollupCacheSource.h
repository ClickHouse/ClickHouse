#pragma once

#include <Processors/ISource.h>
#include <Processors/Merges/Algorithms/TimeSeriesRollupMerger.h>

namespace DB
{

class TimeSeriesRollupCacheSource final : public ISource
{
public:
    /// Cached results contribute no storage reads to query progress.
    TimeSeriesRollupCacheSource(SharedHeader header, TimeSeriesRollupReadPtr read_)
        : ISource(std::move(header), /*enable_auto_progress=*/ false), read(std::move(read_))
    {
    }

    String getName() const override { return "TimeSeriesRollupCacheSource"; }

private:
    Chunk generate() override
    {
        if (!read)
            return {};
        return TimeSeriesRollupMerger(output.getHeader(), std::move(read)).readCached();
    }

    TimeSeriesRollupReadPtr read;
};

}
