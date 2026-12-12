#pragma once

#include <Core/ColumnNumbers.h>
#include <Processors/Transforms/ICoalescingFilterTransform.h>
#include <Processors/Transforms/RecentKeysFilter.h>

namespace DB
{

/// Drops the rows that a consumer which keeps only some rows of every key does not need (see
/// `RecentKeysFilter`), and holds back the rows that it keeps until they reach `coalesce`. A sorting
/// partitioned for a `LIMIT BY` puts it in front of the sort of every input stream, so that the sort gets
/// fewer rows in fewer, longer chunks. The caller guarantees that `RecentKeysFilter::supports` holds, and
/// the guarantee of `ChunkCoalescer`.
class RecentKeysFilterTransform : public ICoalescingFilterTransform
{
public:
    RecentKeysFilterTransform(
        SharedHeader header, ColumnNumbers key_columns_, const RecentKeysFilter::Window & window, ChunkCoalescer::Target coalesce);

    String getName() const override { return "RecentKeysFilterTransform"; }

protected:
    void filter(Chunk & chunk) override;

private:
    const ColumnNumbers key_columns;
    RecentKeysFilter recent_keys_filter;
    PaddedPODArray<UInt32> hashes;
    IColumn::Filter keep;
};

}
