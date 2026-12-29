#pragma once

#include <algorithm>
#include <atomic>
#include <memory>

namespace DB
{

/// The rows that a `LIMIT` above a join still needs, shared by the streams of the join.
/// It only makes the squashing of the probe input and of the output release rows earlier, it never stops the join.
class JoinLimitHint
{
public:
    /// `limit_` is zero when the number is not known. `output_is_squashed_` tells which transform counts the joined rows:
    /// the squashing of the output, or without it the join itself.
    JoinLimitHint(size_t limit_, size_t num_streams_, bool output_is_squashed_)
        : output_is_squashed(output_is_squashed_), limit(limit_), num_streams(num_streams_)
    {
    }

    void addJoinedRows(size_t rows) { joined_rows.fetch_add(rows, std::memory_order_relaxed); }

    /// A stream that has released `released_rows` holds fewer rows than this: at most as many as it has released, and
    /// at most its share of the rows that the `LIMIT` still needs.
    size_t getMinRowsToRelease(size_t released_rows) const
    {
        size_t rows = released_rows;
        if (const size_t joined = joined_rows.load(std::memory_order_relaxed); joined < limit)
            rows = std::min(rows, (limit - joined) / num_streams);
        return std::max<size_t>(rows, 1);
    }

    const bool output_is_squashed;

private:
    const size_t limit;
    const size_t num_streams;
    std::atomic<size_t> joined_rows = 0;
};

using JoinLimitHintPtr = std::shared_ptr<JoinLimitHint>;

}
