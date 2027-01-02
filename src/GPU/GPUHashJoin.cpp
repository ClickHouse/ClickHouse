#include <GPU/GPUHashJoin.h>

#if USE_GPU

#include <Core/Block.h>
#include <Interpreters/TableJoin.h>
#include <Common/Exception.h>

#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

}

namespace DB::GPU
{

namespace
{

std::vector<int32_t> keyPositions(const Block & header, const Names & keys)
{
    const std::vector<size_t> positions = positionsIn(header, keys, "a join on the GPU");
    return {positions.begin(), positions.end()};
}

GPUChunkPtr keptRowsOf(GPUChunkPtr chunk)
{
    if (chunk->empty())
        return nullptr;
    return chunk->filterMask().keepsAll() ? chunk : chunk->filtered();
}

}

const char * GPUHashJoin::whyNotSupported(const TableJoin & table_join)
{
    if (table_join.kind() != JoinKind::Inner || table_join.strictness() != JoinStrictness::All)
        return "a join other than `ALL INNER JOIN`";
    if (table_join.getJoinExpressionValue() || !table_join.oneDisjunct() || table_join.getMixedJoinExpression())
        return "a join by other than a conjunction of equalities";

    const auto & clause = table_join.getOnlyClause();
    const auto [left_condition, right_condition] = clause.condColumnNames();
    if (clause.key_names_left.empty() || !left_condition.empty() || !right_condition.empty() || !clause.nullsafe_compare_key_indexes.empty())
        return "a join by other than a conjunction of equalities";

    if (table_join.sizeLimits().hasLimits())
        return "a join under `max_rows_in_join` or `max_bytes_in_join`";
    return nullptr;
}

GPUHashJoin::GPUHashJoin(
    std::shared_ptr<const TableJoin> table_join_,
    const Block & left_header,
    const Block & right_header,
    StreamPtr build_stream_)
    : table_join(std::move(table_join_)), build_stream(std::move(build_stream_))
{
    if (const char * reason = whyNotSupported(*table_join))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Not supported on the GPU: {}", reason);
    const auto & keys = table_join->getOnlyClause();
    cudf_hash_join = std::make_unique<CudfHashJoin>(
        keyPositions(left_header, keys.key_names_left), keyPositions(right_header, keys.key_names_right), cuda::stream_ref{build_stream.get()});
}

void GPUHashJoin::addBlockToJoin(GPUChunkPtr chunk)
{
    GPUChunkPtr rows = keptRowsOf(std::move(chunk));
    if (!rows)
        return;

    rows->switchStream(build_stream);
    right_side_chunks.push_back(rows);
    cudf_hash_join->addBlockToJoin(DeviceBlock(rows->columns()));
}

void GPUHashJoin::onBuildPhaseFinish()
{
    cudf_hash_join->onBuildPhaseFinish();
    right_side_chunks.clear();
}

GPUChunkPtr GPUHashJoin::joinBlock(GPUChunkPtr chunk)
{
    const GPUChunkPtr rows = keptRowsOf(std::move(chunk));
    if (!rows)
        return nullptr;

    const std::shared_ptr<const IJoinedBlock> joined{cudf_hash_join->joinBlock(DeviceBlock(rows->columns()), rows->stream())};
    if (!joined)
        return nullptr;

    const DeviceBlock block = joined->block();
    const GPUSpan<DeviceColumnView> & columns = block.getColumns();
    auto result = std::make_shared<GPUChunk>(rows->sharedStream(), columns[0].rows());
    for (const DeviceColumnView & column : columns)
        result->addColumn(column, joined);
    return result;
}

}

#endif
