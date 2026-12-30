#include <Processors/Transforms/DeduplicationTokenTransforms.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/SipHash.h>
#include <Core/Streaming/StreamPieceInfo.h>
#include <Interpreters/InsertDeduplication.h>
#include <Interpreters/InsertDependenciesBuilder.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Common/Logger.h>
#include <Common/ErrorCodes.h>
#include <Common/logger_useful.h>
#include <Core/SettingsEnums.h>
#include <fmt/ranges.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
};


RestoreChunkInfosTransform::RestoreChunkInfosTransform(Chunk::ChunkInfoCollection chunk_infos_, SharedHeader header_)
    : ISimpleTransform(header_, header_, true)
    , chunk_infos(std::move(chunk_infos_))
{
}


void RestoreChunkInfosTransform::transform(Chunk & chunk)
{
    if (auto info = chunk.getChunkInfos().get<DeduplicationInfo>())
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Chunk already has DeduplicationInfo when restoring chunk infos, existing deduplication info debug: {}, restoring chunk infos: {}",
            info->debug(),
            chunk_infos.debug());
    }

    auto old_infos = std::move(chunk.getChunkInfos());
    chunk.setChunkInfos(chunk_infos.clone());
    chunk.getChunkInfos().appendIfUniq(std::move(old_infos));

    LOG_TEST(getLogger("RestoreChunks"), "Restoring chunk infos, result: {}",
        chunk.getChunkInfos().debug());
}


UpdateDeduplicationInfoWithViewIDTransform::UpdateDeduplicationInfoWithViewIDTransform(StorageIDMaybeEmpty view_id_, SharedHeader header_)
    : ISimpleTransform(header_, header_, true)
    , view_id(std::move(view_id_))
{
}


void UpdateDeduplicationInfoWithViewIDTransform::transform(Chunk & chunk)
{
    auto info = chunk.getChunkInfos().getSafe<DeduplicationInfo>();
    info->setViewID(view_id);
    info->setViewBlockNumber(block_number++);
}


SelectPartitionTransform::SelectPartitionTransform(std::string partition_id_, StorageMetadataPtr metadata_snapshot_, ContextPtr contex_, SharedHeader header_)
    : ISimpleTransform(header_, header_, true)
    , partition_id(std::move(partition_id_))
    , metadata_snapshot(std::move(metadata_snapshot_))
    , context(std::move(contex_))
{
}


void SelectPartitionTransform::transform(Chunk & chunk)
{
    auto rows_in_source_chunk = chunk.getNumRows();

    auto block = getInputPort().getHeader().cloneWithColumns(chunk.detachColumns());

    size_t max_parts = 0; // do not limit here part count
    BlocksWithPartition part_blocks = MergeTreeDataWriter::splitBlockIntoParts(std::move(block), max_parts, metadata_snapshot, context);

    VectorWithMemoryTracking<std::string> all_partitions;
    for (const auto & current_block : part_blocks)
        all_partitions.push_back(current_block.partition_id + "size=" + DB::toString(current_block.block->rows()));

    Chunk result_chunk;
    for (auto & current_block : part_blocks)
    {
        if (current_block.partition_id == partition_id)
        {
            result_chunk = Chunk(current_block.block->getColumns(), current_block.block->rows());
            result_chunk.setChunkInfos(std::move(chunk.getChunkInfos()));
            break;
        }
    }

    LOG_DEBUG(getLogger("Deduplication::SelectPartitionTransform"),
        "Selecting partition '{}' with {} rows from chunk with rows {}, total partitions in chunk: {}, partitions: {}",
        partition_id,
        result_chunk.getNumRows(),
        rows_in_source_chunk,
        all_partitions.size(),
        fmt::join(all_partitions, ","));

    result_chunk.getChunkInfos().appendIfUniq(std::move(chunk.getChunkInfos()));

    chunk = std::move(result_chunk);
}


AddDeduplicationInfoTransform::AddDeduplicationInfoTransform(
    SharedHeader header_)
    : ISimpleTransform(header_, header_, true)
{
}


AddDeduplicationInfoTransform::AddDeduplicationInfoTransform(
    InsertDependenciesBuilderConstPtr insert_dependencies_,
    StorageIDMaybeEmpty root_view_id_,
    std::string user_token_,
    SharedHeader header_,
    bool token_from_stream_pieces_)
    : ISimpleTransform(header_, header_, true)
    , insert_dependencies(std::move(insert_dependencies_))
    , root_view_id(std::move(root_view_id_))
    , user_token(std::move(user_token_))
    , token_from_stream_pieces(token_from_stream_pieces_)
{
}


void AddDeduplicationInfoTransform::transform(Chunk & chunk)
{
    const bool has_deduplication_info = chunk.getChunkInfos().has<DeduplicationInfo>();
    if (token_from_stream_pieces)
    {
        const auto piece = chunk.getChunkInfos().extract<StreamPieceInfo>();
        if (!piece || has_deduplication_info)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "The query does not keep the pieces of the rows read from its source, so its result cannot be deduplicated. "
                "Only expressions and filters over the rows of the source are supported");

        const auto token = user_token + ":" + piece->token;
        if (!stream_piece_tokens.insert(sipHash128(token.data(), token.size())).second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A piece of the source came twice, token {}", token);

        /// Like an asynchronous insert: the token describes its rows and nothing else, however the chunks are squashed.
        auto info = DeduplicationInfo::create(/*async_insert_=*/ true);
        info->setUserToken(token, chunk.getNumRows());
        chunk.getChunkInfos().add(info);
    }
    else if (!has_deduplication_info)
    {
        auto info = DeduplicationInfo::create(false);
        info->setUserToken(user_token, chunk.getNumRows());
        chunk.getChunkInfos().add(info);
    }

    auto info = chunk.getChunkInfos().getSafe<DeduplicationInfo>();
    info->setInsertDependencies(insert_dependencies);
    if (info->getVisitedViews().empty())
    {
        info->setRootViewID(root_view_id);
        info->setSourceBlockNumber(block_number++);
    }
    info->updateOriginalBlock(chunk, getInputPort().getSharedHeader());
}
}
