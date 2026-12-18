#pragma once

#include <Processors/ISimpleTransform.h>
#include <Interpreters/Cache/QueryResultCache.h>

namespace DB
{

class StreamInQueryResultCacheTransform final : public ISimpleTransform
{
public:
    StreamInQueryResultCacheTransform(
        const Block & header_,
        std::shared_ptr<QueryResultCacheWriter> query_result_cache_writer,
        QueryResultCacheWriter::ChunkType chunk_type);

protected:
    void transform(Chunk & chunk) override;
    Status prepare() override;
    void cancel(CancelReason reason) noexcept override;

public:
    void finalizeWriteInQueryResultCache();

    /// Marks the buffered result as incomplete so that it is not stored in the query result cache.
    void markResultIncomplete() { query_result_cache_writer->markResultIncomplete(); }
    String getName() const override { return "StreamInQueryResultCacheTransform"; }

private:
    const std::shared_ptr<QueryResultCacheWriter> query_result_cache_writer;
    const QueryResultCacheWriter::ChunkType chunk_type;
};

}
