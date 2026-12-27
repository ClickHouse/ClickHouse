#pragma once

#include <Interpreters/Context_fwd.h>
#include <vector>
#include <Processors/Chunk.h>
#include <Processors/QueryPlan/ITransformingStep.h>

namespace DB
{

class IStorage;
using StoragePtr = std::shared_ptr<IStorage>;

using ColumnIdentifier = std::string;
using ColumnIdentifiers = std::vector<ColumnIdentifier>; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- a column name list, interchangeable with `Names`

struct ChunkBuffer;
using ChunkBufferPtr = std::shared_ptr<ChunkBuffer>;

/** Save data to ChunkBuffer to be read later by ReadFromCommonBufferStep.
  * Used to implement result buffering for common subplan.
  */
class SaveSubqueryResultToBufferStep : public ITransformingStep
{
public:
    SaveSubqueryResultToBufferStep(
        const SharedHeader & header_,
        ColumnIdentifiers columns_to_save_,
        ChunkBufferPtr chunk_buffer_);

    [[nodiscard]] String getName() const override { return "SaveSubqueryResultToBuffer"; }

    /// The steps that save and read the same rows have the same buffer.
    [[nodiscard]] const ChunkBufferPtr & getChunkBuffer() const { return chunk_buffer; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    void updateOutputHeader() override
    {
        output_header = input_headers.front();
    }

private:
    ColumnIdentifiers columns_to_save;
    ChunkBufferPtr chunk_buffer;
};

}
