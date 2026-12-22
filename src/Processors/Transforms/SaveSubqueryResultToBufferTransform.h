#pragma once

#include <Processors/ISimpleTransform.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

class IStorage;
using StoragePtr = std::shared_ptr<IStorage>;

struct ChunkBuffer;
using ChunkBufferPtr = std::shared_ptr<ChunkBuffer>;

/** Save data to ChunkBuffer to be read later by ReadFromCommonBufferSource.
  * Used to implement result buffering for common subplan.
  */
class SaveSubqueryResultToBufferTransform final : public ISimpleTransform
{
public:
    SaveSubqueryResultToBufferTransform(
        SharedHeader header_,
        ChunkBufferPtr chunk_buffer_,
        const VectorWithMemoryTracking<size_t> & columns_to_save_indices_
    );

    String getName() const override { return "SaveSubqueryResultToBuffer"; }
    void transform(Chunk & chunk) override;

    void onFinish() override;

protected:
    Status prepareOnOutputFinished() override;

private:
    ChunkBufferPtr chunk_buffer;
    VectorWithMemoryTracking<size_t> columns_to_save_indices;
    bool finished = false;
};

}
