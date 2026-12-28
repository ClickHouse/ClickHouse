#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Core/SortDescription.h>
#include <Processors/IProcessor.h>


namespace DB
{

class MergeSorter;

/// Provides the sorting processor lifecycle shared by `MergeSortingTransform` and `FinishSortingTransform`.
class SortingTransform : public IProcessor
{
public:
    /// A nonzero `limit_` allows returning only that many rows from the beginning of the sorted result.
    SortingTransform(SharedHeader header,
        const SortDescription & description_,
        size_t max_merged_block_size_,
        UInt64 limit_,
        bool increase_sort_description_compile_attempts);

    ~SortingTransform() override;

protected:
    Status prepare() final;
    void work() final;

    virtual void consume(Chunk chunk) = 0;
    virtual void generate() = 0;
    virtual void serialize();
    virtual Status prepareSerialize();

    SortDescription description;
    size_t max_merged_block_size;
    const UInt64 limit;

    /// Holds the header without constant columns. Removing constants avoids excessive virtual calls
    /// during sorting and lets temporary files use the `Native` format, which cannot serialize
    /// `ColumnConst`. The original input header supplies their values when output chunks are restored.
    Block header_without_constants;

    /// Marks columns that are constant in the input header and must be removed from incoming chunks.
    VectorWithMemoryTracking<bool> const_columns_to_remove;

    void prepareChunkForBuffering(Chunk & chunk);
    void enrichChunkWithConstants(Chunk & chunk);

    enum class Stage : uint8_t
    {
        Consume = 0,
        Generate,
        Serialize,
    };

    Stage stage = Stage::Consume;

    bool generated_prefix = false;
    Chunk current_chunk;
    Chunk generated_chunk;
    Chunks chunks;

    std::unique_ptr<MergeSorter> merge_sorter;
    Processors processors;

private:
    Status prepareConsume();
    Status prepareGenerate();
};

}
