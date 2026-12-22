#pragma once


#include <Core/Block.h>

#include <Interpreters/IJoin.h>
#include <Interpreters/TableJoin.h>

#include <atomic>

#include <QueryPipeline/SizeLimits.h>

#include <Interpreters/IKeyValueEntity.h>
#include <Storages/IStorage_fwd.h>

namespace DB
{

class NotJoinedBlocks;

class DirectKeyValueJoin : public IJoin
{
public:
    DirectKeyValueJoin(
        std::shared_ptr<TableJoin> table_join_,
        const Block & right_sample_block_,
        std::shared_ptr<const IKeyValueEntity> storage_,
        const Block & right_sample_block_with_storage_column_names_);

    std::string getName() const override { return "DirectKeyValueJoin"; }

    std::string getAlgorithm() const override { return toString(JoinAlgorithm::DIRECT); }
    const TableJoin & getTableJoin() const override { return *table_join; }
    VectorWithMemoryTracking<JoinColumnSource> getResultSources() const override { return getConcatenatedResultSources(); }

    /// Each left row's key is looked up once and the row is emitted in input order.
    bool preservesLeftBlockOrder() const override { return true; }

    JoinResultPtr joinChunk(Chunk chunk) override;

    size_t getTotalRowCount() const override { return 0; }

    size_t getTotalByteCount() const override { return 0; }

    StepAnalysisReport getAnalysisReport() const override;

    bool alwaysReturnsEmptySet() const override { return false; }

    JoinPipelineType pipelineType() const override { return JoinPipelineType::FilledRight; }

    ChunksStreamPtr getNonJoinedChunks(UInt64) const override { return nullptr; }

private:
    std::shared_ptr<TableJoin> table_join;
    std::shared_ptr<const IKeyValueEntity> storage;
    Block right_sample_block;
    Block right_sample_block_with_storage_column_names;
    Block sample_block_with_columns_to_add;
    /// The key of the only equality: its position in a left block and in `right_sample_block`.
    size_t left_key_position = 0;
    size_t right_key_position = 0;
    LoggerPtr log;

    std::atomic<UInt64> left_rows_total{0};
    std::atomic<UInt64> left_rows_matched{0};
};

}
