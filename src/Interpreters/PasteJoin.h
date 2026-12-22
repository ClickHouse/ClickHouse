#pragma once

#include <Interpreters/IJoin.h>
#include <Interpreters/TableJoin.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Common/logger_useful.h>
#include <Poco/Logger.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

/// Dummy class, actual joining is done by MergeTransform
class PasteJoin : public IJoin
{
public:
    explicit PasteJoin(std::shared_ptr<TableJoin> table_join_, SharedHeader & right_sample_block_)
        : table_join(table_join_)
        , right_sample_header(right_sample_block_)
    {
        if (!isPaste(table_join->kind()))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "PasteJoin expects PASTE JOIN, got {}", toString(table_join->kind()));

        LOG_TRACE(getLogger("PasteJoin"), "Will use paste join");
    }

    [[nodiscard]] std::string getName() const override { return "PasteJoin"; }

    [[nodiscard]] std::string getAlgorithm() const override { return "PASTE"; }
    [[nodiscard]] const TableJoin & getTableJoin() const override { return *table_join; }
    [[nodiscard]] VectorWithMemoryTracking<JoinColumnSource> getResultSources(const Block & result_header) const override
    {
        return getConcatenatedResultSources(result_header, right_sample_header->columns());
    }

    /// The left and right blocks are concatenated side by side by row position.
    [[nodiscard]] bool preservesLeftBlockOrder() const override { return true; }

    bool addBlockToJoin(const Block & /* block */, size_t /* num_rows */, JoinBuildContext /* context */) override
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "PasteJoin::addBlockToJoin should not be called");
    }

    static bool isSupported(const std::shared_ptr<TableJoin> & table_join)
    {
        bool support_storage = !table_join->isSpecialStorage();

        bool check_strictness = table_join->strictness() == JoinStrictness::All;

        bool if_has_keys = table_join->getClauses().empty();

        return support_storage && check_strictness && if_has_keys;
    }

    void checkTypesOfKeys(const Block & /*left_block*/) const override
    {
        if (!isSupported(table_join))
            throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "PasteJoin doesn't support specified query");
    }

    /// Used just to get result header
    JoinResultPtr joinBlock(Block block) override
    {
        for (const auto & col : *right_sample_header)
            block.insert(col);
        return IJoinResult::createFromBlock(materializeBlock(block).cloneEmpty());
    }

    void setTotals(const Block & block) override { totals = block; }
    [[nodiscard]] const Block & getTotals() const override { return totals; }

    [[nodiscard]] size_t getTotalRowCount() const override
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "PasteJoin::getTotalRowCount should not be called");
    }

    [[nodiscard]] size_t getTotalByteCount() const override
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "PasteJoin::getTotalByteCount should not be called");
    }

    [[nodiscard]] bool alwaysReturnsEmptySet() const override { return false; }

    [[nodiscard]] StepAnalysisReport getAnalysisReport() const override { return {}; }

    [[nodiscard]] IBlocksStreamPtr
    getNonJoinedBlocks(const Block & /* left_sample_block */, const Block & /* result_sample_block */, UInt64 /* max_block_size */) const override
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "PasteJoin::getNonJoinedBlocks should not be called");
    }

    /// Left and right streams have the same priority and are processed simultaneously
    [[nodiscard]] JoinPipelineType pipelineType() const override { return JoinPipelineType::YShaped; }

private:
    std::shared_ptr<TableJoin> table_join;
    SharedHeader right_sample_header;
    Block totals;
};

}
