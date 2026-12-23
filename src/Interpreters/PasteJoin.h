#pragma once

#include <Interpreters/IJoin.h>
#include <Interpreters/JoinParameters.h>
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
    explicit PasteJoin(JoinParametersPtr parameters_)
        : parameters(parameters_)
    {
        if (!isPaste(parameters->spec->kind))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "PasteJoin expects PASTE JOIN, got {}", toString(parameters->spec->kind));

        if (!isSupported(*parameters))
            throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "PasteJoin doesn't support specified query");

        LOG_TRACE(getLogger("PasteJoin"), "Will use paste join");
    }

    [[nodiscard]] std::string getName() const override { return "PasteJoin"; }

    [[nodiscard]] std::string getAlgorithm() const override { return "PASTE"; }
    [[nodiscard]] const JoinParameters & getParameters() const override { return *parameters; }
    [[nodiscard]] VectorWithMemoryTracking<JoinColumnSource> getResultSources() const override
    {
        return getConcatenatedResultSources();
    }

    /// The left and right blocks are concatenated side by side by row position.
    [[nodiscard]] bool preservesLeftBlockOrder() const override { return true; }

    static bool isSupported(const JoinParameters & parameters)
    {
        bool support_storage = !parameters.hasPreparedStorage();

        bool check_strictness = parameters.spec->strictness == JoinStrictness::All;

        bool if_has_keys = parameters.spec->clauses.empty();

        return support_storage && check_strictness && if_has_keys;
    }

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

    [[nodiscard]] ChunksStreamPtr getNonJoinedChunks(UInt64 /* max_block_size */) const override
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "PasteJoin::getNonJoinedChunks should not be called");
    }

    /// Left and right streams have the same priority and are processed simultaneously
    [[nodiscard]] JoinPipelineType pipelineType() const override { return JoinPipelineType::YShaped; }

private:
    JoinParametersPtr parameters;
};

}
