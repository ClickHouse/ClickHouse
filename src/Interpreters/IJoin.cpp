#include <Interpreters/IJoin.h>

#include <Interpreters/JoinSpec.h>
#include <Interpreters/TableJoin.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

JoinBuildContext JoinBuildContext::forStream(size_t stream, size_t num_streams)
{
    if (stream >= num_streams || num_streams > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Build stream {} of {} is out of range", stream, num_streams);
    return JoinBuildContext(static_cast<UInt32>(stream), static_cast<UInt32>(num_streams), /*join_checks_limits_=*/true);
}

class JoinResultFromBlock : public IJoinResult
{
public:
    explicit JoinResultFromBlock(Block block_) : block(std::move(block_)) {}

    JoinResultBlock next() override
    {
        return {std::move(block), nullptr, true};
    }

private:
    Block block;
};

JoinResultPtr IJoinResult::createFromBlock(Block block)
{
    return std::make_unique<JoinResultFromBlock>(std::move(block));
}

VectorWithMemoryTracking<JoinColumnSource> IJoin::getConcatenatedResultSources(const Block & result_header, size_t right_columns)
{
    if (result_header.columns() < right_columns)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The result [{}] of a join does not have the {} columns of the right header", result_header.dumpNames(), right_columns);

    const size_t left_columns = result_header.columns() - right_columns;
    VectorWithMemoryTracking<JoinColumnSource> sources;
    sources.reserve(result_header.columns());
    for (size_t position = 0; position < left_columns; ++position)
        sources.push_back({JoinTableSide::Left, position});
    for (size_t position = 0; position < right_columns; ++position)
        sources.push_back({JoinTableSide::Right, position});
    return sources;
}

/// The names of the two input headers are unique together, so a name finds the column of a result that keeps them.
VectorWithMemoryTracking<JoinColumnSource> IJoin::getResultSources(const Block & result_header) const
{
    const auto & spec = getTableJoin().getJoinSpec();
    if (!spec)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "{} has no join specification", getName());

    VectorWithMemoryTracking<JoinColumnSource> sources;
    sources.reserve(result_header.columns());
    for (const auto & column : result_header)
    {
        if (const auto position = spec->left_header->findPositionByName(column.name))
            sources.push_back({JoinTableSide::Left, *position});
        else
            sources.push_back({JoinTableSide::Right, spec->right_header->getPositionByName(column.name)});
    }
    return sources;
}

}
