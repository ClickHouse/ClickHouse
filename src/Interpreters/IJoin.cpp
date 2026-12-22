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

static const JoinSpec & getJoinSpecOf(const IJoin & join)
{
    const auto & spec = join.getTableJoin().getJoinSpec();
    if (!spec)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "{} has no join specification", join.getName());
    return *spec;
}

VectorWithMemoryTracking<JoinColumnSource> IJoin::getConcatenatedResultSources() const
{
    const auto & spec = getJoinSpecOf(*this);
    const size_t left_columns = spec.left_header->columns();
    const size_t right_columns = spec.right_header->columns();

    VectorWithMemoryTracking<JoinColumnSource> sources;
    sources.reserve(left_columns + right_columns);
    for (size_t position = 0; position < left_columns; ++position)
        sources.push_back({JoinTableSide::Left, position});
    for (size_t position = 0; position < right_columns; ++position)
        sources.push_back({JoinTableSide::Right, position});
    return sources;
}

Block IJoin::getResultHeader() const
{
    const auto & spec = getJoinSpecOf(*this);

    ColumnsWithTypeAndName columns;
    for (const auto & source : getResultSources())
    {
        const auto & header = source.side == JoinTableSide::Left ? *spec.left_header : *spec.right_header;
        const auto & column = header.getByPosition(source.position);
        /// A join returns full columns, and a header of the specification can have a constant or no column.
        columns.emplace_back(column.type->createColumn(), column.type, column.name);
    }
    return Block(std::move(columns));
}

}
