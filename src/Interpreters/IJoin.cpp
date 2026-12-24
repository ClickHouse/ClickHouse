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

class JoinResultFromChunk : public IJoinResult
{
public:
    explicit JoinResultFromChunk(Chunk chunk_) : chunk(std::move(chunk_)) {}

    std::optional<Chunk> next() override
    {
        return std::exchange(chunk, {});
    }

private:
    std::optional<Chunk> chunk;
};

JoinResultPtr IJoinResult::createFromChunk(Chunk chunk)
{
    return std::make_unique<JoinResultFromChunk>(std::move(chunk));
}

static const JoinSpec & getJoinSpecOf(const IJoin & join)
{
    const auto & spec = join.getTableJoin().getJoinSpec();
    if (!spec)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "{} has no join specification", join.getName());
    return *spec;
}

bool IJoin::addChunk(Chunk, JoinBuildContext)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "{} does not take the right side as chunks", getName());
}

JoinResultPtr IJoin::joinChunk(Chunk)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "{} does not join chunks", getName());
}

void IJoin::setTotals(Chunk chunk)
{
    if (chunk.hasColumns())
        totals = std::move(chunk);
}

Block IJoin::getTotalsBlock() const
{
    const auto & chunk = getTotals();
    if (!chunk)
        return {};
    return getJoinSpecOf(*this).right_header->cloneWithColumns(chunk->getColumns());
}

static Block makeBlock(const Block & header, Chunk chunk)
{
    const size_t num_rows = chunk.getNumRows();
    Block block = header.cloneWithColumns(chunk.detachColumns());
    /// A block takes its number of rows from its columns, so without them it has to be told.
    if (block.columns() == 0)
        block.setRowsWithoutColumns(num_rows);
    return block;
}

Block IJoin::makeLeftBlock(Chunk chunk) const
{
    return makeBlock(*getJoinSpecOf(*this).left_header, std::move(chunk));
}

Block IJoin::makeRightBlock(Chunk chunk) const
{
    return makeBlock(*getJoinSpecOf(*this).right_header, std::move(chunk));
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
