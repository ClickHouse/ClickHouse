#include <Processors/Transforms/ArrayJoinTransform.h>
#include <Interpreters/ArrayJoinAction.h>
#include <Core/Field.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

Block ArrayJoinTransform::transformHeader(const Block & header, const Names & array_join_columns, const NameSet & only_sizes_columns)
{
    return ArrayJoinAction::transformHeader(header, NameSet(array_join_columns.begin(), array_join_columns.end()), only_sizes_columns);
}

ArrayJoinTransform::ArrayJoinTransform(
    SharedHeader header_,
    ArrayJoinActionPtr array_join_,
    bool /*on_totals_*/)
    : IInflatingTransform(header_, std::make_shared<const Block>(ArrayJoinAction::transformHeader(*header_, array_join_->columns, array_join_->only_sizes_columns)))
    , array_join(std::move(array_join_))
{
}

void ArrayJoinTransform::consume(Chunk chunk)
{
    auto block = getInputPort().getHeader().cloneWithColumns(chunk.detachColumns());
    result_iterator = array_join->execute(block);
}


bool ArrayJoinTransform::canGenerate()
{
    return result_iterator && result_iterator->hasNext();
}

Chunk ArrayJoinTransform::generate()
{
    if (!canGenerate())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't generate chunk in ArrayJoinTransform");

    auto block = result_iterator->next();
    return Chunk(block.getColumns(), block.columns() ? block.rows() : result_iterator->getLastRows());
}

}
