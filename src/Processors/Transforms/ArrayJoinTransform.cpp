#include <Processors/Transforms/ArrayJoinTransform.h>
#include <Interpreters/ArrayJoinAction.h>
#include <Core/Field.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

template <typename Container>
Block transformHeaderImpl(const Block & header, const Container & array_join_columns, const NameSet & only_sizes_columns, bool array_join_use_nulls)
{
    auto columns = header.getColumnsWithTypeAndName();
    std::erase_if(columns, [&](const auto & column) { return only_sizes_columns.contains(column.name); });
    ArrayJoinAction::prepare(array_join_columns, columns, array_join_use_nulls);
    Block res{std::move(columns)};
    res.setColumns(res.mutateColumns());
    return res;
}

Block ArrayJoinTransform::transformHeader(const Block & header, const Names & array_join_columns, const NameSet & only_sizes_columns, bool array_join_use_nulls)
{
    return transformHeaderImpl(header, array_join_columns, only_sizes_columns, array_join_use_nulls);
}

ArrayJoinTransform::ArrayJoinTransform(
    SharedHeader header_,
    ArrayJoinActionPtr array_join_,
    bool /*on_totals_*/)
    : IInflatingTransform(header_, std::make_shared<const Block>(transformHeaderImpl(*header_, array_join_->columns, array_join_->only_sizes_columns, array_join_->array_join_use_nulls)))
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
    return Chunk(block.getColumns(), block.rows());
}

}
