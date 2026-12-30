#include <Interpreters/BoundJoinPredicate.h>

#include <Common/Exception.h>
#include <Core/Block.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/ExpressionActions.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

void BoundJoinPredicate::validate(const Block & left_header, const Block & right_header) const
{
    if (!actions)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A join predicate has no actions");

    const auto & sample = actions->getSampleBlock();
    if (sample.columns() != 1 || !sample.getByPosition(0).type->canBeUsedInBooleanContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A join predicate must have a single boolean output, got {}", sample.dumpStructure());

    const auto & required_columns = actions->getRequiredColumnsWithTypes();
    if (inputs.size() != required_columns.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "A join predicate has {} sources for its {} inputs", inputs.size(), required_columns.size());

    auto source = inputs.begin();
    for (const auto & required_column : required_columns)
    {
        const Block & header = source->side == JoinTableSide::Left ? left_header : right_header;
        if (source->position >= header.columns())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Input {} of a join predicate reads position {} of the {} header [{}]",
                required_column.name, source->position, toString(source->side), header.dumpNames());

        /// The predicate gets the column under the type that it declares, so a column of another type would be misread.
        const auto & column = header.getByPosition(source->position);
        if (column.name != required_column.name || !column.type->equals(*required_column.type))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Input {} of type {} of a join predicate reads column {} of type {} at position {} of the {} header",
                required_column.name, required_column.type->getName(),
                column.name, column.type->getName(), source->position, toString(source->side));
        ++source;
    }
}

BoundJoinPredicate BoundJoinPredicate::withSwappedSides() const
{
    BoundJoinPredicate swapped = *this;
    for (auto & source : swapped.inputs)
        source.side = source.side == JoinTableSide::Left ? JoinTableSide::Right : JoinTableSide::Left;
    return swapped;
}

}
