#include <Interpreters/JoinSpec.h>

#include <Common/Exception.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/JoinUtils.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

const ColumnWithTypeAndName & getColumn(const Block & header, size_t position, JoinTableSide side, std::string_view role)
{
    if (position >= header.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "A join {} reads position {} of the {} header [{}]", role, position, toString(side), header.dumpNames());
    return header.getByPosition(position);
}

void validateCondition(const Block & header, std::optional<size_t> position, JoinTableSide side)
{
    if (!position)
        return;

    const auto & column = getColumn(header, *position, side, "condition");
    if (!WhichDataType(removeNullable(column.type)).isUInt8())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The join condition {} of the {} input has type {}", column.name, toString(side), column.type->getName());
}

}

void JoinSpec::validate() const
{
    if (!left_header || !right_header || !result_header)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A join specification has no header");

    const bool has_no_condition = isCrossOrComma(kind) || isPaste(kind);
    if (has_no_condition && !clauses.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A {} JOIN has keys", toString(kind));

    if (clauses.empty() && (mixed || asof != ASOFJoinInequality::None))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A {} JOIN without keys has a condition on pairs of rows", toString(kind));

    const bool is_asof = strictness == JoinStrictness::Asof;
    if (is_asof != (asof != ASOFJoinInequality::None) || (is_asof && clauses.size() != 1))
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "A {} JOIN has the ASOF inequality {} and {} clauses", toString(strictness), toString(asof), clauses.size());

    /// `INTERSECT DISTINCT` is `INNER ANY`. `EXCEPT DISTINCT` is `LEFT ANTI`, or `RIGHT ANTI` after a swap of the inputs.
    const bool is_valid_set_operation = set_operation == JoinSetOperation::None
        || (set_operation == JoinSetOperation::IntersectDistinct && kind == JoinKind::Inner && strictness == JoinStrictness::Any)
        || (set_operation == JoinSetOperation::ExceptDistinct && strictness == JoinStrictness::Anti
            && (kind == JoinKind::Left || kind == JoinKind::Right));
    if (!is_valid_set_operation)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "A {} {} JOIN cannot execute the set operation {}", toString(strictness), toString(kind), toString(set_operation));

    for (const auto & clause : clauses)
    {
        if (clause.keys.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A join clause has no keys");

        /// The last key of an `ASOF` join is the inequality.
        if (is_asof && clause.keys.back().null_safe)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The inequality of an ASOF JOIN is a null-safe comparison");

        for (const auto & key : clause.keys)
        {
            const auto & left = getColumn(*left_header, key.left, JoinTableSide::Left, "key");
            const auto & right = getColumn(*right_header, key.right, JoinTableSide::Right, "key");

            if (!JoinCommon::getComparisonTypeOfKey(left.type)->equals(*JoinCommon::getComparisonTypeOfKey(right.type)))
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The join keys {} of type {} and {} of type {} have no common comparison type",
                    left.name, left.type->getName(), right.name, right.type->getName());
        }

        validateCondition(*left_header, clause.left_condition, JoinTableSide::Left);
        validateCondition(*right_header, clause.right_condition, JoinTableSide::Right);
    }

    if (mixed)
        mixed->validate(*left_header, *right_header);

    if (outputs.size() != result_header->columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "A join has {} sources for the {} columns of its result [{}]",
            outputs.size(), result_header->columns(), result_header->dumpNames());

    for (size_t i = 0; i < outputs.size(); ++i)
    {
        const auto & source = outputs[i];
        const Block & header = source.side == JoinTableSide::Left ? *left_header : *right_header;
        const auto & column = getColumn(header, source.position, source.side, "output");
        const auto & result = result_header->getByPosition(i);
        if (column.name != result.name || !column.type->equals(*result.type))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The join output {} of type {} at position {} reads column {} of type {} of the {} input",
                result.name, result.type->getName(), i, column.name, column.type->getName(), toString(source.side));
    }
}

}
