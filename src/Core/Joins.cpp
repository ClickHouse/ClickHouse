#include <Core/Joins.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

const char * toString(JoinKind kind)
{
    switch (kind)
    {
        case JoinKind::Inner: return "INNER";
        case JoinKind::Left: return "LEFT";
        case JoinKind::Right: return "RIGHT";
        case JoinKind::Full: return "FULL";
        case JoinKind::Cross: return "CROSS";
        case JoinKind::Comma: return "COMMA";
        case JoinKind::Paste: return "PASTE";
    }
};

const char * toString(JoinStrictness strictness)
{
    switch (strictness)
    {
        case JoinStrictness::Unspecified: return "UNSPECIFIED";
        case JoinStrictness::RightAny: return "RIGHT_ANY";
        case JoinStrictness::Any: return "ANY";
        case JoinStrictness::All: return "ALL";
        case JoinStrictness::Asof: return "ASOF";
        case JoinStrictness::Semi: return "SEMI";
        case JoinStrictness::Anti: return "ANTI";
    }
}

const char * toString(JoinLocality locality)
{
    switch (locality)
    {
        case JoinLocality::Unspecified: return "UNSPECIFIED";
        case JoinLocality::Local: return "LOCAL";
        case JoinLocality::Global: return "GLOBAL";
    }
}

const char * toString(JoinSetOperation set_operation)
{
    switch (set_operation)
    {
        case JoinSetOperation::None: return "NONE";
        case JoinSetOperation::IntersectDistinct: return "INTERSECT DISTINCT";
        case JoinSetOperation::ExceptDistinct: return "EXCEPT DISTINCT";
    }
}

const char * toString(ASOFJoinInequality asof_join_inequality)
{
    switch (asof_join_inequality)
    {
        case ASOFJoinInequality::None: return "NONE";
        case ASOFJoinInequality::Less: return "LESS";
        case ASOFJoinInequality::Greater: return "GREATER";
        case ASOFJoinInequality::LessOrEquals: return "LESS_OR_EQUALS";
        case ASOFJoinInequality::GreaterOrEquals: return "GREATER_OR_EQUALS";
    }
}

const char * toString(JoinAlgorithm join_algorithm)
{
    switch (join_algorithm)
    {
        case JoinAlgorithm::DEFAULT: return "DEFAULT";
        case JoinAlgorithm::AUTO: return "AUTO";
        case JoinAlgorithm::HASH: return "HASH";
        case JoinAlgorithm::PARTIAL_MERGE: return "PARTIAL_MERGE";
        case JoinAlgorithm::PREFER_PARTIAL_MERGE: return "PREFER_PARTIAL_MERGE";
        case JoinAlgorithm::DIRECT: return "DIRECT";
        case JoinAlgorithm::FULL_SORTING_MERGE: return "FULL_SORTING_MERGE";
        case JoinAlgorithm::PARALLEL_FULL_SORTING_MERGE: return "PARALLEL_FULL_SORTING_MERGE";
        case JoinAlgorithm::SORTED_MERGE: return "SORTED_MERGE";
        case JoinAlgorithm::PARALLEL_SORTED_MERGE: return "PARALLEL_SORTED_MERGE";
        case JoinAlgorithm::GRACE_HASH: return "GRACE_HASH";
        case JoinAlgorithm::INEQUALITY: return "INEQUALITY";
    }
}

const char * toString(JoinOrderAlgorithm join_order_algorithm)
{
    switch (join_order_algorithm)
    {
        case JoinOrderAlgorithm::GREEDY: return "GREEDY";
        case JoinOrderAlgorithm::DPSIZE: return "DPSIZE";
        case JoinOrderAlgorithm::DPSUB: return "DPSUB";
        case JoinOrderAlgorithm::DPHYP:  return "DPHYP";
    }
}

const char * toString(JoinOrderConflictDetector join_order_conflict_detector)
{
    switch (join_order_conflict_detector)
    {
        case JoinOrderConflictDetector::NONE: return "NONE";
        case JoinOrderConflictDetector::CD_A: return "CD-A";
        case JoinOrderConflictDetector::CD_C: return "CD-C";
    }
}

const char * toString(JoinTableSide join_table_side)
{
    switch (join_table_side)
    {
        case JoinTableSide::Left: return "LEFT";
        case JoinTableSide::Right: return "RIGHT";
    }
}

JoinKind reverseJoinKind(JoinKind kind)
{
    if (kind == JoinKind::Right)
        return JoinKind::Left;
    if (kind == JoinKind::Left)
        return JoinKind::Right;
    return kind;
}

void serializeJoinKind(JoinKind kind, WriteBuffer & out)
{
    uint8_t val = uint8_t(kind);
    chassert(val <= JoinKindMax);
    writeIntBinary(val, out);
}

JoinKind deserializeJoinKind(ReadBuffer & in)
{
    uint8_t val = 0;
    readIntBinary(val, in);

    if (val > JoinKindMax)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot convert {} to JoinKind", val);

    return static_cast<JoinKind>(val);
}

void serializeJoinStrictness(JoinStrictness strictness, WriteBuffer & out)
{
    uint8_t val = uint8_t(strictness);
    chassert(val <= JoinStrictnessMax);
    writeIntBinary(val, out);
}

JoinStrictness deserializeJoinStrictness(ReadBuffer & in)
{
    uint8_t val = 0;
    readIntBinary(val, in);

    if (val > JoinStrictnessMax)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot convert {} to JoinStrictness", val);

    return static_cast<JoinStrictness>(val);
}

void serializeJoinLocality(JoinLocality locality, WriteBuffer & out)
{
    uint8_t val = uint8_t(locality);
    chassert(val <= JoinLocalityMax);
    writeIntBinary(val, out);
}
JoinLocality deserializeJoinLocality(ReadBuffer & in)
{
    uint8_t val = 0;
    readIntBinary(val, in);

    if (val > JoinLocalityMax)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot convert {} to JoinLocality", UInt16(val));

    return static_cast<JoinLocality>(val);
}

void serializeJoinSetOperation(JoinSetOperation set_operation, WriteBuffer & out)
{
    uint8_t val = uint8_t(set_operation);
    chassert(val <= JoinSetOperationMax);
    writeIntBinary(val, out);
}

JoinSetOperation deserializeJoinSetOperation(ReadBuffer & in)
{
    uint8_t val = 0;
    readIntBinary(val, in);

    if (val > JoinSetOperationMax)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot convert {} to JoinSetOperation", UInt16(val));

    return static_cast<JoinSetOperation>(val);
}

}
