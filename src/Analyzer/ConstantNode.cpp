#include <algorithm>
#include <cstdint>
#include <Analyzer/ConstantNode.h>

#include <Analyzer/FunctionNode.h>
#include <Analyzer/Utils.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <DataTypes/DataTypeNullable.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Common/FieldVisitorToString.h>
#include <DataTypes/FieldToDataType.h>
#include <DataTypes/Utils.h>
#include <Common/DateLUTImpl.h>
#include <Common/SipHash.h>
#include <DataTypes/DataTypeDateTime64.h>

#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>

#include <DataTypes/IDataType.h>

#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTFunction.h>

#include <Interpreters/convertFieldToType.h>

#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/TimezoneMixin.h>
#include <DataTypes/TypeTree.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <IO/WriteBufferFromString.h>

#include <algorithm>
#include <limits>
#include <mutex>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

constexpr size_t min_deferred_tuple_size = 32;

template <typename T>
bool holdsInteger(const Field & value)
{
    if constexpr (std::is_unsigned_v<T>)
        return value.getType() == Field::Types::UInt64 && value.safeGet<UInt64>() <= std::numeric_limits<T>::max();
    else
        return value.getType() == Field::Types::Int64 && value.safeGet<Int64>() >= std::numeric_limits<T>::min()
            && value.safeGet<Int64>() <= std::numeric_limits<T>::max();
}

bool isTypeOfLiteral(const Field & value, const DataTypePtr & type)
{
    /// `Bool` is written as `true` or `false`.
    if (type->hasCustomName())
        return isBool(type) && holdsInteger<UInt8>(value) && value.safeGet<UInt64>() <= 1;

    /// The parser gives an integer the smallest type that holds it, a signed one only if it is negative.
    const bool is_negative = value.getType() == Field::Types::Int64 && value.safeGet<Int64>() < 0;

    switch (type->getTypeId())
    {
        case TypeIndex::UInt8: return holdsInteger<UInt8>(value);
        case TypeIndex::UInt16: return holdsInteger<UInt16>(value) && !holdsInteger<UInt8>(value);
        case TypeIndex::UInt32: return holdsInteger<UInt32>(value) && !holdsInteger<UInt16>(value);
        case TypeIndex::UInt64: return holdsInteger<UInt64>(value) && !holdsInteger<UInt32>(value);
        case TypeIndex::Int8: return is_negative && holdsInteger<Int8>(value);
        case TypeIndex::Int16: return is_negative && holdsInteger<Int16>(value) && !holdsInteger<Int8>(value);
        case TypeIndex::Int32: return is_negative && holdsInteger<Int32>(value) && !holdsInteger<Int16>(value);
        case TypeIndex::Int64: return is_negative && !holdsInteger<Int32>(value);
        case TypeIndex::Float64: return value.getType() == Field::Types::Float64;
        case TypeIndex::String: return value.getType() == Field::Types::String;
        case TypeIndex::Nullable: return type->onlyNull() && value.isNull();
        case TypeIndex::Tuple:
        {
            checkStackSize();

            const auto & tuple_type = assert_cast<const DataTypeTuple &>(*type);
            if (tuple_type.hasExplicitNames() || value.getType() != Field::Types::Tuple)
                return false;
            return std::ranges::equal(value.safeGet<Tuple>(), tuple_type.getElements(), isTypeOfLiteral);
        }
        default: return false;
    }
}

/// Whether the size-1 column of `type` built from `value` holds exactly `value`, i.e. `convertFieldToType` leaves it
/// unchanged: an integer of the same signedness that fits (not `Bool`), or a `String`.
bool isPlainElement(const Field & value, const IDataType & type)
{
    if (type.hasCustomName())
        return false;

    switch (type.getTypeId())
    {
        case TypeIndex::UInt8: return holdsInteger<UInt8>(value);
        case TypeIndex::UInt16: return holdsInteger<UInt16>(value);
        case TypeIndex::UInt32: return holdsInteger<UInt32>(value);
        case TypeIndex::UInt64: return value.getType() == Field::Types::UInt64;
        case TypeIndex::Int8: return holdsInteger<Int8>(value);
        case TypeIndex::Int16: return holdsInteger<Int16>(value);
        case TypeIndex::Int32: return holdsInteger<Int32>(value);
        case TypeIndex::Int64: return value.getType() == Field::Types::Int64;
        case TypeIndex::String: return value.getType() == Field::Types::String;
        default: return false;
    }
}

/// The values of the tuple `value` of `type` as one column with a row per element (see `ConstantNode::tryGetDeferredValues`),
/// if the column of `type` built from `value` holds exactly them: there are many elements, each is plain, and either
/// all are strings, or all are integers that are unsigned or fit `Int64`. Else nullptr.
ColumnPtr tryMakeDeferredValues(const Field & value, const IDataType & type)
{
    if (value.getType() != Field::Types::Tuple)
        return nullptr;

    const auto & elements = value.safeGet<Tuple>();
    if (elements.size() < min_deferred_tuple_size)
        return nullptr;

    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(&type);
    if (!tuple_type || tuple_type->hasCustomName() || tuple_type->getElements().size() != elements.size())
        return nullptr;

    const auto & element_types = tuple_type->getElements();
    bool has_string = false;
    bool has_integer = false;
    bool has_signed = false;
    bool has_unsigned_above_int64 = false;
    for (size_t i = 0; i < elements.size(); ++i)
    {
        const auto & element = elements[i];
        if (!isPlainElement(element, *element_types[i]))
            return nullptr;

        if (element.getType() == Field::Types::String)
        {
            has_string = true;
            continue;
        }

        has_integer = true;
        if (element.getType() == Field::Types::Int64)
            has_signed = true;
        else if (element.safeGet<UInt64>() > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
            has_unsigned_above_int64 = true;
    }

    /// Such mixed lists are rare: their column is built right away.
    if ((has_string && has_integer) || (has_signed && has_unsigned_above_int64))
        return nullptr;

    if (has_string)
    {
        size_t total_size = 0;
        for (const auto & element : elements)
            total_size += element.safeGet<String>().size();

        auto column = ColumnString::create();
        column->getOffsets().reserve(elements.size());
        column->getChars().reserve(total_size);
        for (const auto & element : elements)
        {
            const auto & string = element.safeGet<String>();
            column->insertData(string.data(), string.size());
        }
        return column;
    }

    if (!has_signed)
    {
        auto column = ColumnUInt64::create();
        auto & data = column->getData();
        data.reserve(elements.size());
        for (const auto & element : elements)
            data.push_back(element.safeGet<UInt64>());
        return column;
    }

    auto column = ColumnInt64::create();
    auto & data = column->getData();
    data.reserve(elements.size());
    for (const auto & element : elements)
    {
        if (element.getType() == Field::Types::Int64)
            data.push_back(element.safeGet<Int64>());
        else
            data.push_back(static_cast<Int64>(element.safeGet<UInt64>()));
    }
    return column;
}

/// Calls `f(i, element)` for every element `i` of the deferred `values`, with the element as the C++ type of
/// `element_types[i]` (`std::string_view` for `String`).
template <typename F>
void forEachDeferredElement(const IColumn & values, const DataTypes & element_types, F && f)
{
    chassert(values.size() == element_types.size());

    if (const auto * strings = typeid_cast<const ColumnString *>(&values))
    {
        for (size_t i = 0; i < element_types.size(); ++i)
            f(i, strings->getDataAt(i));
        return;
    }

    auto for_each_integer = [&](const auto & data)
    {
        for (size_t i = 0; i < element_types.size(); ++i)
        {
            switch (element_types[i]->getTypeId())
            {
                case TypeIndex::UInt8: f(i, static_cast<UInt8>(data[i])); break;
                case TypeIndex::UInt16: f(i, static_cast<UInt16>(data[i])); break;
                case TypeIndex::UInt32: f(i, static_cast<UInt32>(data[i])); break;
                case TypeIndex::UInt64: f(i, static_cast<UInt64>(data[i])); break;
                case TypeIndex::Int8: f(i, static_cast<Int8>(data[i])); break;
                case TypeIndex::Int16: f(i, static_cast<Int16>(data[i])); break;
                case TypeIndex::Int32: f(i, static_cast<Int32>(data[i])); break;
                case TypeIndex::Int64: f(i, static_cast<Int64>(data[i])); break;
                default:
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR, "Unexpected element type {} of a deferred constant", element_types[i]->getName());
            }
        }
    };

    if (const auto * unsigned_values = typeid_cast<const ColumnUInt64 *>(&values))
        for_each_integer(unsigned_values->getData());
    else
        for_each_integer(assert_cast<const ColumnInt64 &>(values).getData());
}

template <typename T>
constexpr bool is_string_element = std::is_same_v<T, std::string_view>;

const DataTypes & getElementTypes(const DataTypePtr & type)
{
    return assert_cast<const DataTypeTuple &>(*type).getElements();
}

/// The `Tuple` `Field` of the parsed literal: an unsigned element is a `UInt64`, a signed one an `Int64`.
Field deferredValuesToField(const IColumn & values, const DataTypePtr & type)
{
    Tuple elements;
    elements.reserve(values.size());
    forEachDeferredElement(values, getElementTypes(type), [&]<typename T>(size_t, T element)
    {
        if constexpr (is_string_element<T>)
            elements.emplace_back(element);
        else if constexpr (std::is_unsigned_v<T>)
            elements.emplace_back(static_cast<UInt64>(element));
        else
            elements.emplace_back(static_cast<Int64>(element));
    });
    return elements;
}

/// The same text as `FieldVisitorToString` of `deferredValuesToField`.
String deferredValuesToString(const IColumn & values, const DataTypePtr & type)
{
    chassert(values.size() > 1);
    WriteBufferFromOwnString buf;
    buf << '(';
    forEachDeferredElement(values, getElementTypes(type), [&]<typename T>(size_t i, T element)
    {
        if (i != 0)
            buf << ", ";
        if constexpr (is_string_element<T>)
            writeQuoted(element, buf);
        else if constexpr (std::is_unsigned_v<T>)
            writeQuoted(static_cast<UInt64>(element), buf);
        else
            writeQuoted(static_cast<Int64>(element), buf);
    });
    buf << ')';
    return buf.str();
}

/// The `ColumnConst(ColumnTuple)` with a size-1 column per element, as `createColumnConst` of `deferredValuesToField` builds it.
ConstantValue materializeDeferredValues(const IColumn & values, const DataTypePtr & type)
{
    const auto & element_types = getElementTypes(type);
    MutableColumns columns;
    columns.reserve(element_types.size());
    forEachDeferredElement(values, element_types, [&]<typename T>(size_t i, T element)
    {
        auto column = element_types[i]->createColumn();
        if constexpr (is_string_element<T>)
            column->insertData(element.data(), element.size());
        else
            assert_cast<ColumnVector<T> &>(*column).getData().push_back(element);
        columns.push_back(std::move(column));
    });
    return ConstantValue{ColumnConst::create(ColumnTuple::create(std::move(columns)), 1), type};
}

template <typename T>
void updateHashWithBytes(SipHash & hash, T value)
{
    hash.update(reinterpret_cast<const char *>(&value), sizeof(value));
}

/// Feeds `hash` exactly what `updateHashFast` of the materialized column feeds: it hashes its size-1 element columns
/// in order, the value bytes for `ColumnVector`, the offset and the characters for `ColumnString`.
void updateHashOfDeferredValues(SipHash & hash, const IColumn & values, const DataTypePtr & type)
{
    forEachDeferredElement(values, getElementTypes(type), [&]<typename T>(size_t, T element)
    {
        if constexpr (is_string_element<T>)
        {
            updateHashWithBytes(hash, static_cast<IColumn::Offset>(element.size()));
            hash.update(element.data(), element.size());
        }
        else
            updateHashWithBytes(hash, element);
    });
}

/// For values of equal tuple types: they have the same column type, and each element the same type.
bool deferredValuesEqual(const IColumn & lhs, const IColumn & rhs)
{
    if (lhs.size() != rhs.size())
        return false;
    if (const auto * lhs_strings = typeid_cast<const ColumnString *>(&lhs))
    {
        const auto & rhs_strings = assert_cast<const ColumnString &>(rhs);
        return lhs_strings->getOffsets() == rhs_strings.getOffsets() && lhs_strings->getChars() == rhs_strings.getChars();
    }
    if (const auto * lhs_unsigned = typeid_cast<const ColumnUInt64 *>(&lhs))
        return lhs_unsigned->getData() == assert_cast<const ColumnUInt64 &>(rhs).getData();
    return assert_cast<const ColumnInt64 &>(lhs).getData() == assert_cast<const ColumnInt64 &>(rhs).getData();
}

}

struct ConstantNode::DeferredValue
{
    DeferredValue(ColumnPtr values_, DataTypePtr type_)
        : type(std::move(type_)), values(std::move(values_))
    {}

    ColumnPtr getValues()
    {
        std::lock_guard lock(mutex);
        return values;
    }

    /// Builds the column on the first call and drops the values, for every node sharing them.
    const ConstantValue & getMaterialized()
    {
        std::lock_guard lock(mutex);
        if (!materialized)
        {
            materialized.emplace(materializeDeferredValues(*values, type));
            values.reset();
        }
        return *materialized;
    }

    const DataTypePtr type;

private:
    std::mutex mutex;
    ColumnPtr values TSA_GUARDED_BY(mutex);
    std::optional<ConstantValue> materialized TSA_GUARDED_BY(mutex);
};

    ConstantNode::ConstantNode(ConstantValue constant_value_, QueryTreeNodePtr source_expression_, bool is_deterministic_)
    : IQueryTreeNode(QueryTreeNodeType::CONSTANT, children_size)
    , constant_value(std::move(constant_value_))
    , is_deterministic(is_deterministic_)
{
    source_expression = std::move(source_expression_);
}

ConstantNode::ConstantNode(ConstantValue constant_value_)
    : ConstantNode(std::move(constant_value_), nullptr /*source_expression*/)
{}

ConstantNode::ConstantNode(ColumnConstPtr constant_column_, DataTypePtr value_data_type_)
    : ConstantNode(ConstantValue{constant_column_, value_data_type_})
{}

ConstantNode::ConstantNode(ColumnConstPtr constant_column_)
    : ConstantNode(constant_column_, applyVisitor(FieldToDataType(), (*constant_column_)[0]))
{}

ConstantNode::ConstantNode(Field value_, DataTypePtr value_data_type_)
    : IQueryTreeNode(QueryTreeNodeType::CONSTANT, children_size)
    , constant_value(makeConstantValue(std::move(value_), std::move(value_data_type_)))
{}

ConstantNode::ConstantNode(Field value_)
    : IQueryTreeNode(QueryTreeNodeType::CONSTANT, children_size)
    , constant_value(makeConstantValue(std::move(value_)))
{}

ConstantNode::ConstantNode(std::shared_ptr<DeferredValue> deferred_value_, QueryTreeNodePtr source_expression_, bool is_deterministic_)
    : IQueryTreeNode(QueryTreeNodeType::CONSTANT, children_size)
    , constant_value(std::move(deferred_value_))
    , source_expression(std::move(source_expression_))
    , is_deterministic(is_deterministic_)
{}

ConstantNode::ValueOrDeferred ConstantNode::makeConstantValue(Field && value, DataTypePtr value_data_type)
{
    if (auto values = tryMakeDeferredValues(value, *value_data_type))
        return std::make_shared<DeferredValue>(std::move(values), std::move(value_data_type));
    return ConstantValue{convertFieldToTypeOrThrow(value, *value_data_type), std::move(value_data_type)};
}

ConstantNode::ValueOrDeferred ConstantNode::makeConstantValue(Field && value)
{
    DataTypePtr value_data_type = applyVisitor(FieldToDataType(), value);
    return makeConstantValue(std::move(value), std::move(value_data_type));
}

ColumnPtr ConstantNode::tryGetDeferredValues() const
{
    if (const auto * deferred = std::get_if<std::shared_ptr<DeferredValue>>(&constant_value))
        return (*deferred)->getValues();
    return nullptr;
}

Field ConstantNode::getValue() const
{
    if (const auto deferred_values = tryGetDeferredValues())
        return deferredValuesToField(*deferred_values, getResultType());
    return getConstantValue().getField();
}

const ConstantValue & ConstantNode::materializeDeferred() const
{
    return std::get<std::shared_ptr<DeferredValue>>(constant_value)->getMaterialized();
}

DataTypePtr ConstantNode::getResultType() const
{
    if (const auto * deferred = std::get_if<std::shared_ptr<DeferredValue>>(&constant_value))
        return (*deferred)->type;
    return std::get<ConstantValue>(constant_value).getType();
}

String ConstantNode::getValueStringRepresentation() const
{
    if (const auto deferred_values = tryGetDeferredValues())
        return deferredValuesToString(*deferred_values, getResultType());

    // Special handling for Bool literals that are stored as UInt64 internally
    // Check if this is a Bool constant based on the data type
    if (isBool(getResultType()) && isInt64OrUInt64FieldType(getValue().getType()))
    {
        // This is a Bool literal stored as UInt64 - generate proper column name
        UInt64 bool_value = getValue().safeGet<UInt64>();
        return bool_value ? "true" : "false";
    }

    return applyVisitor(FieldVisitorToString(), getValue());
}

bool ConstantNode::requiresCastCall(const DataTypePtr & field_type, const DataTypePtr & data_type)
{
    WhichDataType which_field_type(field_type);
    if (which_field_type.isNullable() || which_field_type.isArray() || which_field_type.isTuple())
        return true;

    return field_type->getTypeId() != data_type->getTypeId();
}

DataTypePtr ConstantNode::getTypeOfFormattedLiteral(const Field & value)
{
    if (value.getType() == Field::Types::Int64)
    {
        const Int64 signed_value = value.safeGet<Int64>();
        if (signed_value >= 0)
            return applyVisitor(FieldToDataType(), Field(static_cast<UInt64>(signed_value)));
    }

    return applyVisitor(FieldToDataType(), value);
}

bool ConstantNode::literalKeepsType() const
{
    const auto type = getResultType();
    const auto deferred_values = tryGetDeferredValues();
    if (!deferred_values)
        return isTypeOfLiteral(getValue(), type);

    bool keeps_type = true;
    const auto & element_types = getElementTypes(type);
    forEachDeferredElement(*deferred_values, element_types, [&]<typename T>(size_t i, T element)
    {
        if constexpr (!is_string_element<T>)
        {
            using Integer = std::conditional_t<std::is_unsigned_v<T>, UInt64, Int64>;
            keeps_type = keeps_type && isTypeOfLiteral(Field(static_cast<Integer>(element)), element_types[i]);
        }
    });
    return keeps_type;
}

bool ConstantNode::receivedFromInitiatorServer() const
{
    if (!hasSourceExpression())
        return false;

    auto * cast_function = getSourceExpression()->as<FunctionNode>();
    if (!cast_function || cast_function->getFunctionName() != "_CAST")
        return false;
    /// A constant genuinely serialized by the initiator arrives as a _CAST over literals. A _CAST
    /// produced locally by folding a server-context function (e.g. shardNum() -> _CAST(shardNum(),
    /// ...), which folds to a literal on shards but stays symbolic on the initiator) is different:
    /// its argument is either still a live function node, or a folded but non-deterministic
    /// constant that carries that server-context function as its source expression. In that case
    /// the initiator did not fold it, so the shard must name it via its source expression to match
    /// the initiator; treating it as received-from-initiator would bake in the folded literal and
    /// diverge the header (e.g. shard "_CAST(2, ...)" vs initiator "_CAST(shardNum(), ...)").
    /// Deterministic wrapped literals (tuple(0), NULL, ...) are genuine received constants and must
    /// keep being named via the cast, so only non-deterministic source-carrying args are excluded.
    for (const auto & argument : cast_function->getArguments())
    {
        auto * constant_arg = argument->as<ConstantNode>();
        if (!constant_arg)
            return false;
        if (constant_arg->hasSourceExpression() && !constant_arg->isDeterministic())
            return false;
    }

    /// The initiator serializes a folded constant as `_CAST('<value>', '<type>')` with a plain literal inside,
    /// so only that shape means that the constant was received from the initiator. `_CAST(__getScalar('<hash>'), '<type>')`
    /// is different: it is a live expression in the initiator's query tree (for example, a scalar subquery result
    /// cast by the `DistanceTransposedPartialReadsPass` optimization), and the initiator names the result column
    /// after the whole expression. A constant folded from it on a secondary server must be named after its source
    /// expression as well, or the initiator won't find the expected column in blocks received from remote servers.
    const auto & cast_arguments = cast_function->getArguments().getNodes();
    if (!cast_arguments.empty())
    {
        const IQueryTreeNode * cast_argument = cast_arguments.front().get();
        if (const auto * constant_argument = cast_argument->as<ConstantNode>();
            constant_argument && constant_argument->hasSourceExpression())
            cast_argument = constant_argument->getSourceExpression().get();

        if (const auto * function_argument = cast_argument->as<FunctionNode>();
            function_argument && function_argument->getFunctionName() == "__getScalar")
            return false;
    }

    return true;
}

void ConstantNode::dumpTreeImpl(WriteBuffer & buffer, FormatState & format_state, size_t indent) const
{
    buffer << std::string(indent, ' ') << "CONSTANT id: " << format_state.getNodeId(this);

    if (hasAlias())
        buffer << ", alias: " << getAlias();

    buffer << ", constant_value: ";
    if (isMasked())
        buffer << getMaskString();
    else
        buffer << getValue().dump();

    buffer << ", constant_value_type: " << getResultType()->getName();

    if (!isMasked() && getSourceExpression())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "EXPRESSION" << '\n';
        getSourceExpression()->dumpTreeImpl(buffer, format_state, indent + 4);
    }
}

void ConstantNode::convertToNullable()
{
    /// Use the LowCardinality-aware variant so that a `LowCardinality(T)` key becomes
    /// `LowCardinality(Nullable(T))` rather than being left unchanged (a plain `Nullable`
    /// cannot wrap `LowCardinality`). This keeps the analyzer in sync with `ColumnNode`,
    /// `FunctionNode` and the planner, which all use `makeNullableOrLowCardinalityNullableSafe`
    /// when `group_by_use_nulls` is enabled. Otherwise the declared key type would stay
    /// non-Nullable while the runtime produces a Nullable column, leading to a logical error.
    const auto & value = getConstantValue();
    const auto & column = value.getColumn();
    ConstantValue nullable_value{
        ColumnConst::create(makeNullableOrLowCardinalityNullableSafe(column->getDataColumnPtr()), column->size()),
        makeNullableOrLowCardinalityNullableSafe(value.getType())};
    constant_value = std::move(nullable_value);
    cached_tree_hash.reset();
}

namespace
{

/// The explicit time zones of the `DateTime` and `DateTime64` types in `type`, in the order of the type tree, with an
/// empty string for a type without one. Looks into the argument types of `AggregateFunction`, a leaf for `forEachInTypeTree`.
std::vector<std::string_view> getExplicitTimeZones(const IDataType & type)
{
    std::vector<std::string_view> result;
    forEachInTypeTree(type, [&](const IDataType & t)
    {
        if (const auto * mixin = dynamic_cast<const TimezoneMixin *>(&t))
            result.push_back(mixin->hasExplicitTimeZone() ? std::string_view(mixin->getTimeZone().getTimeZone()) : std::string_view());
        else if (const auto * aggregate_function_type = typeid_cast<const DataTypeAggregateFunction *>(&t))
            for (const auto & argument_type : aggregate_function_type->getArgumentsDataTypes())
                std::ranges::copy(getExplicitTimeZones(*argument_type), std::back_inserter(result));
    });
    return result;
}

}

bool ConstantNode::isEqualImpl(const IQueryTreeNode & rhs, CompareOptions /*compare_options*/) const
{
    const auto & rhs_typed = assert_cast<const ConstantNode &>(rhs);

    /// `equals` ignores the time zone of `DateTime` and `DateTime64`.
    const auto type = getResultType();
    const auto rhs_type = rhs_typed.getResultType();
    if (!type->equals(*rhs_type) || getExplicitTimeZones(*type) != getExplicitTimeZones(*rhs_type))
        return false;

    const auto values = tryGetDeferredValues();
    const auto rhs_values = rhs_typed.tryGetDeferredValues();
    if (values && rhs_values)
        return values == rhs_values || deferredValuesEqual(*values, *rhs_values);

    /// `compareAt` is zero also for other values: for `0.` and `-0.`, and for the values of other types in `Dynamic`, but
    /// a function can give other results for them, e.g. `cityHash64`. `tryIsSameValue` finds them, and it does not depend on
    /// how the columns store the values, e.g. on the unused variants of `Dynamic`. When it does not know, e.g. for `Function`,
    /// `compareAt` decides as before: a false result for equal constants makes `GROUP BY` throw.
    const auto & column = *getColumn();
    const auto & rhs_column = *rhs_typed.getColumn();
    if (const auto is_same_value = tryIsSameValue(column, *type, 0, rhs_column, *rhs_type, 0))
        return *is_same_value;

    /// `tryIsSameValue` does not know for aggregate states with other serialized forms, e.g. of `minState(0.)` and `minState(-0.)`,
    /// and `ColumnAggregateFunction::compareAt` is always zero. So these constants are not equal: a false result only makes
    /// `GROUP BY` throw `NOT_AN_AGGREGATE`, and a true result for other states makes the planner throw `NOT_FOUND_COLUMN_IN_BLOCK`.
    if (anyInTypeTree(*type, [](const IDataType & element) { return WhichDataType(element).isAggregateFunction(); }))
        return false;

    return column.compareAt(0, 0, rhs_column, 1) == 0;
}

void ConstantNode::updateTreeHashImpl(HashState & hash_state, CompareOptions /*compare_options*/) const
{
    const DataTypePtr type = getResultType();

    if (const auto deferred_values = tryGetDeferredValues())
    {
#if defined(DEBUG_OR_SANITIZER_BUILD)
        /// Temporary columns: `getColumn` would drop the values of every node sharing them.
        HashState field_hash_state = hash_state;
        type->createColumnConst(1, deferredValuesToField(*deferred_values, type))->updateHashFast(field_hash_state);
        HashState column_hash_state = hash_state;
        materializeDeferredValues(*deferred_values, type).getColumn()->updateHashFast(column_hash_state);
#endif
        updateHashOfDeferredValues(hash_state, *deferred_values, type);
#if defined(DEBUG_OR_SANITIZER_BUILD)
        HashState values_hash_state = hash_state;
        const auto values_hash = getSipHash128AsPair(values_hash_state);
        if (values_hash != getSipHash128AsPair(field_hash_state) || values_hash != getSipHash128AsPair(column_hash_state))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Hash of a deferred constant differs from the hash of its column");
#endif
    }
    else
        getColumn()->updateHashFast(hash_state);

    type->updateHash(hash_state);

    /// `updateHash` ignores the time zone of `DateTime` and `DateTime64`, but `isEqualImpl` tells apart constants
    /// whose types differ only in an explicit time zone, so add the time zones for those types.
    /// The other types keep exactly the previous hash: it is a part of the names of the sets (`__set_...`) and of
    /// the expressions built over them, which a coordinator and a shard of different versions must agree on.
    const auto time_zones = getExplicitTimeZones(*type);
    if (std::ranges::any_of(time_zones, [](const auto & time_zone) { return !time_zone.empty(); }))
    {
        for (const auto & time_zone : time_zones)
        {
            hash_state.update(time_zone.size());
            hash_state.update(time_zone);
        }
    }
}

QueryTreeNodePtr ConstantNode::cloneImpl() const
{
    std::shared_ptr<ConstantNode> result;
    if (const auto * deferred = std::get_if<std::shared_ptr<DeferredValue>>(&constant_value))
        result = std::shared_ptr<ConstantNode>(new ConstantNode(*deferred, source_expression, is_deterministic));
    else
        result = std::make_shared<ConstantNode>(std::get<ConstantValue>(constant_value), source_expression, is_deterministic);
    result->mask_id = mask_id;
    return result;
}

template <typename F>
boost::intrusive_ptr<ASTLiteral> ConstantNode::getCachedAST(const F &ast_generator) const
{
    HashState hash_state;
    hash_state.update(getTreeHash());
    /// ast_generator function's address is used as a key to uniquely define generated AST
    hash_state.update(reinterpret_cast<const std::uintptr_t>(&ast_generator));
    auto hash = getSipHash128AsPair(hash_state);

    if (cached_ast && hash == hash_ast)
        return make_intrusive<ASTLiteral>(*cached_ast);

    hash_ast = hash;
    cached_ast = ast_generator(*this);

    return make_intrusive<ASTLiteral>(*cached_ast);
}

ASTPtr ConstantNode::toASTImpl(const ConvertToASTOptions & options) const
{
    /// A deferred value has plain elements only, which the column would give back as the same `Field`.
    static const auto from_column = [](const ConstantNode &node)
    {
        if (const auto deferred_values = node.tryGetDeferredValues())
            return make_intrusive<ASTLiteral>(deferredValuesToField(*deferred_values, node.getResultType()));
        return make_intrusive<ASTLiteral>(getFieldFromColumnForASTLiteral(node.getColumn(), 0, node.getResultType(), /*date_time_as_numbers=*/true));
    };
    static const auto from_column_date_time_as_text = [](const ConstantNode &node)
    {
        if (const auto deferred_values = node.tryGetDeferredValues())
            return make_intrusive<ASTLiteral>(deferredValuesToField(*deferred_values, node.getResultType()));
        return make_intrusive<ASTLiteral>(getFieldFromColumnForASTLiteral(node.getColumn(), 0, node.getResultType(), /*date_time_as_numbers=*/false));
    };
    static const auto from_field = [](const ConstantNode &node){ return make_intrusive<ASTLiteral>(node.getValue()); };
    /// A literal with a `Null` value stands for a constant that has no such form. A value of this form is never `Null`.
    static const auto decimals_as_text = [](const ConstantNode & node)
    {
        Field field;
        if (!tryGetFieldWithDecimalsAsText(node.getColumn(), 0, node.getResultType(), /*date_time_as_numbers=*/true, field))
            field = Field();
        return make_intrusive<ASTLiteral>(std::move(field));
    };
    static const auto decimals_as_text_date_time_as_text = [](const ConstantNode & node)
    {
        Field field;
        if (!tryGetFieldWithDecimalsAsText(node.getColumn(), 0, node.getResultType(), /*date_time_as_numbers=*/false, field))
            field = Field();
        return make_intrusive<ASTLiteral>(std::move(field));
    };

    if (options.use_source_expression_for_constants && source_expression)
        return source_expression->toAST(options);

    const DataTypePtr constant_value_type = getResultType();

    /// `Decimal` constants (including decimals nested in `Array`/`Tuple`/`Map`/`Variant`/`Dynamic`) have no
    /// exact literal syntax: a bare numeric literal is re-parsed as `Float64` on the receiving side and
    /// rounds. A `Variant` value has none either: its literal does not keep the active member type, which
    /// conversion back to `Variant` requires. Rebuild the literal from the column, upgrading every
    /// decimal-backed leaf to an exact `String` -> `Decimal` cast (reconstructed with its own type), then
    /// cast the whole value to the final type. This must run even when `add_cast_for_constants` is false
    /// (e.g. the RHS of `IN`/`notIn`, where casts are suppressed): a bare decimal in the set would be parsed
    /// as `Float64` on the shard and round, so an `OR`-to-`IN` rewrite over high-scale `Decimal` values could
    /// filter on rounded constants.
    /// The type is checked first: `getColumn` builds the column of a deferred value.
    if (typeMayNeedExactLiteralSerialization(*constant_value_type)
        && constantNeedsExactLiteralSerialization(*getColumn(), *constant_value_type))
    {
        /// One function call per element is slow to build, copy and destroy for a large `Array`, `Tuple` or `Map`,
        /// and it is built again for every use of the AST. When `Decimal` is the only type in it that needs the
        /// exact form, send the whole value as one cached literal with the decimals as text and let the cast to
        /// the type of the constant read them: `String` -> `Decimal` is exact.
        if (options.add_cast_for_constants
            && (isArray(constant_value_type) || isTuple(constant_value_type) || isMap(constant_value_type)))
        {
            auto literal = options.date_time_constants_as_numbers
                ? getCachedAST(decimals_as_text)
                : getCachedAST(decimals_as_text_date_time_as_text);
            if (!literal->value.isNull())
                return makeASTFunction("_CAST", std::move(literal), make_intrusive<ASTLiteral>(constant_value_type->getName()));
        }

        auto exact_ast = columnConstantToExactLiteralAST(
            getColumn(), 0, constant_value_type, options.date_time_constants_as_numbers);
        if (!options.add_cast_for_constants)
            return exact_ast;
        /// columnConstantToExactLiteralAST already casts a scalar Decimal/DateTime64/Time64 value to its
        /// own type, so skip a redundant identity cast to the same type.
        return makeCastToTypeNameAST(std::move(exact_ast), constant_value_type->getName());
    }

    if (!options.add_cast_for_constants)
    {
        if (options.date_time_constants_as_numbers)
            return getCachedAST(from_column);
        return getCachedAST(from_column_date_time_as_text);
    }

    // Add cast if constant was created as a result of constant folding.
    // Constant folding may lead to type transformation and literal on shard
    // may have a different type.

    auto requires_cast = [this]()
    {
        /// The literal of a deferred value is a tuple, which always needs a cast; do not build its `Field` for that.
        if (std::holds_alternative<std::shared_ptr<DeferredValue>>(constant_value))
            return true;

        try
        {
            return requiresCastCall(getTypeOfFormattedLiteral(getValue()), getResultType());
        }
        catch (...)
        {
            /// FieldToDataType may throw for complex cases like mixed-type arrays.
            /// If we can't determine the natural type, a cast is needed.
            return true;
        }
    };

    if (source_expression != nullptr || requires_cast())
    {
        /// For some types we cannot just get a field from a column, because it can loose type information during serialization/deserialization of the literal.
        /// For example, DateTime64 will return Field with Decimal64 and we won't be able to parse it to DateTine64 back in some cases.
        /// Also for Dynamic and Object types we can lose types information, so we need to create a Field carefully.
        ASTPtr constant_value_ast = options.date_time_constants_as_numbers
            ? getCachedAST(from_column)
            : getCachedAST(from_column_date_time_as_text);

        auto constant_type_name_ast = make_intrusive<ASTLiteral>(constant_value_type->getName());
        return makeASTFunction("_CAST", std::move(constant_value_ast), std::move(constant_type_name_ast));
    }

    auto constant_value_ast = getCachedAST(from_field);

    if (isBool(constant_value_type))
        constant_value_ast->value = Field(constant_value_ast->value.safeGet<UInt64>() != 0);

    return constant_value_ast;
}

}
