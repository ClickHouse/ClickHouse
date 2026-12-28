#include <Storages/MergeTree/KeyConditionOnMarks.h>

#include <Columns/ColumnVector.h>
#include <DataTypes/IDataType.h>
#include <Functions/castTypeToEither.h>
#include <Interpreters/Set.h>
#include <base/arithmeticOverflow.h>
#include <Common/branchlessPartitionPoint.h>

#include <algorithm>
#include <cstring>
#include <limits>

namespace DB
{

namespace
{

using Value = Int128;

/// Far outside of the values of any native integer.
const Value minus_infinity = -(static_cast<Value>(1) << 100);
const Value plus_infinity = static_cast<Value>(1) << 100;

using NativeIntegerColumns
    = TypeList<ColumnUInt8, ColumnUInt16, ColumnUInt32, ColumnUInt64, ColumnInt8, ColumnInt16, ColumnInt32, ColumnInt64>;

/// Calls `f(const T * values)` if it is a column of a native integer type `T`. Returns whether it is.
template <typename F>
bool withNativeIntegers(const IColumn & column, F && f)
{
    return castTypeToEither(NativeIntegerColumns{}, &column, [&](const auto & typed_column)
    {
        f(typed_column.getData().data());
        return true;
    });
}

bool isNativeIntegerColumn(const IColumn & column)
{
    return withNativeIntegers(column, [](const auto *) {});
}

/// The end of a range as a closed one. Nullopt if it is not an integer or an excluded infinity.
std::optional<Value> toClosedEnd(const FieldRef & field, bool included, bool is_left)
{
    if (field.isNegativeInfinity() || field.isPositiveInfinity())
    {
        /// `Range::containsRange` distinguishes an included infinity from an excluded one.
        if (included)
            return {};
        return field.isNegativeInfinity() ? minus_infinity : plus_infinity;
    }

    Value value = 0;
    if (field.getType() == Field::Types::UInt64)
        value = static_cast<Value>(field.safeGet<UInt64>());
    else if (field.getType() == Field::Types::Int64)
        value = static_cast<Value>(field.safeGet<Int64>());
    else
        return {};

    if (!included)
        value += is_left ? 1 : -1;
    return value;
}

/// `out[i] = out[i] && values[i] >= threshold`
template <typename T>
void andGreaterOrEquals(const T * __restrict values, size_t count, Value threshold, UInt8 * __restrict out)
{
    if (threshold <= static_cast<Value>(std::numeric_limits<T>::min()))
        return;
    if (threshold > static_cast<Value>(std::numeric_limits<T>::max()))
    {
        memset(out, 0, count);
        return;
    }
    const T typed_threshold = static_cast<T>(threshold);
    for (size_t i = 0; i < count; ++i)
        out[i] &= static_cast<UInt8>(values[i] >= typed_threshold);
}

/// `out[i] = out[i] && values[i] <= threshold`
template <typename T>
void andLessOrEquals(const T * __restrict values, size_t count, Value threshold, UInt8 * __restrict out)
{
    if (threshold >= static_cast<Value>(std::numeric_limits<T>::max()))
        return;
    if (threshold < static_cast<Value>(std::numeric_limits<T>::min()))
    {
        memset(out, 0, count);
        return;
    }
    const T typed_threshold = static_cast<T>(threshold);
    for (size_t i = 0; i < count; ++i)
        out[i] &= static_cast<UInt8>(values[i] <= typed_threshold);
}

template <typename T>
void compareNeighbours(const T * __restrict values, size_t count, UInt8 * __restrict out)
{
    for (size_t i = 0; i < count; ++i)
        out[i] = static_cast<UInt8>(values[i] == values[i + 1]);
}

/// `out[i] = out[i] && there is an integer between values[i] and values[i + 1]`, for `values[i] <= values[i + 1]`.
template <typename T>
void andHasIntegerBetweenNeighbours(const T * __restrict values, size_t count, UInt8 * __restrict out)
{
    using Unsigned = std::make_unsigned_t<T>;
    for (size_t i = 0; i < count; ++i)
    {
        /// The values can be in descending order for the marks that are not applicable.
        const auto difference = static_cast<Unsigned>(
            common::subIgnoreOverflow(static_cast<Unsigned>(values[i + 1]), static_cast<Unsigned>(values[i])));
        out[i] &= static_cast<UInt8>(difference > 1);
    }
}

}

std::optional<KeyConditionOnMarks> KeyConditionOnMarks::tryCreate(
    const KeyCondition & condition,
    Columns index_columns,
    const std::vector<size_t> & used_key_indices,
    const DataTypes & key_types,
    const Hyperrectangle & key_bounds)
{
    using Function = KeyCondition::RPNElement::Function;

    if (condition.isSinglePoint() || condition.getKeyOrder().hasAnyReversed() || index_columns.empty())
        return {};

    KeyConditionOnMarks res;
    res.columns = std::move(index_columns);
    res.num_key_columns = condition.getNumKeyColumns();
    res.universe.resize(res.num_key_columns);
    res.used_columns.resize(res.num_key_columns);
    res.elements.reserve(condition.getRPN().size());

    const auto is_loaded = [&](size_t key_column) { return key_column < res.columns.size(); };

    for (const size_t key_column : used_key_indices)
    {
        /// Also for a column that is not loaded: a `NULL` or `NaN` in it makes no range exact, see `KeyCondition::mayReadNullKeyValue`.
        const ColumnPtr column = is_loaded(key_column) ? res.columns[key_column] : key_types[key_column]->createColumn();
        if (!isNativeIntegerColumn(*column))
            return {};

        const auto & range = key_bounds[key_column];
        const auto left = toClosedEnd(range.left, range.left_included, /*is_left=*/ true);
        const auto right = toClosedEnd(range.right, range.right_included, /*is_left=*/ false);
        if (!left || !right)
            return {};
        res.universe[key_column].left.constant = *left;
        res.universe[key_column].right.constant = *right;
        res.used_columns[key_column] = 1;
    }

    for (const auto & rpn_element : condition.getRPN())
    {
        Element element;
        element.relaxed = rpn_element.relaxed;
        bool negated = false;

        switch (rpn_element.function)
        {
            case Function::FUNCTION_IN_RANGE:
            case Function::FUNCTION_NOT_IN_RANGE:
            {
                if (rpn_element.argument_num_of_space_filling_curve || !rpn_element.monotonic_functions_chain.empty())
                    return {};
                element.key_column = rpn_element.getKeyColumn();
                /// Nothing is known about the column.
                if (!res.used_columns[element.key_column])
                {
                    element.mask = BoolMask(true, true);
                    break;
                }
                const auto min = toClosedEnd(rpn_element.range.left, rpn_element.range.left_included, /*is_left=*/ true);
                const auto max = toClosedEnd(rpn_element.range.right, rpn_element.range.right_included, /*is_left=*/ false);
                if (!min || !max || (*min == minus_infinity && *max == plus_infinity))
                    return {};
                element.kind = ElementKind::Range;
                element.min = *min;
                element.max = *max;
                negated = rpn_element.function == Function::FUNCTION_NOT_IN_RANGE;
                break;
            }
            case Function::FUNCTION_IN_SET:
            case Function::FUNCTION_NOT_IN_SET:
            {
                if (rpn_element.argument_num_of_space_filling_curve || !rpn_element.set_index)
                    return {};
                const auto & mapping = rpn_element.set_index->getIndexesMapping();
                if (mapping.size() != 1 || !mapping[0].functions.empty())
                    return {};
                element.kind = ElementKind::Set;
                element.key_column = mapping[0].key_index;
                element.set_elements = rpn_element.set_index->getOrderedSet()[0];
                element.relaxed |= !rpn_element.set_index->hasAllKeys();
                if (!is_loaded(element.key_column) || !res.used_columns[element.key_column]
                    || !isNativeIntegerColumn(*element.set_elements)
                    || element.set_elements->getDataType() != res.columns[element.key_column]->getDataType())
                    return {};
                negated = rpn_element.function == Function::FUNCTION_NOT_IN_SET;
                break;
            }
            case Function::FUNCTION_UNKNOWN:
                element.mask = BoolMask(true, true);
                break;
            case Function::ALWAYS_TRUE:
                element.mask = BoolMask(true, false);
                break;
            case Function::ALWAYS_FALSE:
                element.mask = BoolMask(false, true);
                break;
            case Function::FUNCTION_NOT:
                element.kind = ElementKind::Not;
                break;
            case Function::FUNCTION_AND:
                element.kind = ElementKind::And;
                break;
            case Function::FUNCTION_OR:
                element.kind = ElementKind::Or;
                break;
            case Function::FUNCTION_IS_NULL:
            case Function::FUNCTION_IS_NOT_NULL:
            case Function::FUNCTION_ARGS_IN_HYPERRECTANGLE:
            case Function::FUNCTION_POINT_IN_POLYGON:
            case Function::FUNCTION_ATOM_GROUP:
                return {};
        }

        res.elements.push_back(std::move(element));
        if (negated)
            res.elements.push_back(Element{.kind = ElementKind::Not});
    }

    return res;
}

void KeyConditionOnMarks::check(
    size_t first_mark, size_t count, bool need_can_be_false, UInt8 * can_be_true, UInt8 * can_be_false) const
{
    memset(can_be_true, 0, count);
    /// The marks whose masks are complete are not evaluated further.
    memset(can_be_false, !need_can_be_false, count);

    Block block;
    block.prefix_equal.resize(columns.size() + 1);
    block.stack.resize(elements.size());

    for (size_t offset = 0; offset < count; offset += block_size)
    {
        block.first_mark = first_mark + offset;
        block.count = std::min(block_size, count - offset);
        block.can_be_true = can_be_true + offset;
        block.can_be_false = can_be_false + offset;
        checkBlock(block);
    }
}

void KeyConditionOnMarks::checkBlock(Block & block) const
{
    using Source = Bound::Source;

    const size_t count = block.count;
    const size_t num_columns = columns.size();
    auto & prefix_equal = block.prefix_equal;

    prefix_equal[0].fill(1);
    for (size_t column = 0; column < num_columns; ++column)
    {
        auto & equal = prefix_equal[column + 1];
        const auto & index_column = *columns[column];
        const bool is_native = withNativeIntegers(
            index_column, [&](const auto * values) { compareNeighbours(values + block.first_mark, count, equal.data()); });
        if (!is_native)
            for (size_t i = 0; i < count; ++i)
                equal[i] = prefix_equal[column][i]
                    && index_column.compareAt(block.first_mark + i, block.first_mark + i + 1, index_column, 1) == 0;

        for (size_t i = 0; i < count; ++i)
            equal[i] &= prefix_equal[column][i];
    }

    /// The range is closed in the last column of the key.
    const auto open_shift = [&](size_t column) { return static_cast<Int8>(column + 1 != num_key_columns); };

    auto & ranges = block.ranges;
    const auto point = [](Source source) { return ColumnRange{.left = {.source = source}, .right = {.source = source}}; };

    Mask applicable;
    ranges = universe;
    for (size_t column = 0; column < num_columns; ++column)
    {
        /// [equal prefix] x (x1 .. x2) x (-inf .. +inf), for the marks whose boundaries differ in `column` first.
        for (size_t i = 0; i < count; ++i)
            applicable[i] = prefix_equal[column][i] & (prefix_equal[column + 1][i] ^ 1);
        ranges[column].left = Bound{.source = Source::ThisMark, .shift = open_shift(column)};
        ranges[column].right = Bound{.source = Source::NextMark, .shift = -open_shift(column)};
        excludeEmptyRanges(block, column, applicable);
        checkInHyperrectangle(block, applicable);
        ranges[column] = point(Source::ThisMark);
    }
    /// All loaded columns are equal.
    checkInHyperrectangle(block, prefix_equal[num_columns]);

    /// The boundaries differ in an earlier column: [x1] x (y1 .. +inf) and [x2] x (-inf .. y2).
    for (const auto source : {Source::ThisMark, Source::NextMark})
    {
        ranges = universe;
        for (size_t column = 1; column < std::min(num_columns + 1, num_key_columns); ++column)
        {
            for (size_t i = 0; i < count; ++i)
                applicable[i] = prefix_equal[column][i] ^ 1;
            ranges[column - 1] = point(source);
            /// After the last loaded column only the point prefix is left.
            if (column < num_columns)
            {
                if (source == Source::ThisMark)
                    ranges[column].left = Bound{.source = source, .shift = open_shift(column)};
                else
                    ranges[column].right = Bound{.source = source, .shift = -open_shift(column)};
                excludeEmptyRanges(block, column, applicable);
            }
            checkInHyperrectangle(block, applicable);
        }
    }
}

void KeyConditionOnMarks::excludeEmptyRanges(const Block & block, size_t key_column, Mask & applicable) const
{
    const auto & [left, right] = block.ranges[key_column];
    /// Only an open range can be empty.
    if (!used_columns[key_column] || (left.shift == 0 && right.shift == 0))
        return;

    withNativeIntegers(*columns[key_column], [&](const auto * values)
    {
        values += block.first_mark;
        if (right.source == Bound::Source::Constant)
            andLessOrEquals(values, block.count, right.constant - left.shift, applicable.data());
        else if (left.source == Bound::Source::Constant)
            andGreaterOrEquals(values + 1, block.count, left.constant - right.shift, applicable.data());
        else
            andHasIntegerBetweenNeighbours(values, block.count, applicable.data());
    });
}

void KeyConditionOnMarks::checkInHyperrectangle(Block & block, const Mask & applicable) const
{
    const size_t count = block.count;

    /// Nothing can change the masks that are already complete.
    Mask needed;
    UInt8 any_needed = 0;
    for (size_t i = 0; i < count; ++i)
    {
        needed[i] = applicable[i] & ((block.can_be_true[i] & block.can_be_false[i]) ^ 1);
        any_needed |= needed[i];
    }
    if (!any_needed)
        return;

    const auto row_of = [&](const Bound & bound) { return block.first_mark + (bound.source == Bound::Source::NextMark); };

    /// `out &= bound >= threshold`
    const auto and_at_least = [&](size_t key_column, const Bound & bound, Value threshold, Mask & out)
    {
        if (bound.source != Bound::Source::Constant)
            withNativeIntegers(*columns[key_column], [&](const auto * values)
            {
                andGreaterOrEquals(values + row_of(bound), count, threshold - bound.shift, out.data());
            });
        else if (bound.constant < threshold)
            out.fill(0);
    };

    /// `out &= bound <= threshold`
    const auto and_at_most = [&](size_t key_column, const Bound & bound, Value threshold, Mask & out)
    {
        if (bound.source != Bound::Source::Constant)
            withNativeIntegers(*columns[key_column], [&](const auto * values)
            {
                andLessOrEquals(values + row_of(bound), count, threshold - bound.shift, out.data());
            });
        else if (bound.constant > threshold)
            out.fill(0);
    };

    size_t stack_size = 0;
    for (const auto & element : elements)
    {
        switch (element.kind)
        {
            case ElementKind::Range:
            {
                auto & masks = block.stack[stack_size++];
                const auto & [left, right] = block.ranges[element.key_column];

                /// Whether the ranges intersect.
                masks.can_be_true.fill(1);
                and_at_least(element.key_column, right, element.min, masks.can_be_true);
                and_at_most(element.key_column, left, element.max, masks.can_be_true);

                /// Whether the range of the atom does not contain the other one.
                masks.can_be_false.fill(!element.relaxed);
                if (!element.relaxed)
                {
                    and_at_least(element.key_column, left, element.min, masks.can_be_false);
                    and_at_most(element.key_column, right, element.max, masks.can_be_false);
                }
                for (auto & value : masks.can_be_false)
                    value ^= 1;
                break;
            }
            case ElementKind::Set:
            {
                auto & masks = block.stack[stack_size++];
                const auto & [left, right] = block.ranges[element.key_column];

                withNativeIntegers(*columns[element.key_column], [&]<typename T>(const T * values)
                {
                    const size_t set_size = element.set_elements->size();
                    const T * set = assert_cast<const ColumnVector<T> &>(*element.set_elements).getData().data();
                    const T * left_values = values + row_of(left);
                    const T * right_values = values + row_of(right);

                    const bool left_is_constant = left.source == Bound::Source::Constant;
                    const size_t constant_begin = left_is_constant && left.constant != minus_infinity
                        ? branchlessPartitionPoint(set, set_size, [&](T x) { return x < left.constant; }) : 0;
                    const bool left_is_open = left.shift != 0;

                    for (size_t i = 0; i < count; ++i)
                    {
                        masks.can_be_true[i] = 0;
                        masks.can_be_false[i] = 1;
                        if (!needed[i])
                            continue;

                        /// The set can have equal elements, an open end excludes all of them.
                        size_t begin = constant_begin;
                        if (!left_is_constant)
                            begin = branchlessPartitionPoint(set, set_size, [left_is_open, value = left_values[i]](T x)
                            {
                                return x < value || (left_is_open && x == value);
                            });

                        const Value max = right.source == Bound::Source::Constant
                            ? right.constant : static_cast<Value>(right_values[i]) + right.shift;
                        if (begin == set_size || static_cast<Value>(set[begin]) > max)
                            continue;

                        masks.can_be_true[i] = 1;
                        /// All rows match if the element is the only value of the range.
                        const Value min = left_is_constant ? left.constant : static_cast<Value>(left_values[i]) + left.shift;
                        masks.can_be_false[i] = element.relaxed || min != max;
                    }
                });
                break;
            }
            case ElementKind::Constant:
            {
                auto & masks = block.stack[stack_size++];
                masks.can_be_true.fill(element.mask.can_be_true);
                masks.can_be_false.fill(element.mask.can_be_false);
                break;
            }
            case ElementKind::Not:
            {
                auto & masks = block.stack[stack_size - 1];
                std::swap(masks.can_be_true, masks.can_be_false);
                break;
            }
            case ElementKind::And:
            case ElementKind::Or:
            {
                const auto & rhs = block.stack[--stack_size];
                auto & lhs = block.stack[stack_size - 1];
                const bool is_and = element.kind == ElementKind::And;
                auto & conjunction = is_and ? lhs.can_be_true : lhs.can_be_false;
                auto & disjunction = is_and ? lhs.can_be_false : lhs.can_be_true;
                const auto & conjunction_rhs = is_and ? rhs.can_be_true : rhs.can_be_false;
                const auto & disjunction_rhs = is_and ? rhs.can_be_false : rhs.can_be_true;
                for (size_t i = 0; i < block_size; ++i)
                {
                    conjunction[i] &= conjunction_rhs[i];
                    disjunction[i] |= disjunction_rhs[i];
                }
                break;
            }
        }
    }
    chassert(stack_size == 1);

    const auto & result = block.stack[0];
    for (size_t i = 0; i < count; ++i)
    {
        block.can_be_true[i] |= needed[i] & result.can_be_true[i];
        block.can_be_false[i] |= needed[i] & result.can_be_false[i];
    }
}

}
