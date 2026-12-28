#include <Storages/MergeTree/KeyConditionOnMarks.h>

#include <Columns/ColumnVector.h>
#include <Functions/castTypeToEither.h>
#include <Interpreters/Set.h>

#include <algorithm>
#include <limits>

namespace DB
{

namespace
{

constexpr Int64 min_value = std::numeric_limits<Int64>::min();
constexpr Int64 max_value = std::numeric_limits<Int64>::max();

template <typename T>
Int64 toOrderedInt64(T value)
{
    if constexpr (is_signed_v<T>)
        return value;
    else
        return static_cast<Int64>(static_cast<UInt64>(value) ^ (1ULL << 63));
}

/// Calls `f(const T * values)` if it is a column of a native integer type `T`. Returns whether it is.
template <typename F>
bool withNativeIntegers(const IColumn & column, F && f)
{
    using Types
        = TypeList<ColumnUInt8, ColumnUInt16, ColumnUInt32, ColumnUInt64, ColumnInt8, ColumnInt16, ColumnInt32, ColumnInt64>;
    return castTypeToEither(Types{}, &column, [&](const auto & typed_column)
    {
        f(typed_column.getData().data());
        return true;
    });
}

/// The end of a range as a closed one.
std::optional<Int64> toClosedEnd(const Field & field, bool included, bool is_left, bool is_signed)
{
    if (field.isNegativeInfinity())
        return min_value;
    if (field.isPositiveInfinity())
        return max_value;

    const bool is_signed_field = field.getType() == Field::Types::Int64;
    if (!is_signed_field && field.getType() != Field::Types::UInt64)
        return {};

    /// A literal can have the other signedness than the column, e.g. `5` for `Int64`.
    const UInt64 bits = is_signed_field ? static_cast<UInt64>(field.safeGet<Int64>()) : field.safeGet<UInt64>();
    if (is_signed_field != is_signed && static_cast<Int64>(bits) < 0)
        return {};
    const Int64 value = is_signed ? static_cast<Int64>(bits) : toOrderedInt64(bits);

    if (included)
        return value;
    if (value == (is_left ? max_value : min_value))
        return {};
    return is_left ? value + 1 : value - 1;
}

}

std::optional<KeyConditionOnMarks>
KeyConditionOnMarks::tryCreate(const KeyCondition & condition, Columns index_columns, const Hyperrectangle & key_bounds)
{
    using Function = KeyCondition::RPNElement::Function;

    if (condition.isSinglePoint() || condition.getKeyOrder().hasAnyReversed())
        return {};

    KeyConditionOnMarks res;
    res.columns = std::move(index_columns);
    res.num_key_columns = condition.getNumKeyColumns();
    res.used_columns.resize(res.columns.size());

    for (const auto & rpn_element : condition.getRPN())
    {
        Element element{.function = rpn_element.function};
        switch (rpn_element.function)
        {
            case Function::FUNCTION_IN_RANGE:
            case Function::FUNCTION_NOT_IN_RANGE:
            case Function::FUNCTION_IN_SET:
            case Function::FUNCTION_NOT_IN_SET:
            {
                if (rpn_element.argument_num_of_space_filling_curve || !rpn_element.monotonic_functions_chain.empty())
                    return {};

                if (rpn_element.set_index)
                {
                    const auto & mapping = rpn_element.set_index->getIndexesMapping();
                    if (mapping.size() != 1 || !mapping[0].functions.empty())
                        return {};
                    element.set = rpn_element.set_index->getOrderedSet()[0];
                }

                element.key_column = rpn_element.getKeyColumn();
                element.relaxed = rpn_element.relaxed;
                bool is_signed = false;
                if (element.key_column >= res.columns.size()
                    || !withNativeIntegers(
                        *res.columns[element.key_column], [&]<typename T>(const T *) { is_signed = is_signed_v<T>; })
                    || (element.set && element.set->getDataType() != res.columns[element.key_column]->getDataType()))
                    return {};

                const auto & range = rpn_element.range;
                const auto & bound = key_bounds[element.key_column];
                const auto min = toClosedEnd(range.left, range.left_included, true, is_signed);
                const auto max = toClosedEnd(range.right, range.right_included, false, is_signed);
                const auto bound_min = toClosedEnd(bound.left, bound.left_included, true, is_signed);
                const auto bound_max = toClosedEnd(bound.right, bound.right_included, false, is_signed);
                if (!min || !max || !bound_min || !bound_max)
                    return {};
                element.min = *min;
                element.max = *max;

                if (auto & used_column = res.used_columns[element.key_column]; !used_column)
                {
                    used_column.emplace();
                    used_column->bound_min.fill(*bound_min);
                    used_column->bound_max.fill(*bound_max);
                }
                break;
            }
            case Function::FUNCTION_UNKNOWN:
            case Function::ALWAYS_TRUE:
            case Function::ALWAYS_FALSE:
            case Function::FUNCTION_NOT:
            case Function::FUNCTION_AND:
            case Function::FUNCTION_OR:
                break;
            default:
                return {};
        }
        res.elements.push_back(std::move(element));
    }

    res.stack.resize(res.elements.size());
    return res;
}

void KeyConditionOnMarks::check(size_t first_mark, size_t count, UInt8 * can_be_true, UInt8 * can_be_false)
{
    memset(can_be_true, 0, count);
    memset(can_be_false, 0, count);
    /// See the decomposition in `forAnySparseHyperrectangle`. The first columns have the value of the index row of the mark or of
    /// the next mark, and the other ones are not restricted.
    ColumnRanges first_ranges(columns.size());
    ColumnRanges last_ranges(columns.size());
    for (size_t i = 0; i < columns.size(); ++i)
    {
        if (!used_columns[i])
            continue;

        auto & column = *used_columns[i];
        withNativeIntegers(*columns[i], [&](const auto * data)
        {
            for (size_t row = 0; row <= count; ++row)
            {
                const Int64 value = toOrderedInt64(data[first_mark + row]);
                column.values[row] = value;
                column.next[row] = value + (value != max_value);
                column.previous[row] = value - (value != min_value);
            }
        });
        first_ranges[i] = last_ranges[i] = {column.bound_min.data(), column.bound_max.data()};
    }

    /// Whether the two index rows are equal in the columns before the current one.
    Mask prefix_equal;
    prefix_equal.fill(1);
    Mask prefix_differs;
    Mask first_difference;

    for (size_t i = 0; i < columns.size(); ++i)
    {
        Mask equal;
        const bool is_native = withNativeIntegers(*columns[i], [&](const auto * data)
        {
            for (size_t mark = 0; mark < count; ++mark)
                equal[mark] = data[first_mark + mark] == data[first_mark + mark + 1];
        });
        for (size_t mark = 0; !is_native && mark < count; ++mark)
            equal[mark] = columns[i]->compareAt(first_mark + mark, first_mark + mark + 1, *columns[i], 1) == 0;

        for (size_t mark = 0; mark < count; ++mark)
        {
            prefix_differs[mark] = prefix_equal[mark] ^ 1;
            first_difference[mark] = prefix_equal[mark] & (equal[mark] ^ 1);
            prefix_equal[mark] &= equal[mark];
        }

        const ColumnRange bound = first_ranges[i];
        ColumnRange first_value;
        ColumnRange last_value;
        ColumnRange after_first;
        ColumnRange before_last;
        Mask has_after_first = prefix_differs;
        Mask has_before_last = prefix_differs;
        if (used_columns[i])
        {
            const auto & column = *used_columns[i];
            /// The range is closed in the last column of the key.
            const bool is_last = i + 1 == num_key_columns;
            first_value = {column.values.data(), column.values.data()};
            last_value = {column.values.data() + 1, column.values.data() + 1};
            after_first = {is_last ? first_value.min : column.next.data(), bound.max};
            before_last = {bound.min, is_last ? last_value.max : column.previous.data() + 1};

            /// Skip the empty ranges, e.g. the values below zero of an unsigned column.
            for (size_t mark = 0; !is_last && mark < count; ++mark)
            {
                has_after_first[mark] &= first_value.min[mark] < bound.max[mark];
                has_before_last[mark] &= last_value.min[mark] > bound.min[mark];
            }
        }

        first_ranges[i] = {after_first.min, before_last.max};
        checkInHyperrectangle(first_ranges, first_difference, count, can_be_true, can_be_false);
        first_ranges[i] = after_first;
        checkInHyperrectangle(first_ranges, has_after_first, count, can_be_true, can_be_false);
        first_ranges[i] = first_value;

        last_ranges[i] = before_last;
        checkInHyperrectangle(last_ranges, has_before_last, count, can_be_true, can_be_false);
        last_ranges[i] = last_value;
    }

    prefix_differs.fill(1);
    checkInHyperrectangle(first_ranges, prefix_differs, count, can_be_true, can_be_false);
    checkInHyperrectangle(last_ranges, prefix_differs, count, can_be_true, can_be_false);
}

void KeyConditionOnMarks::checkInHyperrectangle(
    const ColumnRanges & ranges, const Mask & applicable, size_t count, UInt8 * can_be_true, UInt8 * can_be_false)
{
    using Function = KeyCondition::RPNElement::Function;

    /// Nothing can change the masks that are already complete.
    Mask needed;
    UInt8 any_needed = 0;
    for (size_t i = 0; i < count; ++i)
    {
        needed[i] = applicable[i] & ((can_be_true[i] & can_be_false[i]) ^ 1);
        any_needed |= needed[i];
    }
    if (!any_needed)
        return;

    size_t stack_size = 0;
    for (const auto & element : elements)
    {
        switch (element.function)
        {
            case Function::FUNCTION_IN_RANGE:
            case Function::FUNCTION_NOT_IN_RANGE:
            {
                auto & masks = stack[stack_size++];
                const auto & range = ranges[element.key_column];
                for (size_t i = 0; i < count; ++i)
                {
                    masks.can_be_true[i] = (range.min[i] <= element.max) & (range.max[i] >= element.min);
                    masks.can_be_false[i] = element.relaxed | (range.min[i] < element.min) | (range.max[i] > element.max);
                }
                if (element.function == Function::FUNCTION_NOT_IN_RANGE)
                    std::swap(masks.can_be_true, masks.can_be_false);
                break;
            }
            case Function::FUNCTION_IN_SET:
            case Function::FUNCTION_NOT_IN_SET:
            {
                auto & masks = stack[stack_size++];
                const auto & range = ranges[element.key_column];
                withNativeIntegers(*element.set, [&]<typename T>(const T * set)
                {
                    const T * set_end = set + element.set->size();
                    for (size_t i = 0; i < count; ++i)
                    {
                        if (!needed[i])
                            continue;
                        const T * found = std::lower_bound(
                            set, set_end, range.min[i], [](T lhs, Int64 rhs) { return toOrderedInt64(lhs) < rhs; });
                        const bool can_be_true_in_range = found != set_end && toOrderedInt64(*found) <= range.max[i];
                        masks.can_be_true[i] = can_be_true_in_range;
                        /// An open range between two adjacent integers is empty (`min > max`), so neither can be.
                        masks.can_be_false[i] = range.min[i] < range.max[i]
                            || (range.min[i] == range.max[i] && (element.relaxed || !can_be_true_in_range));
                    }
                });
                if (element.function == Function::FUNCTION_NOT_IN_SET)
                    std::swap(masks.can_be_true, masks.can_be_false);
                break;
            }
            case Function::FUNCTION_NOT:
                std::swap(stack[stack_size - 1].can_be_true, stack[stack_size - 1].can_be_false);
                break;
            case Function::FUNCTION_AND:
            case Function::FUNCTION_OR:
            {
                const auto & rhs = stack[--stack_size];
                auto & lhs = stack[stack_size - 1];
                const bool is_and = element.function == Function::FUNCTION_AND;
                for (size_t i = 0; i < count; ++i)
                {
                    lhs.can_be_true[i] = is_and ? lhs.can_be_true[i] & rhs.can_be_true[i] : lhs.can_be_true[i] | rhs.can_be_true[i];
                    lhs.can_be_false[i] = is_and ? lhs.can_be_false[i] | rhs.can_be_false[i] : lhs.can_be_false[i] & rhs.can_be_false[i];
                }
                break;
            }
            default:
                stack[stack_size].can_be_true.fill(element.function != Function::ALWAYS_FALSE);
                stack[stack_size].can_be_false.fill(element.function != Function::ALWAYS_TRUE);
                ++stack_size;
        }
    }

    for (size_t i = 0; i < count; ++i)
    {
        can_be_true[i] |= needed[i] & stack[0].can_be_true[i];
        can_be_false[i] |= needed[i] & stack[0].can_be_false[i];
    }
}

}
