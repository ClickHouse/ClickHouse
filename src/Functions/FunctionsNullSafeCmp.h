#pragma once
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/IDataType.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionsComparison.h>
#include <Common/quoteString.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsCommon.h>
#include <DataTypes/getLeastSupertype.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

enum class NullSafeCmpMode : uint8_t
{
    NullSafeEqual,
    NullSafeNotEqual
};

template <
    typename Name,                                              // Function Name
    NullSafeCmpMode cmp_mode,                                   // Null-safe mode (Equal or NotEqual)
    template <typename, typename > class CompareOp,             // EqualsOp / NotEqualsOp
    typename CompareName>                                       // NameEquals / NameNotEquals
class FunctionsNullSafeCmp final : public IFunction
{
private:
    const ComparisonParams params;

    static bool containsNothing(const DataTypePtr & type)
    {
        if (isNothing(type))
            return true;

        if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get()))
        {
            for (const auto & elem : tuple_type->getElements())
            {
                if (containsNothing(elem))
                    return true;
            }
        }
        return false;
    }

public:
    explicit FunctionsNullSafeCmp(ComparisonParams params_) : params(std::move(params_)) {}

    static constexpr auto name = Name::name;
    static constexpr bool is_equal_mode = (cmp_mode == NullSafeCmpMode::NullSafeEqual);


    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionsNullSafeCmp>(context ? ComparisonParams(context) : ComparisonParams());
    }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool isVariadic() const override { return false; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] bool isBooleanValued() const override { return true; }

    /// See `FunctionComparison::canThrowIfKnown`. Operands of different types are cast to their common type or compared
    /// by `FunctionComparison`, either of which can throw, so only the types that need no cast at all are reported as not throwing.
    [[nodiscard]] std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & arguments) const override
    {
        if (arguments.size() != 2)
            return true;

        const auto left = removeNullable(removeLowCardinality(arguments[0].type));
        const auto right = removeNullable(removeLowCardinality(arguments[1].type));
        return !left->equals(*right) || comparisonCanThrow(left, right);
    }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return true; }

    /// Documentation-only — null-safe comparison treats `NULL` as comparable
    /// and always returns a definite `UInt8` (or `Nothing` when an argument
    /// contains the bare `Nothing` type).
    [[nodiscard]] String getSignatureString() const override
    {
        return "(Any, Any) -> UInt8";
    }

    /// The `(Any, Any) -> UInt8` signature is documentation-only: the actual result type is
    /// value-dependent (`Nothing` when an argument contains `Nothing`, otherwise `UInt8`) and the
    /// least-supertype check cannot be expressed in the DSL, so keep the legacy
    /// `getReturnTypeImpl(DataTypes)` authoritative.
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        DataTypes data_types(arguments.size());
        for (size_t i = 0; i < arguments.size(); ++i)
            data_types[i] = arguments[i].type;
        return getReturnTypeImpl(data_types);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (arguments.size() != 2)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Function {} expects exactly 2 arguments, got {}",
                            backQuote(name),
                            arguments.size());

        const DataTypePtr & left_ele_type = arguments[0];
        const DataTypePtr & right_ele_type = arguments[1];

        if (containsNothing(left_ele_type) || containsNothing(right_ele_type))
            return make_intrusive<DataTypeNothing>();

        if ((isMap(left_ele_type) && right_ele_type->onlyNull())
                || (left_ele_type->onlyNull() && isMap(right_ele_type))
                || (isArray(left_ele_type) && right_ele_type->onlyNull())
                || (left_ele_type->onlyNull() && isArray(right_ele_type)))
        {
            return make_intrusive<DataTypeUInt8>();
        }

        if (!tryGetLeastSupertype(arguments))
        {
            /// A `String`/`FixedString` on one side aligned with a non-string type on the other (at
            /// any nesting depth) can never be compared null-safely
            auto left_nested_type = removeLowCardinalityAndNullable(left_ele_type);
            auto right_nested_type = removeLowCardinalityAndNullable(right_ele_type);
            const bool has_string_vs_non_string
                = hasAlignedStringVsNonStringElement(left_nested_type, right_nested_type);
            if (has_string_vs_non_string)
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal types of arguments ({}, {}) of function {}",
                    backQuote(left_ele_type->getName()),
                    backQuote(right_ele_type->getName()),
                    backQuote(name));

            /// Types like `UInt64` vs `Int64` (or arrays/tuples of them) have no least common
            /// supertype but are still comparable element-wise using accurate comparison
            FunctionOverloadResolverPtr comparator = std::make_unique<FunctionToOverloadResolverAdaptor>(
                std::make_shared<FunctionComparison<CompareOp, CompareName, true /*is null safe*/>>(params));
            ColumnsWithTypeAndName probe_args{
                {nullptr, removeNullable(left_ele_type), ""}, {nullptr, removeNullable(right_ele_type), ""}};
            try
            {
                comparator->build(probe_args);
            }
            catch (Exception &)
            {
                /// Rethrow with our own name so the diagnostics match the actual query, e.g.
                /// `Array(String)` vs `Array(Int64)` reports `isDistinctFrom`
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal types of arguments ({}, {}) of function {}",
                    backQuote(left_ele_type->getName()),
                    backQuote(right_ele_type->getName()),
                    backQuote(name));
            }
        }

        return make_intrusive<DataTypeUInt8>();
    }

    [[nodiscard]] ColumnPtr ALWAYS_INLINE executeForVariantOrDynamicAndNull(const ColumnWithTypeAndName & variant_or_dynamic_col) const
    {
        ColumnPtr col = variant_or_dynamic_col.column->convertToFullColumnIfConst();
        const auto & column_variant_or_dynamic =
            isVariant(variant_or_dynamic_col.type) ?
                checkAndGetColumn<ColumnVariant>(*col) :
                checkAndGetColumn<ColumnDynamic>(*col).getVariantColumn();
        auto res = DataTypeUInt8().createColumn();
        auto & data = typeid_cast<ColumnUInt8 &>(*res).getData();
        data.resize(column_variant_or_dynamic.size());
        for (size_t i = 0; i < column_variant_or_dynamic.size(); ++i)
        {
            bool is_null = column_variant_or_dynamic.isNullAt(i);
            data[i] = is_equal_mode ? is_null : !is_null;
        }
        return res;
    }

    /// Null-safe comparison for types that have no least common supertype (e.g.
    /// `Nullable(UInt64)` vs `Nullable(Int64)`).
    [[nodiscard]] ColumnPtr executeNullableWithoutSupertype(const ColumnsWithTypeAndName & columns_with_type_and_name, size_t input_rows_count) const
    {
        /// A constant operand stays a constant, so that a large value is not replicated for every row:
        /// its nested value is a constant again, and `is_null_constant` tells whether it is NULL.
        auto extract_nested_column_info = [](
            const ColumnWithTypeAndName & arg, ColumnPtr & null_map, bool & is_null_constant, ColumnWithTypeAndName & nested)
        {
            null_map = nullptr;
            is_null_constant = false;
            nested.column = arg.column;
            nested.type = arg.type;

            if (const auto * column_const = checkAndGetColumn<ColumnConst>(arg.column.get()))
            {
                if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&column_const->getDataColumn()))
                {
                    is_null_constant = nullable->isNullAt(0);
                    nested.column = ColumnConst::create(nullable->getNestedColumnPtr(), column_const->size());
                    nested.type = removeNullable(arg.type);
                }
            }
            else if (const auto * nullable = checkAndGetColumn<ColumnNullable>(arg.column.get()))
            {
                null_map = nullable->tryGetNullMapColumnPtr();
                nested.column = nullable->getNestedColumnPtr();
                nested.type = removeNullable(arg.type);
            }
        };

        ColumnPtr left_null_map;
        ColumnPtr right_null_map;
        bool left_is_null_constant = false;
        bool right_is_null_constant = false;
        ColumnWithTypeAndName left_nested;
        ColumnWithTypeAndName right_nested;
        extract_nested_column_info(columns_with_type_and_name[0], left_null_map, left_is_null_constant, left_nested);
        extract_nested_column_info(columns_with_type_and_name[1], right_null_map, right_is_null_constant, right_nested);

        /// A `NULL` constant decides every row by the NULLs alone. Its nested value is only the default of the type,
        /// which is not a value of the SQL operand, so it is not compared: the comparison could reject it, e.g. the empty
        /// name of a `FixedString` compared with an `Enum` with `validate_enum_literals_in_operators`.
        if (left_is_null_constant || right_is_null_constant)
        {
            const ColumnPtr & other_null_map = left_is_null_constant ? right_null_map : left_null_map;
            const bool other_is_null_constant = left_is_null_constant ? right_is_null_constant : left_is_null_constant;
            std::optional<NullMapView> other_nulls;
            if (other_null_map)
                other_nulls = assert_cast<const ColumnUInt8 &>(*other_null_map).getData();

            auto res = ColumnUInt8::create(input_rows_count);
            auto & res_data = res->getData();
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                const bool other_is_null = other_is_null_constant || (other_nulls && (*other_nulls)[i]);
                res_data[i] = other_is_null == is_equal_mode;
            }
            return res;
        }

        /// A `Nullable` tuple can still have a `Nothing` element, which the nested comparison cannot execute.
        if (containsNothing(left_nested.type) || containsNothing(right_nested.type))
        {
            if (input_rows_count > 0)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot create non-empty column with type Nothing");
            return ColumnUInt8::create();
        }

        /// Accurate value comparison of the non-Nullable nested columns (always yields UInt8).
        FunctionOverloadResolverPtr comparator = std::make_unique<FunctionToOverloadResolverAdaptor>(
            std::make_shared<FunctionComparison<CompareOp, CompareName, true /*is null safe*/>>(params));

        ColumnsWithTypeAndName nested_args{left_nested, right_nested};
        auto executable = comparator->build(nested_args);
        ColumnPtr value_cmp = executable->execute(nested_args, executable->getResultType(), input_rows_count, /* dry_run = */ false);
        value_cmp = value_cmp->convertToFullColumnIfConst();

        const auto & value_data = assert_cast<const ColumnUInt8 &>(*value_cmp).getData();
        std::optional<NullMapView> left_nulls;
        if (left_null_map)
            left_nulls = assert_cast<const ColumnUInt8 &>(*left_null_map).getData();
        std::optional<NullMapView> right_nulls;
        if (right_null_map)
            right_nulls = assert_cast<const ColumnUInt8 &>(*right_null_map).getData();

        auto res = ColumnUInt8::create(input_rows_count);
        auto & res_data = res->getData();
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            const bool left_is_null = left_is_null_constant || (left_nulls && (*left_nulls)[i]);
            const bool right_is_null = right_is_null_constant || (right_nulls && (*right_nulls)[i]);

            if (left_is_null && right_is_null)
                res_data[i] = is_equal_mode ? 1 : 0;
            else if (left_is_null != right_is_null)
                res_data[i] = is_equal_mode ? 0 : 1;
            else
                res_data[i] = value_data[i];
        }
        return res;
    }

    [[nodiscard]] static bool hasFixedString(const DataTypePtr & type)
    {
        return anyInTypeTree(*type, [](const IDataType & t) { return isFixedString(t); });
    }

    /// Returns 1 for the rows where the values of `left` and `right` are not distinct, the types have the common type and
    /// no `LowCardinality`. A `FixedString` is compared with a `String` zero-padded, while its cast to the common type keeps
    /// the padding. So the elements of tuples that contain a `FixedString` are compared with the comparison of their types,
    /// and the other elements are compared in the common type with `compareAt`, as without a `FixedString`.
    /// The constant operands are not converted to full columns, so that a large constant is not replicated for every row.
    /// If `rows` is given, only the rows where it is set are compared, and the result in the other rows is unspecified:
    /// a nested tuple is compared only in the rows that the previous elements of the outer tuple left undecided.
    [[nodiscard]] ColumnPtr executeNotDistinctWithFixedString(
        const ColumnWithTypeAndName & left, const ColumnWithTypeAndName & right, size_t input_rows_count, const IColumn::Filter * rows = nullptr) const
    {
        auto res = ColumnUInt8::create(input_rows_count);
        auto & res_data = res->getData();

        /// An untyped `NULL` (such as a tuple element `NULL`) has no nested values to compare: only both `NULL` are not distinct.
        if (left.type->onlyNull() || right.type->onlyNull())
        {
            for (size_t i = 0; i < input_rows_count; ++i)
                res_data[i] = left.column->isNullAt(i) && right.column->isNullAt(i);
            return res;
        }

        /// The values of a constant are in its data column, in the row 0.
        auto unwrap_const = [](ColumnPtr & column)
        {
            const auto * column_const = checkAndGetColumn<ColumnConst>(column.get());
            if (column_const)
                column = column_const->getDataColumnPtr();
            return column_const != nullptr;
        };

        if (left.type->equals(*right.type) || (!hasFixedString(left.type) && !hasFixedString(right.type)))
        {
            /// `castToCompareAtType` also converts a type that `equals` the common type under another name, e.g. a `UInt8`
            /// to a `Bool`, as the cast of the whole tuple does, so that `compareAt` sees the normalized values.
            DataTypePtr common_type = getLeastSupertype(DataTypes{left.type, right.type});
            ColumnPtr left_converted = castToCompareAtType(left, common_type);
            ColumnPtr right_converted = castToCompareAtType(right, common_type);
            const bool left_is_const = unwrap_const(left_converted);
            const bool right_is_const = unwrap_const(right_converted);
            for (size_t i = 0; i < input_rows_count; ++i)
                res_data[i] = (rows && !(*rows)[i])
                    || left_converted->compareAt(left_is_const ? 0 : i, right_is_const ? 0 : i, *right_converted, 1) == 0;
            return res;
        }

        const auto * left_tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(left.type).get());
        const auto * right_tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(right.type).get());
        if (!left_tuple_type || !right_tuple_type || left_tuple_type->getElements().size() != right_tuple_type->getElements().size())
        {
            ColumnPtr value_cmp = executeNullableWithoutSupertype({left, right}, input_rows_count);
            const auto & value_data = assert_cast<const ColumnUInt8 &>(*value_cmp).getData();
            /// `executeNullableWithoutSupertype` takes the NULLs only from a `ColumnNullable`, while a `Dynamic` or a `Variant`
            /// element of a tuple keeps its own NULLs. So take the NULLs of both operands into account here.
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                const bool left_is_null = left.column->isNullAt(i);
                const bool right_is_null = right.column->isNullAt(i);
                if (left_is_null || right_is_null)
                    res_data[i] = left_is_null && right_is_null;
                else
                    res_data[i] = is_equal_mode ? value_data[i] : !value_data[i];
            }
            return res;
        }

        /// The elements of a constant tuple are compared as constants.
        struct TupleOperand
        {
            ColumnPtr column;
            const ColumnTuple * tuple = nullptr;
            std::optional<NullMapView> null_map;
            bool is_const = false;
        };

        auto split_tuple = [&](const ColumnWithTypeAndName & arg)
        {
            TupleOperand operand;
            operand.column = arg.column;
            operand.is_const = unwrap_const(operand.column);
            const IColumn * column = operand.column.get();
            if (const auto * nullable = checkAndGetColumn<ColumnNullable>(column))
            {
                operand.null_map = nullable->tryGetNullMapData();
                column = &nullable->getNestedColumn();
            }
            operand.tuple = &assert_cast<const ColumnTuple &>(*column);
            return operand;
        };

        auto get_element = [&](const TupleOperand & operand, size_t element) -> ColumnPtr
        {
            const auto & column = operand.tuple->getColumnPtr(element);
            if (operand.is_const)
                return ColumnConst::create(column, input_rows_count);
            return column;
        };

        const TupleOperand left_tuple = split_tuple(left);
        const TupleOperand right_tuple = split_tuple(right);

        auto apply_nulls = [&]
        {
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                const bool left_is_null = left_tuple.null_map && (*left_tuple.null_map)[left_tuple.is_const ? 0 : i];
                const bool right_is_null = right_tuple.null_map && (*right_tuple.null_map)[right_tuple.is_const ? 0 : i];
                if (left_is_null || right_is_null)
                    res_data[i] = left_is_null && right_is_null;
            }
        };

        /// A `NULL` tuple constant decides every row by the NULLs alone. Its elements are only the defaults of their types,
        /// which are not values of the SQL operand, so they are not compared: the comparison could reject them, e.g. the
        /// empty name of a `FixedString` element compared with an `Enum` element with `validate_enum_literals_in_operators`.
        auto is_null_constant = [](const TupleOperand & operand)
        {
            return operand.is_const && operand.null_map && (*operand.null_map)[0];
        };
        if (is_null_constant(left_tuple) || is_null_constant(right_tuple))
        {
            apply_nulls();
            return res;
        }

        /// Like `ColumnTuple::compareAt`, an element is compared only in the rows that the previous elements left undecided:
        /// the rows where a previous element is distinct, or where a tuple is NULL, are not compared any more.
        std::fill(res_data.begin(), res_data.end(), 1);
        IColumn::Filter undecided(input_rows_count);
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            const bool left_is_null = left_tuple.null_map && (*left_tuple.null_map)[left_tuple.is_const ? 0 : i];
            const bool right_is_null = right_tuple.null_map && (*right_tuple.null_map)[right_tuple.is_const ? 0 : i];
            undecided[i] = (!rows || (*rows)[i]) && !left_is_null && !right_is_null;
        }

        for (size_t element = 0; element < left_tuple.tuple->tupleSize(); ++element)
        {
            const size_t undecided_rows = countBytesInFilter(undecided);
            if (undecided_rows == 0)
                break;

            ColumnPtr left_element = get_element(left_tuple, element);
            ColumnPtr right_element = get_element(right_tuple, element);
            const DataTypePtr & left_element_type = left_tuple_type->getElement(element);
            const DataTypePtr & right_element_type = right_tuple_type->getElement(element);

            /// The elements without a `FixedString` are compared in the common type at the positions of the undecided rows,
            /// as at the top of `executeNotDistinctWithFixedString`: filtering them would copy their values, e.g. long strings
            /// that `compareAt` decides by their lengths, and an unchanged column is not copied by the cast.
            if (!left_element_type->onlyNull() && !right_element_type->onlyNull()
                && (left_element_type->equals(*right_element_type) || (!hasFixedString(left_element_type) && !hasFixedString(right_element_type))))
            {
                DataTypePtr common_type = getLeastSupertype(DataTypes{left_element_type, right_element_type});
                ColumnPtr left_converted = castToCompareAtType({left_element, left_element_type, ""}, common_type);
                ColumnPtr right_converted = castToCompareAtType({right_element, right_element_type, ""}, common_type);
                const bool left_is_const = unwrap_const(left_converted);
                const bool right_is_const = unwrap_const(right_converted);
                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    if (undecided[i]
                        && left_converted->compareAt(left_is_const ? 0 : i, right_is_const ? 0 : i, *right_converted, 1) != 0)
                    {
                        res_data[i] = 0;
                        undecided[i] = 0;
                    }
                }
                continue;
            }

            /// A nested tuple is compared at the positions of the undecided rows as well, not filtered: its first elements
            /// may decide the rows without its later elements, e.g. long strings, being copied.
            const auto * left_element_tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(left_element_type).get());
            const auto * right_element_tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(right_element_type).get());
            if (left_element_tuple_type && right_element_tuple_type
                && left_element_tuple_type->getElements().size() == right_element_tuple_type->getElements().size())
            {
                ColumnPtr element_res = executeNotDistinctWithFixedString(
                    {left_element, left_element_type, ""}, {right_element, right_element_type, ""}, input_rows_count, &undecided);
                const auto & element_data = assert_cast<const ColumnUInt8 &>(*element_res).getData();
                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    if (undecided[i] && !element_data[i])
                    {
                        res_data[i] = 0;
                        undecided[i] = 0;
                    }
                }
                continue;
            }

            /// An `Array` or a `Map` is compared in all rows, and the results of the decided rows are ignored: filtering would
            /// copy their nested values, e.g. long strings inside an array of tuples, and their comparison does not throw
            /// (the elements of a NULL tuple are empty arrays or maps).
            const bool compare_all_rows = (isArray(left_element_type) && isArray(right_element_type))
                || (isMap(left_element_type) && isMap(right_element_type));
            if (compare_all_rows)
            {
                ColumnPtr element_res = executeNotDistinctWithFixedString(
                    {left_element, left_element_type, ""}, {right_element, right_element_type, ""}, input_rows_count);
                const auto & element_data = assert_cast<const ColumnUInt8 &>(*element_res).getData();
                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    if (undecided[i] && !element_data[i])
                    {
                        res_data[i] = 0;
                        undecided[i] = 0;
                    }
                }
                continue;
            }

            if (undecided_rows != input_rows_count)
            {
                left_element = left_element->filter(undecided, undecided_rows);
                right_element = right_element->filter(undecided, undecided_rows);
            }

            ColumnPtr element_res = executeNotDistinctWithFixedString(
                {left_element, left_tuple_type->getElement(element), ""},
                {right_element, right_tuple_type->getElement(element), ""},
                undecided_rows);
            const auto & element_data = assert_cast<const ColumnUInt8 &>(*element_res).getData();
            for (size_t i = 0, j = 0; i < input_rows_count; ++i)
            {
                if (!undecided[i])
                    continue;
                if (!element_data[j])
                {
                    res_data[i] = 0;
                    undecided[i] = 0;
                }
                ++j;
            }
        }

        apply_nulls();
        return res;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        ColumnPtr left_col = arguments[0].column;
        ColumnPtr right_col = arguments[1].column;
        const ColumnWithTypeAndName & type_and_name_left_col = arguments[0];
        const ColumnWithTypeAndName & type_and_name_right_col = arguments[1];
        if (!left_col || !right_col)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Function {} received null column: left_col={} right_col={}. "
                            "Please check the input columns.",
                            backQuote(name),
                            left_col ? "NOT NULL" : "NULL",
                            right_col ? "NOT NULL" : "NULL");
        }

        /// `getReturnTypeImpl` also returns `Nothing` for a `Nothing` tuple element, which the default implementation for `Nothing` does not see.
        if (isNothing(result_type))
        {
            if (input_rows_count > 0)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot create non-empty column with type Nothing");
            return result_type->createColumn();
        }

        // To address:
        //   1. Map vs null or
        //   2. Array vs null
        // `isNotDistinctFrom` (`<=>`): value and NULL are never the same -> 0.
        // `isDistinctFrom`: value and NULL are always distinct -> 1.
        if (((isMap(type_and_name_left_col.type) || isArray(type_and_name_left_col.type))
                && type_and_name_right_col.type->onlyNull())
            || ((isMap(type_and_name_right_col.type) || isArray(type_and_name_right_col.type))
                && type_and_name_left_col.type->onlyNull()))
        {
            return result_type->createColumnConst(
                input_rows_count, UInt8(is_equal_mode ? 0 : 1));
        }

        // To address:
        //   1. Variant vs null
        //   2. Dynamic vs null
        if (((isVariant(type_and_name_left_col.type) || isDynamic(type_and_name_left_col.type))
                && type_and_name_right_col.type->onlyNull())
            || ((isVariant(type_and_name_right_col.type) || isDynamic(type_and_name_right_col.type))
                && type_and_name_left_col.type->onlyNull()))
        {
            return executeForVariantOrDynamicAndNull(
                isVariant(type_and_name_left_col.type) || isDynamic(type_and_name_left_col.type)
                    ? type_and_name_left_col
                    : type_and_name_right_col);
        }

        // get common type for null-safe comparison
        DataTypePtr common_type = tryGetLeastSupertype(DataTypes{arguments[0].type, arguments[1].type});
        auto left_nested_type = removeLowCardinalityAndNullable(arguments[0].type);
        auto right_nested_type = removeLowCardinalityAndNullable(arguments[1].type);
        // an aligned string-vs-non-string element cannot take the no-supertype nested path below
        bool has_string_vs_non_string = hasAlignedStringVsNonStringElement(left_nested_type, right_nested_type);
        // A `FixedString` is compared with a `String` zero-padded, while its cast to `String` keeps the padding.
        // So compare the non-NULL values with the comparison of the nested types and combine the null maps separately.
        // The same holds for a `FixedString` inside a composite type, such as `Nullable(Tuple(FixedString(N)))`,
        // where the other elements of a tuple are still compared as in the common type.
        /// A bare `NULL` has no nested values to compare, so it takes the generic path below.
        if (common_type && common_type->isNullable()
            && !arguments[0].type->onlyNull() && !arguments[1].type->onlyNull()
            && !recursiveRemoveLowCardinality(left_nested_type)->equals(*recursiveRemoveLowCardinality(right_nested_type))
            && (hasFixedString(left_nested_type) || hasFixedString(right_nested_type)))
        {
            ColumnPtr res = executeNotDistinctWithFixedString(
                {recursiveRemoveLowCardinality(arguments[0].column), recursiveRemoveLowCardinality(arguments[0].type), arguments[0].name},
                {recursiveRemoveLowCardinality(arguments[1].column), recursiveRemoveLowCardinality(arguments[1].type), arguments[1].name},
                input_rows_count);
            if (!is_equal_mode)
            {
                auto & res_data = assert_cast<ColumnUInt8 &>(res->assumeMutableRef()).getData();
                for (auto & value : res_data)
                    value = !value;
            }
            return res;
        }

        if (common_type)
        {
            // To address: Nullable vs Nullable
            // A `FixedString` vs `String` pair is compared zero-padded by `=`, while the cast to the common type `String`
            // drops the trailing zero bytes of the `FixedString` operand only, so compare the nested values as `=` does.
            // The same holds for such a pair of tuple elements.
            const bool has_zero_padded_strings = (isStringOrFixedString(left_nested_type) && isStringOrFixedString(right_nested_type))
                || hasAlignedStringVsFixedStringElement(left_nested_type, right_nested_type)
                || hasAlignedStringVsFixedStringElement(right_nested_type, left_nested_type);
            if (common_type->isNullable() && has_zero_padded_strings)
                return executeNullableWithoutSupertype(arguments, input_rows_count);
            if (common_type->isNullable())
            {
                ColumnPtr c0_converted = castColumn(arguments[0], common_type);
                ColumnPtr c1_converted = castColumn(arguments[1], common_type);

                auto c_res = ColumnUInt8::create();
                ColumnUInt8::Container & vec_res = c_res->getData();
                vec_res.resize(arguments[0].column->size());
                c0_converted = c0_converted->convertToFullColumnIfConst();
                c1_converted = c1_converted->convertToFullColumnIfConst();

                for (size_t i = 0; i < input_rows_count ; i++)
                    vec_res[i] = c0_converted->compareAt(i, i, *c1_converted, 1) == 0 ? is_equal_mode : !is_equal_mode;

                return c_res;
            }
        }
        else if ((type_and_name_left_col.type->isNullable() || type_and_name_right_col.type->isNullable()) && !has_string_vs_non_string)
        {
            // No common supertype and at least one side is Nullable (e.g. `Nullable(UInt64)` vs
            // `Nullable(Int64)`).
            return executeNullableWithoutSupertype(arguments, input_rows_count);
        }

        // To address: two empty tuples, also as elements of the tuples compared below. `FunctionComparison` does not
        // compare them, while they are not distinct when wrapped in `Nullable` and compared as whole values above.
        auto is_empty_tuple = [](const DataTypePtr & type)
        {
            const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get());
            return tuple_type && tuple_type->getElements().empty();
        };
        if (is_empty_tuple(arguments[0].type) && is_empty_tuple(arguments[1].type))
            return result_type->createColumnConst(input_rows_count, UInt8(is_equal_mode ? 1 : 0));

        // To address regular case (also covers types with no common supertype that are not Nullable,
        // e.g. `UInt64` vs `Int64` and `Array(UInt64)` vs `Array(Int64)`;
        ColumnPtr res;
        FunctionOverloadResolverPtr comparator
            = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionComparison<CompareOp, CompareName, true /*is null safe cmp mode*/>>(params));

        auto executable_func = comparator->build(arguments);
        auto data_type = executable_func->getResultType();
        res = executable_func->execute(arguments, data_type, input_rows_count, /* dry_run = */ false);

        return res;
    }
};
}
