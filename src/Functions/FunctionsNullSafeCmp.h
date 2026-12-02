#pragma once
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/Serializations/SerializationFixedStringWithTextRepresentation.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/IDataType.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionsComparison.h>
#include <Interpreters/convertFieldToType.h>
#include <Common/quoteString.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnNullable.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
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

    /// A `String` that faces a `FixedString(N, 'representation')` is parsed, and the empty default of the dictionary of a `LowCardinality`
    /// is not a valid text.
    [[nodiscard]] bool canBeExecutedOnDefaultArguments(const ColumnsWithTypeAndName & arguments) const override
    {
        return arguments.size() != 2 || !isStringFacingTextRepresentation(arguments[0].type, arguments[1].type);
    }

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
            return std::make_shared<DataTypeNothing>();

        if ((isMap(left_ele_type) && right_ele_type->onlyNull())
                || (left_ele_type->onlyNull() && isMap(right_ele_type))
                || (isArray(left_ele_type) && right_ele_type->onlyNull())
                || (left_ele_type->onlyNull() && isArray(right_ele_type)))
        {
            return std::make_shared<DataTypeUInt8>();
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

        return std::make_shared<DataTypeUInt8>();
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

    /// A `String` compared with a `FixedString(N, 'representation')` is parsed as a text, which throws if the text is not valid.
    /// The nested value behind a NULL is the empty string, so write a valid text there: the result for these rows is replaced anyway.
    static void replaceNullSlotsWithValidText(ColumnWithTypeAndName & nested, const ColumnPtr & null_map, const ColumnWithTypeAndName & other)
    {
        if (!null_map || !WhichDataType(nested.type).isString())
            return;
        const auto * fixed_string = typeid_cast<const DataTypeFixedString *>(other.type.get());
        const auto * strings = checkAndGetColumn<ColumnString>(nested.column.get());
        if (!fixed_string || !fixed_string->hasCustomTextRepresentation() || !strings)
            return;

        const size_t n = fixed_string->getN();
        const auto representation = fixed_string->getTextRepresentation();
        const String zeros(n, '\0');
        std::string text(SerializationFixedStringWithTextRepresentation::maxEncodedSize(representation, n), '\0');
        text.resize(SerializationFixedStringWithTextRepresentation::encode(representation, n, reinterpret_cast<const UInt8 *>(zeros.data()), text.data()));

        const auto & null_data = assert_cast<const ColumnUInt8 &>(*null_map).getData();
        auto replaced = ColumnString::create();
        for (size_t i = 0; i < strings->size(); ++i)
        {
            if (null_data[i])
                replaced->insertData(text.data(), text.size());
            else
                replaced->insertFrom(*strings, i);
        }
        nested.column = std::move(replaced);
    }

    /// Null-safe comparison for types that have no least common supertype (e.g.
    /// `Nullable(UInt64)` vs `Nullable(Int64)`).
    [[nodiscard]] ColumnPtr executeNullableWithoutSupertype(const ColumnsWithTypeAndName & columns_with_type_and_name, size_t input_rows_count) const
    {
        auto extract_nested_column_info = [](const ColumnWithTypeAndName & arg, ColumnPtr & null_map, ColumnWithTypeAndName & nested)
        {
            ColumnPtr full_column = arg.column->convertToFullColumnIfConst();
            if (const auto * nullable = checkAndGetColumn<ColumnNullable>(full_column.get()))
            {
                null_map = nullable->getNullMapColumnPtr();
                nested.column = nullable->getNestedColumnPtr();
                nested.type = removeNullable(arg.type);
            }
            else
            {
                null_map = nullptr;
                nested.column = full_column;
                nested.type = arg.type;
            }
        };

        ColumnPtr left_null_map;
        ColumnPtr right_null_map;
        ColumnWithTypeAndName left_nested;
        ColumnWithTypeAndName right_nested;
        extract_nested_column_info(columns_with_type_and_name[0], left_null_map, left_nested);
        extract_nested_column_info(columns_with_type_and_name[1], right_null_map, right_nested);
        replaceNullSlotsWithValidText(left_nested, left_null_map, right_nested);
        replaceNullSlotsWithValidText(right_nested, right_null_map, left_nested);

        /// Accurate value comparison of the non-Nullable nested columns (always yields UInt8).
        FunctionOverloadResolverPtr comparator = std::make_unique<FunctionToOverloadResolverAdaptor>(
            std::make_shared<FunctionComparison<CompareOp, CompareName, true /*is null safe*/>>(params));

        ColumnsWithTypeAndName nested_args{left_nested, right_nested};
        auto executable = comparator->build(nested_args);
        ColumnPtr value_cmp = executable->execute(nested_args, executable->getResultType(), input_rows_count, /* dry_run = */ false);
        value_cmp = value_cmp->convertToFullColumnIfConst();

        const auto & value_data = assert_cast<const ColumnUInt8 &>(*value_cmp).getData();
        const ColumnUInt8::Container * left_nulls
            = left_null_map ? &assert_cast<const ColumnUInt8 &>(*left_null_map).getData() : nullptr;
        const ColumnUInt8::Container * right_nulls
            = right_null_map ? &assert_cast<const ColumnUInt8 &>(*right_null_map).getData() : nullptr;

        auto res = ColumnUInt8::create(input_rows_count);
        auto & res_data = res->getData();
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            const bool left_is_null = left_nulls && (*left_nulls)[i];
            const bool right_is_null = right_nulls && (*right_nulls)[i];

            if (left_is_null && right_is_null)
                res_data[i] = is_equal_mode ? 1 : 0;
            else if (left_is_null != right_is_null)
                res_data[i] = is_equal_mode ? 0 : 1;
            else
                res_data[i] = value_data[i];
        }
        return res;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments_, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        /// A `String` is parsed when it faces a `FixedString(N, 'representation')`, and the dictionary of a `LowCardinality` holds
        /// a default value that is not a valid text, so compare the values of the rows only.
        ColumnsWithTypeAndName arguments = arguments_;
        if (arguments.size() == 2 && (hasFixedStringWithTextRepresentation(*arguments[0].type) || hasFixedStringWithTextRepresentation(*arguments[1].type)))
        {
            for (auto & argument : arguments)
            {
                if (argument.column && argument.type->lowCardinality())
                {
                    argument.column = argument.column->convertToFullColumnIfLowCardinality();
                    argument.type = removeLowCardinality(argument.type);
                }
            }
        }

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
