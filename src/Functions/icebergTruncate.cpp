#include <Functions/FunctionFactory.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnString.h>
#include <Columns/IColumn.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>
#include <base/arithmeticOverflow.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int DECIMAL_OVERFLOW;
}

namespace
{

/// `v - floormod(v, width)` on the unscaled value `v`, the scale is kept.
template <typename T>
ColumnPtr truncateDecimal(const ColumnPtr & column, Int64 width)
{
    using NativeType = typename T::NativeType;
    /// `Int64` for `Decimal32`, so that a width above the `Int32` range is not narrowed.
    using CalcType = std::conditional_t<std::is_same_v<T, Decimal32>, Int64, NativeType>;

    const auto full_column = column->convertToFullColumnIfConst();
    const auto * src = checkAndGetColumn<ColumnDecimal<T>>(full_column.get());
    if (!src)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected decimal data type");

    const auto & src_data = src->getData();
    auto result = ColumnDecimal<T>::create(src_data.size(), src->getScale());
    auto & result_data = result->getData();
    const CalcType w = width;
    for (size_t i = 0; i < src_data.size(); ++i)
    {
        const CalcType v = src_data[i].value;
        CalcType r = v % w;
        if (r < 0)
            r += w;
        CalcType truncated;
        bool overflow = common::subOverflow(v, r, truncated);
        if constexpr (std::is_same_v<T, Decimal32>)
            overflow = overflow || truncated < std::numeric_limits<Int32>::min();
        if (overflow)
            throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Decimal math overflow");
        result_data[i] = static_cast<NativeType>(truncated);
    }
    return result;
}

/// This function specification https://iceberg.apache.org/spec/#truncate-transform-details
class FunctionIcebergTruncate final : public IFunction
{

public:
    static inline const char * name = "icebergTruncate";

    explicit FunctionIcebergTruncate(ContextPtr)
    {
    }

    static FunctionPtr create(ContextPtr context_)
    {
        return std::make_shared<FunctionIcebergTruncate>(context_);
    }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] bool isVariadic() const override
    {
        return false;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 2;
    }

    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0}; }

    /// Documentation-only — implements the Iceberg `truncate(W, v)` transform.
    /// For string-like inputs the result is `String`; integers widen via internal
    /// `plus`/`minus` calls (e.g. `UInt32 -> Int64`) and `Decimal(P, S)` becomes
    /// `Decimal(max P, S)`, which isn't expressible in the DSL.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(const UInt, StringOrFixedString | NativeInteger | Decimal) -> Any";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        DataTypes data_types(arguments.size());
        for (size_t i = 0; i < arguments.size(); ++i)
            data_types[i] = arguments[i].type;
        return getReturnTypeImpl(data_types);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        /// You may ask, why use global context and not the context provided
        /// in create/Constructor? Two reasons:
        /// 1. We need context only to access global functions factory, that is why global context is the most suitable
        /// 2. It's terribly unsafe to store ContextPtr inside function because function object is so low-level
        /// that it can be stored in multiple other objects which itself stored in global context.
        /// Very common example ContextPtr->Storage->KeyDescription->Expressions->Function->ContextPtr oops
        /// here we have a loop and memory leak.
        auto context = Context::getGlobalContextInstance();

        if (arguments.size() != 2)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Incorrect number of arguments: expected 2 arguments");

        const auto & truncate_number = arguments[0];
        if (!WhichDataType(truncate_number).isNativeUInt())
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "First argument should be UInt data type");

        const auto & truncate_type = arguments[1];
        WhichDataType which_truncate(truncate_type);
        if (!which_truncate.isDecimal() && !which_truncate.isStringOrFixedString() && !which_truncate.isNativeInteger())
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Second argument must be of native integer type, String/FixedString, Decimal");

        if (which_truncate.isStringOrFixedString())
        {
            return std::make_shared<DataTypeString>();
        }
        else if (which_truncate.isUInt64())
        {
            /// `value - value mod N` is in `[0, value]`, which the `Int64` result of `minus` cannot hold.
            return std::make_shared<DataTypeUInt64>();
        }
        else if (which_truncate.isDecimal())
        {
            const UInt32 scale = getDecimalScale(*truncate_type);
            if (which_truncate.isDecimal32())
                return createDecimalMaxPrecision<Decimal32>(scale);
            if (which_truncate.isDecimal64())
                return createDecimalMaxPrecision<Decimal64>(scale);
            if (which_truncate.isDecimal128())
                return createDecimalMaxPrecision<Decimal128>(scale);
            if (which_truncate.isDecimal512())
                return createDecimalMaxPrecision<Decimal512>(scale);
            return createDecimalMaxPrecision<Decimal256>(scale);
        }
        else
        {
            auto get_column_const = [] (const DataTypePtr data_type)
            {
                return ColumnWithTypeAndName(data_type->createColumnConst(1, data_type->getDefault()), data_type, "");
            };

            ColumnsWithTypeAndName modulo_arguments = {get_column_const(arguments[1]), get_column_const(arguments[0])};

            auto modulo_func = FunctionFactory::instance().get("positiveModulo", context)->build(modulo_arguments);
            auto modulo_result_type = modulo_func->getResultType();
            auto minus_arguments = {get_column_const(arguments[1]), get_column_const(modulo_result_type)};
            auto minus_func = FunctionFactory::instance().get("minus", context)->build(minus_arguments);
            auto minus_result_type = minus_func->getResultType();

            return minus_result_type;
        }

    }

    [[nodiscard]] bool hasInformationAboutMonotonicity() const override { return true; }

    [[nodiscard]] Monotonicity getMonotonicityForRange(const IDataType & type, const Field &, const Field &) const override
    {
        /// For `Int64`, `value - value mod N` of the lowest values is below the `Int64` minimum and wraps around.
        if (WhichDataType(removeLowCardinalityAndNullable(type.getPtr())).isInt64())
            return {};
        return { .is_monotonic = true, .is_always_monotonic = true };
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        auto value = (*arguments[0].column)[0].safeGet<Int64>();
        if (value <= 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function icebergTruncate accepts only positive width");

        auto context = Context::getGlobalContextInstance();
        WhichDataType which_truncate(arguments[1].type);
        if (which_truncate.isStringOrFixedString())
        {
            auto string_arguments = {arguments[1], arguments[0]};
            if (which_truncate.isFixedString())
            {
                auto substr_func = FunctionFactory::instance().get("left", context)->build(string_arguments);
                return substr_func->execute(string_arguments, std::make_shared<DataTypeString>(), input_rows_count, false);
            }
            else
            {
                auto substr_func = FunctionFactory::instance().get("leftUTF8", context)->build(string_arguments);
                return substr_func->execute(string_arguments, std::make_shared<DataTypeString>(), input_rows_count, false);
            }
        }
        else if (which_truncate.isDecimal())
        {
            if (checkDecimal<Decimal32>(*arguments[1].type))
                return truncateDecimal<Decimal32>(arguments[1].column, value);
            if (checkDecimal<Decimal64>(*arguments[1].type))
                return truncateDecimal<Decimal64>(arguments[1].column, value);
            if (checkDecimal<Decimal128>(*arguments[1].type))
                return truncateDecimal<Decimal128>(arguments[1].column, value);
            if (checkDecimal<Decimal256>(*arguments[1].type))
                return truncateDecimal<Decimal256>(arguments[1].column, value);
            if (checkDecimal<Decimal512>(*arguments[1].type))
                return truncateDecimal<Decimal512>(arguments[1].column, value);
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected decimal data type");
        }
        else if (which_truncate.isNativeInteger())
        {
            ColumnsWithTypeAndName modulo_arguments = {arguments[1], arguments[0]};

            auto modulo_func = FunctionFactory::instance().get("positiveModulo", context)->build(modulo_arguments);
            auto modulo_result_type = modulo_func->getResultType();
            auto modulo_result = modulo_func->execute(modulo_arguments, modulo_result_type, input_rows_count, false);
            ColumnWithTypeAndName modulo_result_with_type(modulo_result, modulo_result_type, "");
            auto minus_arguments = {arguments[1], modulo_result_with_type};
            auto minus_func = FunctionFactory::instance().get("minus", context)->build(minus_arguments);
            auto minus_result_type = minus_func->getResultType();
            auto minus_result = minus_func->execute(minus_arguments, minus_result_type, input_rows_count, false);
            if (which_truncate.isUInt64())
                return castColumn({minus_result, minus_result_type, ""}, result_type);
            return minus_result;
        }

        std::unreachable();
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override
    {
        return true;
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return std::make_shared<DataTypeString>();
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
};

}

REGISTER_FUNCTION(IcebergTruncate)
{
    FunctionDocumentation::Description description = R"(Implements logic of iceberg truncate transform: https://iceberg.apache.org/spec/#truncate-transform-details.)";
    FunctionDocumentation::Syntax syntax = "icebergTruncate(N, value)";
    FunctionDocumentation::Arguments arguments = {{"value", "The value to transform.", {"String", "(U)Int*", "Decimal"}}};
    FunctionDocumentation::ReturnedValue returned_value = {"The same type as the argument"};
    FunctionDocumentation::Examples examples = {{"Example", "SELECT icebergTruncate(3, 'iceberg')", "ice"}};
    FunctionDocumentation::IntroducedIn introduced_in = {25, 3};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;

    factory.registerFunction<FunctionIcebergTruncate>({description, syntax, arguments, {}, returned_value, examples, introduced_in, category});
}

}
