#include <Functions/FunctionsComparison.h>

#include <Functions/IFunctionAdaptors.h>
#include <Common/typeid_cast.h>


namespace DB
{

/// Instantiated in equals.cpp, notEquals.cpp, less.cpp, greater.cpp, lessOrEquals.cpp, greaterOrEquals.cpp.
extern template class FunctionComparison<EqualsOp, NameEquals>;
extern template class FunctionComparison<NotEqualsOp, NameNotEquals>;
extern template class FunctionComparison<LessOp, NameLess>;
extern template class FunctionComparison<GreaterOp, NameGreater>;
extern template class FunctionComparison<LessOrEqualsOp, NameLessOrEquals>;
extern template class FunctionComparison<GreaterOrEqualsOp, NameGreaterOrEquals>;

FunctionOverloadResolverPtr createComparisonOverloadResolver(std::string_view name, const ComparisonParams & params)
{
    auto make = [&]<template <typename, typename> class Op, typename Name>() -> FunctionOverloadResolverPtr
    {
        return std::make_shared<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionComparison<Op, Name>>(params));
    };

    if (name == NameEquals::name)
        return make.template operator()<EqualsOp, NameEquals>();
    if (name == NameNotEquals::name)
        return make.template operator()<NotEqualsOp, NameNotEquals>();
    if (name == NameLess::name)
        return make.template operator()<LessOp, NameLess>();
    if (name == NameGreater::name)
        return make.template operator()<GreaterOp, NameGreater>();
    if (name == NameLessOrEquals::name)
        return make.template operator()<LessOrEqualsOp, NameLessOrEquals>();
    if (name == NameGreaterOrEquals::name)
        return make.template operator()<GreaterOrEqualsOp, NameGreaterOrEquals>();
    return nullptr;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The values of a column of numbers, or of a constant with such a column inside.
struct NumericArgument
{
    const void * data = nullptr;
    /// The position of the type of the values in the list of types.
    size_t type_position = 0;
    bool is_const = false;
};

template <typename... Ts>
bool getNumericArgument(const IColumn & column, TypeList<Ts...>, NumericArgument & argument)
{
    const IColumn * data_column = &column;
    if (const auto * column_const = checkAndGetColumn<ColumnConst>(&column))
    {
        data_column = &column_const->getDataColumn();
        argument.is_const = true;
    }

    bool found = false;
    auto check = [&]<typename T>(TypeList<T>)
    {
        if (found)
            return;

        if (const auto * column_vector = typeid_cast<const ColumnVector<T> *>(data_column))
        {
            argument.data = column_vector->getData().data();
            found = true;
        }
        else
            ++argument.type_position;
    };
    (check(TypeList<Ts>{}), ...);

    return found;
}

ColumnPtr compare(const NumComparisonKernels & kernels, const NumericArgument & left, const NumericArgument & right, size_t size)
{
    if (left.is_const && right.is_const)
    {
        UInt8 res = 0;
        kernels.vector_vector(left.data, right.data, &res, 1);
        return DataTypeUInt8().createColumnConst(size, toField(res));
    }

    auto col_res = ColumnUInt8::create(size);
    UInt8 * res_data = col_res->getData().data();

    if (left.is_const)
        kernels.constant_vector(right.data, left.data, res_data, size);
    else if (right.is_const)
        kernels.vector_constant(left.data, right.data, res_data, size);
    else
        kernels.vector_vector(left.data, right.data, res_data, size);

    return col_res;
}

}

ColumnPtr executeNumComparison(const NumComparisonTable & table, const IColumn & left, const IColumn & right, const char * function_name)
{
    NumericArgument left_argument;
    if (!getNumericArgument(left, ComparisonNumberTypes{}, left_argument))
        return nullptr;

    NumericArgument right_argument;
    if (!getNumericArgument(right, ComparisonNumberTypes{}, right_argument))
        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of second argument of function {}", right.getName(), function_name);

    const NumComparisonKernels & kernels = table[left_argument.type_position][right_argument.type_position];
    /// A pair of a 512-bit integer with another type has no loops: the caller converts such arguments in advance.
    if (!kernels.vector_vector)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "No comparison of the columns {} and {} in function {}", left.getName(), right.getName(), function_name);

    return compare(kernels, left_argument, right_argument, left.size());
}

ColumnPtr executeNumComparisonOfSameType(const NumComparisonSameTypeTable & table, const IColumn & left, const IColumn & right)
{
    NumericArgument left_argument;
    NumericArgument right_argument;
    if (!getNumericArgument(left, ComparisonSameTypes{}, left_argument)
        || !getNumericArgument(right, ComparisonSameTypes{}, right_argument)
        || left_argument.type_position != right_argument.type_position)
        return nullptr;

    return compare(table[left_argument.type_position], left_argument, right_argument, left.size());
}

#if USE_EMBEDDED_COMPILER

namespace
{

/// The common type of two native numbers: the compiled code converts both sides to it and compares them.
struct CompiledComparisonType
{
    DataTypePtr (*create)() = nullptr;
    bool is_signed = false;
};

template <typename T>
DataTypePtr createNumberType()
{
    return make_intrusive<DataTypeNumber<T>>();
}

template <typename... Ts>
bool castToCompilableComparisonType(const IDataType * type, TypeList<Ts...>, auto && f)
{
    return castTypeToEither<DataTypeNumber<Ts>...>(type, std::forward<decltype(f)>(f));
}

/// `Date`, `Date32` and `DateTime`, which are the numbers of days or seconds they hold.
bool isDateLike(const IDataType & type)
{
    const WhichDataType which(type);
    return which.isDateOrDate32() || which.isDateTime();
}

/// The type a value is compared as. `FunctionComparison` compares a float with a `Decimal` as two `Float64`, and a
/// `Decimal32` or `Decimal64` converts to `Float64` the same way here and in `DecimalUtils::convertTo`: its integer
/// divided by the multiplier of its scale. A wider `Decimal` is not compiled: its integer converts through `long double`,
/// rounded twice.
const IDataType * comparedAs(const IDataType * type, const IDataType * other)
{
    static const DataTypeFloat64 float64;
    const WhichDataType which(*type);
    return (which.isDecimal32() || which.isDecimal64()) && WhichDataType(*other).isNativeFloat() ? &float64 : type;
}

/// Returns false if the comparison of the types is not compiled: one of them is not a native number,
/// or they do not have a common native type (it is wider than 64 bits).
bool findCompiledComparisonType(const IDataType * left_type, const IDataType * right_type, CompiledComparisonType & res)
{
    return castToCompilableComparisonType(comparedAs(left_type, right_type), CompilableComparisonTypes{}, [&](const auto & left)
    {
        return castToCompilableComparisonType(comparedAs(right_type, left_type), CompilableComparisonTypes{}, [&](const auto & right)
        {
            using LeftType = typename std::decay_t<decltype(left)>::FieldType;
            using RightType = typename std::decay_t<decltype(right)>::FieldType;
            using PromotedType = typename NumberTraits::ResultOfIf<LeftType, RightType>::Type;

            if constexpr (std::is_integral_v<PromotedType> || std::is_floating_point_v<PromotedType>)
            {
                res.create = &createNumberType<PromotedType>;
                res.is_signed = std::is_signed_v<PromotedType>;
                return true;
            }
            return false;
        });
    });
}

}

bool isCompilableComparison(const DataTypes & arguments, const DataTypePtr & result_type)
{
    if (2 != arguments.size())
        return false;

    if (!canBeNativeType(*arguments[0]) || !canBeNativeType(*arguments[1]) || !canBeNativeType(*result_type))
        return false;

    /// A date is compared with a date of the same type, as the numbers that hold them. One of another type, of a
    /// `DateTime` with a `Date` or of a date with a number, is converted first.
    if (isDateLike(*arguments[0]) || isDateLike(*arguments[1]))
        return arguments[0]->equals(*arguments[1]);

    CompiledComparisonType promoted;
    return findCompiledComparisonType(arguments[0].get(), arguments[1].get(), promoted);
}

llvm::Value * compileComparison(
    llvm::IRBuilderBase & builder, const ValuesWithType & arguments, CompileComparisonOperation compile_operation)
{
    chassert(2 == arguments.size());

    auto & b = static_cast<llvm::IRBuilder<> &>(builder);
    if (isDateLike(*arguments[0].type))
    {
        const bool is_signed = WhichDataType(arguments[0].type).isDate32();
        return b.CreateSelect(compile_operation(b, arguments[0].value, arguments[1].value, is_signed), b.getInt8(1), b.getInt8(0));
    }

    CompiledComparisonType promoted;
    if (!findCompiledComparisonType(arguments[0].type.get(), arguments[1].type.get(), promoted))
        return nullptr;

    auto promoted_type = promoted.create();
    auto * left_value = nativeCastWithDecimalScale(b, arguments[0], promoted_type);
    auto * right_value = nativeCastWithDecimalScale(b, arguments[1], promoted_type);
    return b.CreateSelect(compile_operation(b, left_value, right_value, promoted.is_signed), b.getInt8(1), b.getInt8(0));
}

#endif

}
