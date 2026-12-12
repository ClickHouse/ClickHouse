#include <Functions/FunctionsComparison.h>

#include <Common/typeid_cast.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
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

    return compare(table[left_argument.type_position][right_argument.type_position], left_argument, right_argument, left.size());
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
    return std::make_shared<DataTypeNumber<T>>();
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

/// A `Decimal32` or `Decimal64` and a float, which `FunctionComparison` compares by converting both to `Float64`: the
/// integer of the `Decimal` converted to `Float64` and divided by the multiplier of its scale, which is exact in `Float64`.
/// The compiled code does the same, and its results are the same. A wider `Decimal` is not compiled: its integer is converted
/// through `long double`, rounded twice, so its `Float64` may differ from the one of the compiled conversion.
bool isDecimalAndFloat(const IDataType & left_type, const IDataType & right_type)
{
    const auto is_decimal = [](const IDataType & type)
    {
        const WhichDataType which(type);
        return which.isDecimal32() || which.isDecimal64();
    };
    const auto is_float = [](const IDataType & type)
    {
        const WhichDataType which(type);
        return which.isFloat32() || which.isFloat64();
    };
    return (is_decimal(left_type) && is_float(right_type)) || (is_float(left_type) && is_decimal(right_type));
}

/// Returns false if the comparison of the types is not compiled: one of them is not a native number,
/// or they do not have a common native type (it is wider than 64 bits).
bool findCompiledComparisonType(const IDataType * left_type, const IDataType * right_type, CompiledComparisonType & res)
{
    return castToCompilableComparisonType(left_type, CompilableComparisonTypes{}, [&](const auto & left)
    {
        return castToCompilableComparisonType(right_type, CompilableComparisonTypes{}, [&](const auto & right)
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

    if (isDecimalAndFloat(*arguments[0], *arguments[1]))
        return true;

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

    if (isDecimalAndFloat(*arguments[0].type, *arguments[1].type))
    {
        const auto float64 = std::make_shared<DataTypeFloat64>();
        auto * left_value = nativeCastWithDecimalScale(b, arguments[0], float64);
        auto * right_value = nativeCastWithDecimalScale(b, arguments[1], float64);
        return b.CreateSelect(compile_operation(b, left_value, right_value, true), b.getInt8(1), b.getInt8(0));
    }

    CompiledComparisonType promoted;
    if (!findCompiledComparisonType(arguments[0].type.get(), arguments[1].type.get(), promoted))
        return nullptr;

    auto promoted_type = promoted.create();
    auto * left_value = nativeCast(b, arguments[0], promoted_type);
    auto * right_value = nativeCast(b, arguments[1], promoted_type);
    return b.CreateSelect(compile_operation(b, left_value, right_value, promoted.is_signed), b.getInt8(1), b.getInt8(0));
}

#endif

}
