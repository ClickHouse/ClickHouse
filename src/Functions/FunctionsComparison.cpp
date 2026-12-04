#include <Functions/FunctionsComparison.h>

#include <Common/typeid_cast.h>


namespace DB
{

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

}
