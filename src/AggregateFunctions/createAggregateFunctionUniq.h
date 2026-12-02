#pragma once

#include <AggregateFunctions/AggregateFunctionUniq.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <AggregateFunctions/Helpers.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeUUID.h>

#include "config.h"

/// The factories of the `uniq` family of aggregate functions. Each instantiation used by
/// `registerAggregateFunctionsUniq` is compiled in its own translation unit, because together
/// they made `AggregateFunctionUniq.cpp` one of the slowest files to compile.

namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

template <typename Data>
AggregateFunctionPtr createUniqWithNumericType(const IDataType & argument_type, const DataTypes & argument_types)
{
    WhichDataType which(argument_type);
#define DISPATCH(TYPE) \
    if (which.idx == TypeIndex::TYPE) return std::make_shared<AggregateFunctionUniq<TYPE, ColumnVector<TYPE>, Data>>(argument_types);
    FOR_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH
    if (which.idx == TypeIndex::Enum8) return std::make_shared<AggregateFunctionUniq<Int8, ColumnVector<Int8>, Data>>(argument_types);
    if (which.idx == TypeIndex::Enum16) return std::make_shared<AggregateFunctionUniq<Int16, ColumnVector<Int16>, Data>>(argument_types);
    return nullptr;
}

template <template <typename, bool> typename Data, bool is_able_to_parallelize_merge>
AggregateFunctionPtr createUniqWithNumericType(const IDataType & argument_type, const DataTypes & argument_types)
{
    WhichDataType which(argument_type);
#define DISPATCH(TYPE) \
    if (which.idx == TypeIndex::TYPE) return std::make_shared<AggregateFunctionUniq<TYPE, ColumnVector<TYPE>, Data<TYPE, is_able_to_parallelize_merge>>>(argument_types);
    FOR_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH
    if (which.idx == TypeIndex::Enum8) return std::make_shared<AggregateFunctionUniq<Int8, ColumnVector<Int8>, Data<Int8, is_able_to_parallelize_merge>>>(argument_types);
    if (which.idx == TypeIndex::Enum16) return std::make_shared<AggregateFunctionUniq<Int16, ColumnVector<Int16>, Data<Int16, is_able_to_parallelize_merge>>>(argument_types);
    return nullptr;
}

/** `DataForVariadic` is a data structure that will be used for `uniq` aggregate function of multiple arguments.
  * It differs, for example, in that it uses a trivial hash function, since `uniq` of many arguments first hashes them out itself.
  */
template <typename Data, template <bool, bool> typename DataForVariadic>
AggregateFunctionPtr
createAggregateFunctionUniq(const std::string & name, const DataTypes & argument_types, const Array & params, const Settings *)
{
    assertNoParameters(name, params);

    if (argument_types.empty())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Incorrect number of arguments for aggregate function {}", name);

    bool use_exact_hash_function = !isAllArgumentsContiguousInMemory(argument_types);

    if (argument_types.size() == 1)
    {
        const IDataType & argument_type = *argument_types[0];

        AggregateFunctionPtr res(createUniqWithNumericType<Data>(*argument_types[0], argument_types));

        WhichDataType which(argument_type);
        if (res)
        {
            return res;
        }
        if (which.isDate())
        {
            using T = DataTypeDate::FieldType;
            return std::make_shared<AggregateFunctionUniq<T, ColumnVector<T>, Data>>(argument_types);
        }
        if (which.isDate32())
        {
            using T = DataTypeDate32::FieldType;
            return std::make_shared<AggregateFunctionUniq<T, ColumnVector<T>, Data>>(argument_types);
        }
        if (which.isDateTime())
        {
            using T = DataTypeDateTime::FieldType;
            return std::make_shared<AggregateFunctionUniq<T, ColumnVector<T>, Data>>(argument_types);
        }
        if (which.isString())
        {
            using T = std::string_view;
            return std::make_shared<AggregateFunctionUniq<T, ColumnString, Data>>(argument_types);
        }
        if (which.isFixedString())
        {
            using T = std::string_view;
            return std::make_shared<AggregateFunctionUniq<T, ColumnFixedString, Data>>(argument_types);
        }
        if (which.isUUID())
        {
            using T = DataTypeUUID::FieldType;
            return std::make_shared<AggregateFunctionUniq<T, ColumnVector<T>, Data>>(argument_types);
        }
        if (which.isIPv4())
        {
            using T = DataTypeIPv4::FieldType;
            return std::make_shared<AggregateFunctionUniq<T, ColumnVector<T>, Data>>(argument_types);
        }
        if (which.isIPv6())
        {
            using T = DataTypeIPv6::FieldType;
            return std::make_shared<AggregateFunctionUniq<T, ColumnVector<T>, Data>>(argument_types);
        }
        if (which.isTuple())
        {
            if (use_exact_hash_function)
                return std::make_shared<AggregateFunctionUniqVariadic<DataForVariadic<true, true>>>(argument_types);

            return std::make_shared<AggregateFunctionUniqVariadic<DataForVariadic<false, true>>>(argument_types);
        }
    }

    /// "Variadic" method also works as a fallback generic case for single argument.
    if (use_exact_hash_function)
        return std::make_shared<AggregateFunctionUniqVariadic<DataForVariadic<true, false>>>(argument_types);
    return std::make_shared<AggregateFunctionUniqVariadic<DataForVariadic<false, false>>>(argument_types);
}

template <bool is_exact, template <typename, bool> typename Data, template <bool, bool, bool> typename DataForVariadic, bool is_able_to_parallelize_merge>
AggregateFunctionPtr
createAggregateFunctionUniq(const std::string & name, const DataTypes & argument_types, const Array & params, const Settings *)
{
    assertNoParameters(name, params);

    if (argument_types.empty())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Incorrect number of arguments for aggregate function {}", name);

    /// We use exact hash function if the user wants it;
    /// or if the arguments are not contiguous in memory, because only exact hash function have support for this case.
    bool use_exact_hash_function = is_exact || !isAllArgumentsContiguousInMemory(argument_types);

    if (argument_types.size() == 1)
    {
        const IDataType & argument_type = *argument_types[0];

        AggregateFunctionPtr res(createUniqWithNumericType<Data, is_able_to_parallelize_merge>(*argument_types[0], argument_types));

        if (res)
            return res;

        WhichDataType which(argument_type);
        if (which.isDate())
        {
            using T = DataTypeDate::FieldType;
            return std::make_shared<AggregateFunctionUniq<T, ColumnVector<T>, Data<T, is_able_to_parallelize_merge>>>(argument_types);
        }
        if (which.isDate32())
        {
            using T = DataTypeDate32::FieldType;
            return std::make_shared<AggregateFunctionUniq<T, ColumnVector<T>, Data<T, is_able_to_parallelize_merge>>>(argument_types);
        }
        if (which.isDateTime())
        {
            using T = DataTypeDateTime::FieldType;
            return std::make_shared<AggregateFunctionUniq<T, ColumnVector<T>, Data<T, is_able_to_parallelize_merge>>>(argument_types);
        }
        if (which.isString())
        {
            using T = std::string_view;
            return std::make_shared<AggregateFunctionUniq<T, ColumnString, Data<T, is_able_to_parallelize_merge>>>(argument_types);
        }
        if (which.isFixedString())
        {
            using T = std::string_view;
            return std::make_shared<AggregateFunctionUniq<T, ColumnFixedString, Data<T, is_able_to_parallelize_merge>>>(argument_types);
        }
        if (which.isUUID())
        {
            using T = DataTypeUUID::FieldType;
            return std::make_shared<AggregateFunctionUniq<T, ColumnVector<T>, Data<T, is_able_to_parallelize_merge>>>(argument_types);
        }
        if (which.isIPv4())
        {
            using T = DataTypeIPv4::FieldType;
            return std::make_shared<AggregateFunctionUniq<T, ColumnVector<T>, Data<T, is_able_to_parallelize_merge>>>(argument_types);
        }
        if (which.isIPv6())
        {
            using T = DataTypeIPv6::FieldType;
            return std::make_shared<AggregateFunctionUniq<T, ColumnVector<T>, Data<T, is_able_to_parallelize_merge>>>(argument_types);
        }
        if (which.isTuple())
        {
            if (use_exact_hash_function)
                return std::make_shared<AggregateFunctionUniqVariadic<DataForVariadic<true, true, is_able_to_parallelize_merge>>>(argument_types);

            return std::make_shared<AggregateFunctionUniqVariadic<DataForVariadic<false, true, is_able_to_parallelize_merge>>>(argument_types);
        }
    }

    /// "Variadic" method also works as a fallback generic case for single argument.
    if (use_exact_hash_function)
        return std::make_shared<AggregateFunctionUniqVariadic<DataForVariadic<true, false, is_able_to_parallelize_merge>>>(argument_types);

    return std::make_shared<AggregateFunctionUniqVariadic<DataForVariadic<false, false, is_able_to_parallelize_merge>>>(argument_types);
}

extern template AggregateFunctionPtr createAggregateFunctionUniq<AggregateFunctionUniqUniquesHashSetData, AggregateFunctionUniqUniquesHashSetDataForVariadic>(
    const std::string &, const DataTypes &, const Array &, const Settings *);

extern template AggregateFunctionPtr createAggregateFunctionUniq<false, AggregateFunctionUniqHLL12Data, AggregateFunctionUniqHLL12DataForVariadic, false>(
    const std::string &, const DataTypes &, const Array &, const Settings *);

extern template AggregateFunctionPtr createAggregateFunctionUniq<true, AggregateFunctionUniqExactData, AggregateFunctionUniqExactDataForVariadic, false>(
    const std::string &, const DataTypes &, const Array &, const Settings *);

extern template AggregateFunctionPtr createAggregateFunctionUniq<true, AggregateFunctionUniqExactData, AggregateFunctionUniqExactDataForVariadic, true>(
    const std::string &, const DataTypes &, const Array &, const Settings *);

#if USE_DATASKETCHES
extern template AggregateFunctionPtr createAggregateFunctionUniq<AggregateFunctionUniqThetaData, AggregateFunctionUniqThetaDataForVariadic>(
    const std::string &, const DataTypes &, const Array &, const Settings *);
#endif

}
