#pragma once

#include <utility>

#include <Core/Types.h>
#include <DataTypes/DataTypeInterval.h>
/// `DataTypeUUID2` reuses the `UUID` FieldType, so the dispatch below references it as a complete type
/// (member access such as `DataTypeUUID2::type_id`). Include it here so every dispatch site sees the full type.
#include <DataTypes/DataTypeUUID2.h>


namespace DB
{

template <typename T, typename U>
struct TypePair
{
    using LeftType = T;
    using RightType = U;
};


template <typename T, bool _int, bool _float, bool _decimal, bool _datetime, typename F>
static bool callOnBasicType(TypeIndex number, F && f)
{
    if constexpr (_int)
    {
        switch (number)
        {
            case TypeIndex::UInt8:        return f(TypePair<T, UInt8>());
            case TypeIndex::UInt16:       return f(TypePair<T, UInt16>());
            case TypeIndex::UInt32:       return f(TypePair<T, UInt32>());
            case TypeIndex::UInt64:       return f(TypePair<T, UInt64>());
            case TypeIndex::UInt128:      return f(TypePair<T, UInt128>());
            case TypeIndex::UInt256:      return f(TypePair<T, UInt256>());
            case TypeIndex::UInt512:      return f(TypePair<T, UInt512>());

            case TypeIndex::Int8:         return f(TypePair<T, Int8>());
            case TypeIndex::Int16:        return f(TypePair<T, Int16>());
            case TypeIndex::Int32:        return f(TypePair<T, Int32>());
            case TypeIndex::Int64:        return f(TypePair<T, Int64>());
            case TypeIndex::Int128:       return f(TypePair<T, Int128>());
            case TypeIndex::Int256:       return f(TypePair<T, Int256>());
            case TypeIndex::Int512:       return f(TypePair<T, Int512>());

            case TypeIndex::Enum8:        return f(TypePair<T, Int8>());
            case TypeIndex::Enum16:       return f(TypePair<T, Int16>());

            default:
                break;
        }
    }

    if constexpr (_decimal)
    {
        switch (number)
        {
            case TypeIndex::Decimal32:    return f(TypePair<T, Decimal32>());
            case TypeIndex::Decimal64:    return f(TypePair<T, Decimal64>());
            case TypeIndex::Decimal128:   return f(TypePair<T, Decimal128>());
            case TypeIndex::Decimal256:   return f(TypePair<T, Decimal256>());
            case TypeIndex::Decimal512:   return f(TypePair<T, Decimal512>());
            default:
                break;
        }
    }

    if constexpr (_float)
    {
        switch (number)
        {
            case TypeIndex::BFloat16:     return f(TypePair<T, BFloat16>());
            case TypeIndex::Float32:      return f(TypePair<T, Float32>());
            case TypeIndex::Float64:      return f(TypePair<T, Float64>());
            default:
                break;
        }
    }

    if constexpr (_datetime)
    {
        switch (number)
        {
            case TypeIndex::Date:         return f(TypePair<T, UInt16>());
            case TypeIndex::Date32:       return f(TypePair<T, Int32>());
            case TypeIndex::DateTime:     return f(TypePair<T, UInt32>());
            case TypeIndex::DateTime64:   return f(TypePair<T, DateTime64>());
            case TypeIndex::Time:         return f(TypePair<T, Int32>());
            case TypeIndex::Time64:       return f(TypePair<T, Time64>());
            default:
                break;
        }
    }

    return false;
}


template <typename T, bool _int, bool _float, bool _decimal, bool _datetime, typename F>
static bool callOnBasicTypeSecondArg(TypeIndex number, F && f)
{
    if constexpr (_int)
    {
        switch (number)
        {
            case TypeIndex::UInt8:        return f(TypePair<UInt8, T>());
            case TypeIndex::UInt16:       return f(TypePair<UInt16, T>());
            case TypeIndex::UInt32:       return f(TypePair<UInt32, T>());
            case TypeIndex::UInt64:       return f(TypePair<UInt64, T>());
            case TypeIndex::UInt128:      return f(TypePair<UInt128, T>());
            case TypeIndex::UInt256:      return f(TypePair<UInt256, T>());
            case TypeIndex::UInt512:      return f(TypePair<UInt512, T>());

            case TypeIndex::Int8:         return f(TypePair<Int8, T>());
            case TypeIndex::Int16:        return f(TypePair<Int16, T>());
            case TypeIndex::Int32:        return f(TypePair<Int32, T>());
            case TypeIndex::Int64:        return f(TypePair<Int64, T>());
            case TypeIndex::Int128:       return f(TypePair<Int128, T>());
            case TypeIndex::Int256:       return f(TypePair<Int256, T>());
            case TypeIndex::Int512:       return f(TypePair<Int512, T>());

            case TypeIndex::Enum8:        return f(TypePair<Int8, T>());
            case TypeIndex::Enum16:       return f(TypePair<Int16, T>());

            default:
                break;
        }
    }

    if constexpr (_decimal)
    {
        switch (number)
        {
            case TypeIndex::Decimal32:    return f(TypePair<Decimal32, T>());
            case TypeIndex::Decimal64:    return f(TypePair<Decimal64, T>());
            case TypeIndex::Decimal128:   return f(TypePair<Decimal128, T>());
            case TypeIndex::Decimal256:   return f(TypePair<Decimal256, T>());
            case TypeIndex::Decimal512:   return f(TypePair<Decimal512, T>());
            default:
                break;
        }
    }

    if constexpr (_float)
    {
        switch (number)
        {
            case TypeIndex::BFloat16:     return f(TypePair<BFloat16, T>());
            case TypeIndex::Float32:      return f(TypePair<Float32, T>());
            case TypeIndex::Float64:      return f(TypePair<Float64, T>());
            default:
                break;
        }
    }

    if constexpr (_datetime)
    {
        switch (number)
        {
            case TypeIndex::Date:         return f(TypePair<UInt16, T>());
            case TypeIndex::Date32:       return f(TypePair<Int32, T>());
            case TypeIndex::Time:         return f(TypePair<Int32, T>());
            case TypeIndex::Time64:       return f(TypePair<Time64, T>());
            case TypeIndex::DateTime:     return f(TypePair<UInt32, T>());
            case TypeIndex::DateTime64:   return f(TypePair<DateTime64, T>());
            default:
                break;
        }
    }

    return false;
}

/// Unroll template using TypeIndex
template <bool _int, bool _float, bool _decimal, bool _datetime, typename F>
static inline bool callOnBasicTypes(TypeIndex type_num1, TypeIndex type_num2, F && f)
{
    if constexpr (_int)
    {
        switch (type_num1)
        {
            case TypeIndex::UInt8: return callOnBasicType<UInt8, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::UInt16: return callOnBasicType<UInt16, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::UInt32: return callOnBasicType<UInt32, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::UInt64: return callOnBasicType<UInt64, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::UInt128: return callOnBasicType<UInt128, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::UInt256: return callOnBasicType<UInt256, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::UInt512: return callOnBasicType<UInt512, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));

            case TypeIndex::Int8: return callOnBasicType<Int8, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::Int16: return callOnBasicType<Int16, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::Int32: return callOnBasicType<Int32, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::Int64: return callOnBasicType<Int64, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::Int128: return callOnBasicType<Int128, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::Int256: return callOnBasicType<Int256, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::Int512: return callOnBasicType<Int512, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));

            case TypeIndex::Enum8: return callOnBasicType<Int8, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::Enum16: return callOnBasicType<Int16, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));

            default:
                break;
        }
    }

    if constexpr (_decimal)
    {
        switch (type_num1)
        {
            case TypeIndex::Decimal32: return callOnBasicType<Decimal32, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::Decimal64: return callOnBasicType<Decimal64, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::Decimal128: return callOnBasicType<Decimal128, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::Decimal256: return callOnBasicType<Decimal256, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::Decimal512: return callOnBasicType<Decimal512, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            default:
                break;
        }
    }

    if constexpr (_float)
    {
        switch (type_num1)
        {
            case TypeIndex::BFloat16: return callOnBasicType<BFloat16, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::Float32: return callOnBasicType<Float32, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::Float64: return callOnBasicType<Float64, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            default:
                break;
        }
    }

    if constexpr (_datetime)
    {
        switch (type_num1)
        {
            case TypeIndex::Date: return callOnBasicType<UInt16, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::Date32: return callOnBasicType<Int32, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::DateTime: return callOnBasicType<UInt32, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::DateTime64: return callOnBasicType<DateTime64, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::Time: return callOnBasicType<Int32, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            case TypeIndex::Time64: return callOnBasicType<Time64, _int, _float, _decimal, _datetime>(type_num2, std::forward<F>(f));
            default:
                break;
        }
    }

    return false;
}


class DataTypeDate;
class DataTypeDate32;
class DataTypeString;
class DataTypeFixedString;
class DataTypeUUID;
class DataTypeIPv4;
class DataTypeIPv6;
class DataTypeDateTime;
class DataTypeDateTime64;
class DataTypeTime;
class DataTypeTime64;
template <typename T> class DataTypeEnum;
template <typename T> class DataTypeNumber;
template <is_decimal T> class DataTypeDecimal;


template <typename T, typename F, typename... ExtraArgs>
static bool callOnIndexAndDataType(TypeIndex number, F && f, ExtraArgs && ... args)
{
    switch (number)
    {
        case TypeIndex::UInt8:          return f(TypePair<DataTypeNumber<UInt8>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::UInt16:         return f(TypePair<DataTypeNumber<UInt16>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::UInt32:         return f(TypePair<DataTypeNumber<UInt32>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::UInt64:         return f(TypePair<DataTypeNumber<UInt64>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::UInt128:        return f(TypePair<DataTypeNumber<UInt128>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::UInt256:        return f(TypePair<DataTypeNumber<UInt256>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::UInt512:        return f(TypePair<DataTypeNumber<UInt512>, T>(), std::forward<ExtraArgs>(args)...);

        case TypeIndex::Int8:           return f(TypePair<DataTypeNumber<Int8>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::Int16:          return f(TypePair<DataTypeNumber<Int16>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::Int32:          return f(TypePair<DataTypeNumber<Int32>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::Int64:          return f(TypePair<DataTypeNumber<Int64>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::Int128:         return f(TypePair<DataTypeNumber<Int128>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::Int256:         return f(TypePair<DataTypeNumber<Int256>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::Int512:         return f(TypePair<DataTypeNumber<Int512>, T>(), std::forward<ExtraArgs>(args)...);

        case TypeIndex::BFloat16:        return f(TypePair<DataTypeNumber<BFloat16>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::Float32:        return f(TypePair<DataTypeNumber<Float32>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::Float64:        return f(TypePair<DataTypeNumber<Float64>, T>(), std::forward<ExtraArgs>(args)...);

        case TypeIndex::Decimal32:      return f(TypePair<DataTypeDecimal<Decimal32>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::Decimal64:      return f(TypePair<DataTypeDecimal<Decimal64>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::Decimal128:     return f(TypePair<DataTypeDecimal<Decimal128>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::Decimal256:     return f(TypePair<DataTypeDecimal<Decimal256>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::Decimal512:     return f(TypePair<DataTypeDecimal<Decimal512>, T>(), std::forward<ExtraArgs>(args)...);

        case TypeIndex::Date:           return f(TypePair<DataTypeDate, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::Date32:         return f(TypePair<DataTypeDate32, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::DateTime:       return f(TypePair<DataTypeDateTime, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::DateTime64:     return f(TypePair<DataTypeDateTime64, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::Time:           return f(TypePair<DataTypeTime, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::Time64:         return f(TypePair<DataTypeTime64, T>(), std::forward<ExtraArgs>(args)...);

        case TypeIndex::String:         return f(TypePair<DataTypeString, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::FixedString:    return f(TypePair<DataTypeFixedString, T>(), std::forward<ExtraArgs>(args)...);

        case TypeIndex::Enum8:          return f(TypePair<DataTypeEnum<Int8>, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::Enum16:         return f(TypePair<DataTypeEnum<Int16>, T>(), std::forward<ExtraArgs>(args)...);

        case TypeIndex::UUID:           return f(TypePair<DataTypeUUID, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::UUID2:          return f(TypePair<DataTypeUUID2, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::IPv4:           return f(TypePair<DataTypeIPv4, T>(), std::forward<ExtraArgs>(args)...);
        case TypeIndex::IPv6:           return f(TypePair<DataTypeIPv6, T>(), std::forward<ExtraArgs>(args)...);

        case TypeIndex::Interval:       return f(TypePair<DataTypeInterval, T>(), std::forward<ExtraArgs>(args)...);

        default:
            break;
    }

    return false;
}

template <typename F>
static bool callOnTwoTypeIndexes(TypeIndex left_type, TypeIndex right_type, F && func)
{
    return callOnIndexAndDataType<void>(left_type, [&](const auto & left_types) -> bool
    {
        using LeftTypes = std::decay_t<decltype(left_types)>;
        using LeftType = typename LeftTypes::LeftType;

        return callOnIndexAndDataType<void>(right_type, [&](const auto & right_types) -> bool
        {
            using RightTypes = std::decay_t<decltype(right_types)>;
            using RightType = typename RightTypes::LeftType;

            return std::forward<F>(func)(TypePair<LeftType, RightType>());
        });
    });
}

}
