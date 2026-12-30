#pragma once

#include <map>
#include <vector>

#include <base/AlignedUnion.h>
#include <Core/Types.h>
#include <base/DayNum.h>
#include <base/IPv4andIPv6.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <fmt/format.h>

namespace DB
{

constexpr Null NEGATIVE_INFINITY{Null::Value::NegativeInfinity};
constexpr Null POSITIVE_INFINITY{Null::Value::PositiveInfinity};

class Field;
class SecretString;
using FieldVector = VectorWithMemoryTracking<Field>;

/// Array and Tuple use the same storage type -- FieldVector, but we declare
/// distinct types for them, so that the caller can choose whether it wants to
/// construct a Field of Array or a Tuple type. An alternative approach would be
/// to construct both of these types from FieldVector, and have the caller
/// specify the desired Field type explicitly.
/// NOLINTBEGIN(modernize-type-traits)
#define DEFINE_FIELD_VECTOR(X) \
struct X : public FieldVector \
{ \
    using FieldVector::FieldVector; \
}

DEFINE_FIELD_VECTOR(Array);
DEFINE_FIELD_VECTOR(Tuple);
/// NOLINTEND(modernize-type-traits)

/// An array with the following structure: [(key1, value1), (key2, value2), ...]
DEFINE_FIELD_VECTOR(Map); /// TODO: use map instead of vector.

#undef DEFINE_FIELD_VECTOR

using FieldMap = MapWithMemoryTracking<String, Field, std::less<>>;

#define DEFINE_FIELD_MAP(X) \
struct X : public FieldMap \
{ \
    using FieldMap::FieldMap; \
}

DEFINE_FIELD_MAP(Object);

#undef DEFINE_FIELD_MAP

/// A value of a `JSON` type with the source: `[Object, String]`, the object and its JSON text. A type of its own, so
/// that it is not taken for a `Tuple` or an `Object`.
/// NOLINTBEGIN(modernize-type-traits)
struct ObjectWithSource : public FieldVector
{
    using FieldVector::FieldVector;
    ObjectWithSource(Object object, String source);

    [[nodiscard]] const Object & getObject() const;
    [[nodiscard]] const String & getSource() const;
};
/// NOLINTEND(modernize-type-traits)

struct AggregateFunctionStateData
{
    String name; /// Name with arguments.
    String data;

    bool operator < (const AggregateFunctionStateData &) const;
    bool operator <= (const AggregateFunctionStateData &) const;
    bool operator > (const AggregateFunctionStateData &) const;
    bool operator >= (const AggregateFunctionStateData &) const;
    bool operator == (const AggregateFunctionStateData & rhs) const;
};

struct CustomType
{
    struct CustomTypeImpl
    {
        virtual ~CustomTypeImpl() = default;
        [[nodiscard]] virtual const char * getTypeName() const = 0;
        [[nodiscard]] virtual String toString(bool show_secrets) const = 0;
        [[nodiscard]] virtual bool isSecret() const = 0;

        virtual bool operator < (const CustomTypeImpl &) const = 0;
        virtual bool operator <= (const CustomTypeImpl &) const = 0;
        virtual bool operator > (const CustomTypeImpl &) const = 0;
        virtual bool operator >= (const CustomTypeImpl &) const = 0;
        virtual bool operator == (const CustomTypeImpl &) const = 0;
    };

    CustomType() = default;
    explicit CustomType(std::shared_ptr<const CustomTypeImpl> impl_) : impl(impl_) {}

    [[nodiscard]] bool isSecret() const { return impl->isSecret(); }
    [[nodiscard]] const char * getTypeName() const { return impl->getTypeName(); }
    [[nodiscard]] String toString(bool show_secrets = true) const { return impl->toString(show_secrets); }
    [[nodiscard]] const CustomTypeImpl & getImpl() const { return *impl; }

    bool operator < (const CustomType & rhs) const { return *impl < *rhs.impl; }
    bool operator <= (const CustomType & rhs) const { return *impl <= *rhs.impl; }
    bool operator > (const CustomType & rhs) const { return *impl > *rhs.impl; }
    bool operator >= (const CustomType & rhs) const { return *impl >= *rhs.impl; }
    bool operator == (const CustomType & rhs) const { return *impl == *rhs.impl; }

    std::shared_ptr<const CustomTypeImpl> impl;
};

/// Holds the unparsed string representation of a numeric literal.
/// Used when the literal doesn't fit in Int64/UInt64 (e.g. big integers).
/// The actual parsing to a concrete numeric type is deferred until the target type is known.
struct NumberLiteral
{
    String value;

    NumberLiteral() = default;
    explicit NumberLiteral(String s) : value(std::move(s)) {}

    /// Parse the literal text as Float64. This is the single place that turns a numeric literal
    /// into a float, so every resolution path stays consistent. Decimal/exponent literals go
    /// through ClickHouse's own precise reader (deterministic, locale-independent); hex floats,
    /// which the reader can't parse, fall back to strtod.
    [[nodiscard]] Float64 toFloat64() const;

    bool operator == (const NumberLiteral & rhs) const { return value == rhs.value; }
    bool operator < (const NumberLiteral &) const;
    bool operator <= (const NumberLiteral &) const;
    bool operator > (const NumberLiteral &) const;
    bool operator >= (const NumberLiteral &) const;
};

template <typename T> bool decimalEqual(T x, T y, UInt32 x_scale, UInt32 y_scale);
template <typename T> bool decimalLess(T x, T y, UInt32 x_scale, UInt32 y_scale);
template <typename T> bool decimalLessOrEqual(T x, T y, UInt32 x_scale, UInt32 y_scale);

template <is_decimal T>
class DecimalField
{
public:
    explicit DecimalField(T value = {}, UInt32 scale_ = 0)
    :   dec(value),
        scale(scale_)
    {}

    operator T() const { return dec; } /// NOLINT
    [[nodiscard]] T getValue() const { return dec; }
    [[nodiscard]] T getScaleMultiplier() const;
    [[nodiscard]] UInt32 getScale() const { return scale; }

    template <typename U>
    bool operator < (const DecimalField<U> & r) const
    {
        using MaxType = std::conditional_t<(sizeof(T) > sizeof(U)), T, U>;
        return decimalLess<MaxType>(dec, r.getValue(), scale, r.getScale());
    }

    template <typename U>
    bool operator <= (const DecimalField<U> & r) const
    {
        using MaxType = std::conditional_t<(sizeof(T) > sizeof(U)), T, U>;
        return decimalLessOrEqual<MaxType>(dec, r.getValue(), scale, r.getScale());
    }

    template <typename U>
    bool operator == (const DecimalField<U> & r) const
    {
        using MaxType = std::conditional_t<(sizeof(T) > sizeof(U)), T, U>;
        return decimalEqual<MaxType>(dec, r.getValue(), scale, r.getScale());
    }

    template <typename U> bool operator > (const DecimalField<U> & r) const { return r < *this; }
    template <typename U> bool operator >= (const DecimalField<U> & r) const { return r <= * this; }
    template <typename U> bool operator != (const DecimalField<U> & r) const { return !(*this == r); }

    const DecimalField<T> & operator += (const DecimalField<T> & r);
    const DecimalField<T> & operator -= (const DecimalField<T> & r);

private:
    T dec;
    UInt32 scale;
};

extern template class DecimalField<Decimal32>;
extern template class DecimalField<Decimal64>;
extern template class DecimalField<Decimal128>;
extern template class DecimalField<Decimal256>;
extern template class DecimalField<Decimal512>;
extern template class DecimalField<DateTime64>;
extern template class DecimalField<Time64>;

template <typename T> constexpr bool is_decimal_field = false;
template <> constexpr inline bool is_decimal_field<DecimalField<Decimal32>> = true;
template <> constexpr inline bool is_decimal_field<DecimalField<Decimal64>> = true;
template <> constexpr inline bool is_decimal_field<DecimalField<Decimal128>> = true;
template <> constexpr inline bool is_decimal_field<DecimalField<Decimal256>> = true;
template <> constexpr inline bool is_decimal_field<DecimalField<Decimal512>> = true;

template <typename T, typename SFINAE = void>
struct NearestFieldTypeImpl;

template <typename T>
using NearestFieldType = typename NearestFieldTypeImpl<T>::Type;

/// char may be signed or unsigned, and behave identically to signed char or unsigned char,
///  but they are always three different types.
/// signedness of char is different in Linux on x86 and Linux on ARM.
template <> struct NearestFieldTypeImpl<char> { using Type = std::conditional_t<is_signed_v<char>, Int64, UInt64>; };
template <> struct NearestFieldTypeImpl<signed char> { using Type = Int64; };
template <> struct NearestFieldTypeImpl<unsigned char> { using Type = UInt64; };
template <> struct NearestFieldTypeImpl<char8_t> { using Type = UInt64; };
template <> struct NearestFieldTypeImpl<Int8> { using Type = Int64; };

template <> struct NearestFieldTypeImpl<UInt16> { using Type = UInt64; };
template <> struct NearestFieldTypeImpl<UInt32> { using Type = UInt64; };

template <> struct NearestFieldTypeImpl<DayNum> { using Type = UInt64; };
template <> struct NearestFieldTypeImpl<UUID> { using Type = UUID; };
template <> struct NearestFieldTypeImpl<IPv4> { using Type = IPv4; };
template <> struct NearestFieldTypeImpl<IPv6> { using Type = IPv6; };
template <> struct NearestFieldTypeImpl<Int16> { using Type = Int64; };
template <> struct NearestFieldTypeImpl<Int32> { using Type = Int64; };

/// long and long long are always different types that may behave identically or not.
/// This is different on Linux and Mac.
template <> struct NearestFieldTypeImpl<long> { using Type = Int64; }; /// NOLINT
template <> struct NearestFieldTypeImpl<long long> { using Type = Int64; }; /// NOLINT
template <> struct NearestFieldTypeImpl<unsigned long> { using Type = UInt64; }; /// NOLINT
template <> struct NearestFieldTypeImpl<unsigned long long> { using Type = UInt64; }; /// NOLINT

template <> struct NearestFieldTypeImpl<UInt256> { using Type = UInt256; };
template <> struct NearestFieldTypeImpl<Int256> { using Type = Int256; };
template <> struct NearestFieldTypeImpl<UInt128> { using Type = UInt128; };
template <> struct NearestFieldTypeImpl<Int128> { using Type = Int128; };
template <> struct NearestFieldTypeImpl<UInt512> { using Type = UInt512; };
template <> struct NearestFieldTypeImpl<Int512> { using Type = Int512; };

template <> struct NearestFieldTypeImpl<Decimal32> { using Type = DecimalField<Decimal32>; };
template <> struct NearestFieldTypeImpl<Decimal64> { using Type = DecimalField<Decimal64>; };
template <> struct NearestFieldTypeImpl<Decimal128> { using Type = DecimalField<Decimal128>; };
template <> struct NearestFieldTypeImpl<Decimal256> { using Type = DecimalField<Decimal256>; };
template <> struct NearestFieldTypeImpl<Decimal512> { using Type = DecimalField<Decimal512>; };
template <> struct NearestFieldTypeImpl<DateTime64> { using Type = DecimalField<DateTime64>; };
template <> struct NearestFieldTypeImpl<Time64> { using Type = DecimalField<Time64>; };
template <> struct NearestFieldTypeImpl<DecimalField<Decimal32>> { using Type = DecimalField<Decimal32>; };
template <> struct NearestFieldTypeImpl<DecimalField<Decimal64>> { using Type = DecimalField<Decimal64>; };
template <> struct NearestFieldTypeImpl<DecimalField<Decimal128>> { using Type = DecimalField<Decimal128>; };
template <> struct NearestFieldTypeImpl<DecimalField<Decimal256>> { using Type = DecimalField<Decimal256>; };
template <> struct NearestFieldTypeImpl<DecimalField<Decimal512>> { using Type = DecimalField<Decimal512>; };
template <> struct NearestFieldTypeImpl<DecimalField<DateTime64>> { using Type = DecimalField<DateTime64>; };
template <> struct NearestFieldTypeImpl<DecimalField<Time64>> { using Type = DecimalField<Time64>; };
template <> struct NearestFieldTypeImpl<BFloat16> { using Type = Float64; };
template <> struct NearestFieldTypeImpl<Float32> { using Type = Float64; };
template <> struct NearestFieldTypeImpl<Float64> { using Type = Float64; };
template <> struct NearestFieldTypeImpl<const char *> { using Type = String; };
template <> struct NearestFieldTypeImpl<std::string_view> { using Type = String; };
template <> struct NearestFieldTypeImpl<String> { using Type = String; };
template <> struct NearestFieldTypeImpl<SecretString> { using Type = String; };
template <> struct NearestFieldTypeImpl<Array> { using Type = Array; };
template <> struct NearestFieldTypeImpl<Tuple> { using Type = Tuple; };
template <> struct NearestFieldTypeImpl<Map> { using Type = Map; };
template <> struct NearestFieldTypeImpl<Object> { using Type = Object; };
template <> struct NearestFieldTypeImpl<ObjectWithSource> { using Type = ObjectWithSource; };
template <> struct NearestFieldTypeImpl<bool> { using Type = UInt64; };
template <> struct NearestFieldTypeImpl<Null> { using Type = Null; };

template <> struct NearestFieldTypeImpl<AggregateFunctionStateData> { using Type = AggregateFunctionStateData; };
template <> struct NearestFieldTypeImpl<CustomType> { using Type = CustomType; };
template <> struct NearestFieldTypeImpl<NumberLiteral> { using Type = NumberLiteral; };

// For enum types, use the field type that corresponds to their underlying type.
template <typename T>
requires std::is_enum_v<T>
struct NearestFieldTypeImpl<T>
{
    using Type = NearestFieldType<std::underlying_type_t<T>>;
};

template <typename T>
decltype(auto) castToNearestFieldType(T && x)
{
    using U = NearestFieldType<std::decay_t<T>>;
    if constexpr (std::is_same_v<std::decay_t<T>, U>)
        return std::forward<T>(x);
    else
        return U(x);
}

template <typename T>
concept not_field_or_bool_or_stringlike
    = (!std::is_same_v<std::decay_t<T>, Field> && !std::is_same_v<std::decay_t<T>, bool>
       && !std::is_same_v<NearestFieldType<std::decay_t<T>>, String>);

/** 32 is enough. Round number is used for alignment and for better arithmetic inside std::vector.
  * NOTE: Actually, sizeof(std::string) is 32 when using libc++, so Field is 40 bytes.
  */
static constexpr auto DBMS_MIN_FIELD_SIZE = 32;

/** Discriminated union of several types.
  * Made for replacement of `boost::variant`
  *  is not generalized,
  *  but somewhat more efficient, and simpler.
  *
  * Used to represent a single value of one of several types in memory.
  * Warning! Prefer to use chunks of columns instead of single values. See IColumn.h
  */
class Field
{
public:
    struct Types
    {
        /// Type tag.
        enum Which
        {
            Null    = 0,
            UInt64  = 1,
            Int64   = 2,
            /// Note: there's no Float32. In theory, all Float32 values are exactly representable in
            /// Float64. But in C++ if you static_cast back and forth, the result may change.
            /// In particular, NaN may change to a different NaN, e.g. by cvtsd2ss instruction on x86.
            /// So when a Float32 needs to be passed-through exactly, don't use Field.
            Float64 = 3,
            UInt128 = 4,
            Int128  = 5,

            String  = 16,
            Array   = 17,
            Tuple   = 18,
            Decimal32  = 19,
            Decimal64  = 20,
            Decimal128 = 21,
            AggregateFunctionState = 22,
            Decimal256 = 23,
            UInt256 = 24,
            Int256  = 25,
            Map = 26,
            UUID = 27,
            Bool = 28,
            Object = 29,
            IPv4 = 30,
            IPv6 = 31,
            CustomType = 32,
            Number = 33,
            Decimal512 = 34,
            UInt512 = 35,
            Int512  = 36,
            ObjectWithSource = 37,
        };
    };


    /// Returns an identifier for the type or vice versa.
    template <typename T> struct TypeToEnum;
    template <Types::Which which> struct EnumToType;

    static bool isDecimal(Types::Which which)
    {
        return which == Types::Decimal32
            || which == Types::Decimal64
            || which == Types::Decimal128
            || which == Types::Decimal256
            || which == Types::Decimal512;
    }

    /// Whether values of the type are single scalar values with a plain value comparison, as opposed
    /// to composite values (Array, Tuple, Map, Object — compared element-wise, where elements of
    /// different types are ordered by type index rather than by value) and opaque values
    /// (AggregateFunctionState, CustomType).
    static bool isScalar(Types::Which which)
    {
        switch (which)
        {
            case Types::Null:
            case Types::UInt64:
            case Types::Int64:
            case Types::Float64:
            case Types::UInt128:
            case Types::Int128:
            case Types::String:
            case Types::Decimal32:
            case Types::Decimal64:
            case Types::Decimal128:
            case Types::Decimal256:
            case Types::Decimal512:
            case Types::UInt256:
            case Types::Int256:
            case Types::UInt512:
            case Types::Int512:
            case Types::UUID:
            case Types::Bool:
            case Types::IPv4:
            case Types::IPv6:
                return true;
            case Types::Array:
            case Types::Tuple:
            case Types::Map:
            case Types::Object:
            case Types::ObjectWithSource:
            case Types::CustomType:
            case Types::AggregateFunctionState:
            /// A NumberLiteral holds unparsed literal text and throws on comparison.
            case Types::Number:
                return false;
        }
        UNREACHABLE();
    }

    Field() : Field(Null{}) {}

    /** Despite the presence of a template constructor, this constructor is still needed,
      *  since, in its absence, the compiler will still generate the default constructor.
      */
    Field(const Field & rhs) // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - `storage` is raw union storage placement-constructed by `create` before any read; zero-initializing it would clear the whole buffer on every construction of this very hot object
    {
        create(rhs);
    }

    Field(Field && rhs) noexcept // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - see the note on the copy constructor above
    {
        create(std::move(rhs));
    }

    template <typename T>
    requires not_field_or_bool_or_stringlike<T>
    Field(T && rhs); /// NOLINT

    Field(bool rhs) : Field(castToNearestFieldType(rhs)) /// NOLINT
    {
        which = Types::Bool;
    }

    /// Create a string inplace.
    Field(std::string_view str) { create(str.data(), str.size()); } /// NOLINT
    Field(const String & str) { create(std::string_view{str}); } /// NOLINT
    Field(String && str) { create(std::move(str)); } /// NOLINT
    Field(const char * str) { create(std::string_view{str}); } /// NOLINT

    template <typename CharT>
    Field(const CharT * data, size_t size) // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - see the note on the copy constructor above
    {
        create(data, size);
    }

    Field & operator= (const Field & rhs)
    {
        if (this != &rhs)
        {
            if (which != rhs.which)
            {
                destroy();
                create(rhs);
            }
            else
                assign(rhs);    /// This assigns string or vector without deallocation of existing buffer.
        }
        return *this;
    }

    Field & operator= (Field && rhs) noexcept
    {
        if (this != &rhs)
        {
            if (which != rhs.which)
            {
                destroy();
                create(std::move(rhs));
            }
            else
                assign(std::move(rhs));
        }
        return *this;
    }

    /// Allows expressions like
    /// Field f = 1;
    /// Things to note:
    /// 1. float <--> int needs explicit cast
    /// 2. customized types needs explicit cast
    template <typename T>
    requires not_field_or_bool_or_stringlike<T>
    Field & /// NOLINT
    operator=(T && rhs);

    Field & operator= (bool rhs)
    {
        *this = castToNearestFieldType(rhs);
        which = Types::Bool;
        return *this;
    }

    Field & operator= (std::string_view str);
    Field & operator= (const String & str) { return *this = std::string_view{str}; }
    Field & operator= (String && str);
    Field & operator= (const char * str) { return *this = std::string_view{str}; }

    ~Field()
    {
        destroy();
    }


    [[nodiscard]] Types::Which getType() const { return which; }

    [[nodiscard]] std::string_view getTypeName() const;

    [[nodiscard]] bool isNull() const { return which == Types::Null; }
    [[nodiscard]] bool isNaN() const { return which == Types::Float64 && std::isnan(get<Float64>()); }
    [[nodiscard]] bool isInf() const { return which == Types::Float64 && std::isinf(get<Float64>()); }

    [[nodiscard]] bool isNegativeInfinity() const { return which == Types::Null && get<Null>().isNegativeInfinity(); }
    [[nodiscard]] bool isPositiveInfinity() const { return which == Types::Null && get<Null>().isPositiveInfinity(); }

    template <typename T> bool tryGet(T & result)
    {
        const Types::Which requested = TypeToEnum<std::decay_t<T>>::value;
        if (which != requested)
            return false;
        result = get<T>();
        return true;
    }

    template <typename T> bool tryGet(T & result) const
    {
        const Types::Which requested = TypeToEnum<std::decay_t<T>>::value;
        if (which != requested)
            return false;
        result = get<T>();
        return true;
    }

    template <typename T> [[nodiscard]] const NearestFieldType<std::decay_t<T>> & safeGet() const &
    {
        return const_cast<Field *>(this)->safeGet<T>();
    }
    template <typename T> [[nodiscard]] NearestFieldType<std::decay_t<T>> safeGet() const &&
    {
        return std::move(const_cast<Field *>(this)->safeGet<T>());
    }

    template <typename T> NearestFieldType<std::decay_t<T>> & safeGet() &;
    template <typename T> NearestFieldType<std::decay_t<T>> safeGet() &&
    {
        return std::move(safeGet<T>());
    }

    bool operator< (const Field & rhs) const;

    bool operator> (const Field & rhs) const
    {
        return rhs < *this;
    }

    bool operator<= (const Field & rhs) const;

    bool operator>= (const Field & rhs) const
    {
        return rhs <= *this;
    }

    // More like bitwise equality as opposed to semantic equality:
    // Null equals Null and NaN equals NaN.
    bool operator== (const Field & rhs) const;

    bool operator!= (const Field & rhs) const
    {
        return !(*this == rhs);
    }

    /// Field is template parameter, to allow universal reference for field,
    /// that is useful for const and non-const .
    template <typename F, typename FieldRef>
    static auto dispatch(F && f, FieldRef && field)
    {
        switch (field.which)
        {
            case Types::Null:    return f(field.template get<Null>());
            case Types::UInt64:  return f(field.template get<UInt64>());
            case Types::UInt128: return f(field.template get<UInt128>());
            case Types::UInt256: return f(field.template get<UInt256>());
            case Types::UInt512: return f(field.template get<UInt512>());
            case Types::Int64:   return f(field.template get<Int64>());
            case Types::Int128:  return f(field.template get<Int128>());
            case Types::Int256:  return f(field.template get<Int256>());
            case Types::Int512:  return f(field.template get<Int512>());
            case Types::UUID:    return f(field.template get<UUID>());
            case Types::IPv4:    return f(field.template get<IPv4>());
            case Types::IPv6:    return f(field.template get<IPv6>());
            case Types::Float64: return f(field.template get<Float64>());
            case Types::String:  return f(field.template get<String>());
            case Types::Array:   return f(field.template get<Array>());
            case Types::Tuple:   return f(field.template get<Tuple>());
            case Types::Map:     return f(field.template get<Map>());
            case Types::Bool:
            {
                bool value = bool(field.template get<UInt64>());
                return f(value);
            }
            case Types::Object:     return f(field.template get<Object>());
            case Types::ObjectWithSource: return f(field.template get<ObjectWithSource>());
            case Types::Decimal32:  return f(field.template get<DecimalField<Decimal32>>());
            case Types::Decimal64:  return f(field.template get<DecimalField<Decimal64>>());
            case Types::Decimal128: return f(field.template get<DecimalField<Decimal128>>());
            case Types::Decimal256: return f(field.template get<DecimalField<Decimal256>>());
            case Types::Decimal512: return f(field.template get<DecimalField<Decimal512>>());
            case Types::AggregateFunctionState: return f(field.template get<AggregateFunctionStateData>());
            case Types::CustomType: return f(field.template get<CustomType>());
            case Types::Number: return f(field.template get<NumberLiteral>());
        }
    }

    [[nodiscard]] String dump() const;
    /// With `plain_string_fallback`, a string without a dump prefix is returned as is, but a malformed dump still throws.
    static Field restoreFromDump(std::string_view dump_, bool plain_string_fallback = false);

    /// If this Field is a NumberLiteral, resolve it to a concrete numeric type
    /// (Float64 for decimal-looking strings, UInt128/Int128/etc for big integers).
    /// Returns *this unchanged if it's not a NumberLiteral.
    [[nodiscard]] Field resolveNumberLiteral() const;

private:
    /// The 512-bit values are larger than anything else a Field holds. If they were stored in place, every Field
    /// would grow from 56 to 80 bytes, so they live on the heap and the Field keeps only a pointer to them.
    template <typename T>
    static constexpr bool is_stored_out_of_line
        = std::is_same_v<T, UInt512> || std::is_same_v<T, Int512> || std::is_same_v<T, DecimalField<Decimal512>>;

    AlignedUnionT<DBMS_MIN_FIELD_SIZE - sizeof(Types::Which),
        Null, UInt64, UInt128, UInt256, Int64, Int128, Int256, UUID, IPv4, IPv6, Float64, String, Array, Tuple, Map,
        DecimalField<Decimal32>, DecimalField<Decimal64>, DecimalField<Decimal128>, DecimalField<Decimal256>,
        AggregateFunctionStateData, CustomType, NumberLiteral,
        UInt512 *, Int512 *, DecimalField<Decimal512> *
        > storage; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - raw union storage; the active value is always placement-constructed by `create`/`createConcrete` before any read, and zero-initializing it would clear the whole buffer on every construction of this very hot object

    Types::Which which{};

    /// This function is prone to type punning and should never be used outside of Field class,
    /// whenever it is used within this class the stored type should be checked in advance.
    template <typename T>
    NearestFieldType<std::decay_t<T>> & get()
    {
        // Before storing the value in the Field, we static_cast it to the field
        // storage type, so here we return the value of storage type as well.
        // Otherwise, it is easy to make a mistake of reinterpret_casting the stored
        // value to a different and incompatible type.
        // For example, a Float32 value is stored as Float64, and it is incorrect to
        // return a reference to this value as Float32.
        using StorageType = NearestFieldType<std::decay_t<T>>;
        if constexpr (is_stored_out_of_line<StorageType>)
        {
            /// A Field of such a type always owns a value: it is allocated when the Field is created,
            /// and a move turns the source into a `Null`.
            StorageType * value = *reinterpret_cast<StorageType **>(&storage);
            chassert(value);
            return *value;
        }
        else
            return *reinterpret_cast<StorageType *>(&storage);
    }

    template <typename T>
    [[nodiscard]] NearestFieldType<std::decay_t<T>> & get() const
    {
        return const_cast<Field *>(this)->get<T>();
    }

    /// Assuming there was no allocated state or it was deallocated (see destroy).
    template <typename T>
    void createConcrete(T && x)
    {
        using UnqualifiedType = std::decay_t<T>;

        // In both Field and PODArray, small types may be stored as wider types,
        // e.g. char is stored as UInt64. Field can return this extended value
        // with get<StorageType>(). To avoid uninitialized results from get(),
        // we must initialize the entire wide stored type, and not just the
        // nominal type.
        using StorageType = NearestFieldType<UnqualifiedType>;
        if constexpr (is_stored_out_of_line<StorageType>)
            new (&storage) StorageType *(new StorageType(std::forward<T>(x)));
        else
            new (&storage) StorageType(std::forward<T>(x));
        which = TypeToEnum<UnqualifiedType>::value;
    }

    /// Assuming same types.
    template <typename T>
    void assignConcrete(T && x)
    {
        using UnqualifiedType = std::decay_t<T>;
        chassert(which == TypeToEnum<UnqualifiedType>::value);
        using StorageType = NearestFieldType<UnqualifiedType>;
        if constexpr (is_stored_out_of_line<StorageType>)
        {
            **reinterpret_cast<StorageType **>(&storage) = std::forward<T>(x);
        }
        else
        {
            StorageType * MAY_ALIAS ptr = reinterpret_cast<StorageType *>(&storage);
            *ptr = std::forward<T>(x);
        }
    }

    template <typename CharT>
    requires (sizeof(CharT) == 1)
    void assignString(const CharT * data, size_t size)
    {
        chassert(which == Types::String);
        String * ptr = reinterpret_cast<String *>(&storage);
        ptr->assign(reinterpret_cast<const char *>(data), size);
    }

    void assignString(String && str)
    {
        chassert(which == Types::String);
        String * ptr = reinterpret_cast<String *>(&storage);
        ptr->assign(std::move(str));
    }

    /// Array/Tuple/Map/Object/ObjectWithSource nest Fields inside Fields, so a straightforward
    /// (recursive) copy/destroy overflows the native stack for a deeply nested value.
    /// These containers are handled by explicit-worklist iterative helpers instead.
    static bool isContainer(Types::Which w)
    {
        return w == Types::Array || w == Types::Tuple || w == Types::Map || w == Types::Object || w == Types::ObjectWithSource;
    }

    void create(const Field & x)
    {
        if (isContainer(x.which))
            createContainerIteratively(x);
        else
            dispatch([this] (auto & value) { createConcrete(value); }, x);
    }

    /// Moving a Field just steals the container buffer (no per-element recursion), so
    /// the move paths only need the iterative teardown of the value being overwritten.
    void create(Field && x)
    {
        dispatch([this, &x] (auto & value)
        {
            /// A value that is stored out of line is taken over together with its allocation, and the source becomes
            /// a `Null`. Nothing is allocated, so a move cannot throw: the move operations are `noexcept`.
            ///
            /// The type is told apart here, inside `dispatch`, and not by a check in front of it. A move of a Field
            /// is inlined into a lot of code, and `dispatch` is not, so a check in front would make every such place
            /// larger (and some of them no longer inlined into their callers) for the sake of types that are rare.
            using StoredType = std::decay_t<decltype(value)>;
            if constexpr (is_stored_out_of_line<StoredType>)
                takeOverOutOfLine<StoredType>(x);
            else
                createConcrete(std::move(value));
        }, x);
    }

    /// Assuming there was no allocated state or it was deallocated (see destroy), and `x` holds a `T` out of line.
    template <typename T>
    void takeOverOutOfLine(Field & x)
    {
        memcpy(&storage, &x.storage, sizeof(void *));
        /// A `Null` holds a value as well (it is also an infinity), so it is constructed in place of the pointer.
        new (&x.storage) Null{};
        x.which = Types::Null;
        /// The type is stored the way `createConcrete` does it, as a constant and after everything else. Then all
        /// the types in `dispatch` end with a store of the value that was switched on, and the compiler makes one
        /// store of them, as it did before these types.
        which = TypeToEnum<T>::value;
    }

    void assign(const Field & x)
    {
        if (isContainer(x.which))
        {
            /// A vector/map copy-assignment would recurse per nesting level; rebuild instead.
            destroy();
            create(x);
        }
        else
            dispatch([this] (auto & value) { assignConcrete(value); }, x);
    }

    void assign(Field && x)
    {
        if (isContainer(x.which))
        {
            /// A vector/map move-assignment first destroys the old (possibly deep) value recursively.
            destroy();
            create(std::move(x));
        }
        else
            dispatch([this] (auto & value) { assignConcrete(std::move(value)); }, x);
    }

    template <typename CharT>
    requires (sizeof(CharT) == 1)
    void create(const CharT * data, size_t size)
    {
        new (&storage) String(reinterpret_cast<const char *>(data), size);
        which = Types::String;
    }

    void create(String && str)
    {
        new (&storage) String(std::move(str));
        which = Types::String;
    }

    ALWAYS_INLINE void destroy()
    {
        auto old_which = which;
        which = Types::Null;    /// for exception safety in subsequent calls to destroy and create, when create fails.
        switch (old_which)
        {
            case Types::String:
                destroy<String>();
                break;
            case Types::Array:
            case Types::Tuple:
            case Types::Map:
            case Types::Object:
            case Types::ObjectWithSource:
            /// The values stored out of line share the call with the containers: this function is inlined into every
            /// place that destroys a Field, and a call of their own would make all these places larger.
            case Types::UInt512:
            case Types::Int512:
            case Types::Decimal512:
                destroyContainerOrOutOfLine(old_which);
                break;
            case Types::AggregateFunctionState:
                destroy<AggregateFunctionStateData>();
                break;
            case Types::CustomType:
                destroy<CustomType>();
                break;
            case Types::Number:
                destroy<NumberLiteral>();
                break;
            default: [[likely]]
                 break;
        }
    }

    template <typename T>
    NO_INLINE void destroy()
    {
        T * MAY_ALIAS ptr = reinterpret_cast<T*>(&storage);
        ptr->~T();
    }

    /// Placement-construct an empty container of the given type into raw (or Null) storage.
    void initEmptyContainer(Types::Which w);

    /// Copy/destroy a (possibly deeply nested) Array/Tuple/Map/Object value using an explicit
    /// worklist so the native stack depth stays bounded regardless of the nesting depth.
    void createContainerIteratively(const Field & src);
    void destroyContainerIteratively(Types::Which old_which) noexcept;

    /// Frees a value that is stored out of line, or destroys a container with `destroyContainerIteratively`.
    /// It is small, and it must not be inlined into `destroy` nevertheless: `destroy` is inlined everywhere.
    NO_INLINE void destroyContainerOrOutOfLine(Types::Which old_which) noexcept;
};

#undef DBMS_MIN_FIELD_SIZE

/// Fields are copied and stored in large numbers (literals, sets, key ranges), so the size matters.
static_assert(sizeof(Field) <= 56);


using Row = std::vector<Field>;


template <> struct Field::TypeToEnum<Null> { static constexpr Types::Which value = Types::Null; };
template <> struct Field::TypeToEnum<UInt64>  { static constexpr Types::Which value = Types::UInt64; };
template <> struct Field::TypeToEnum<UInt128> { static constexpr Types::Which value = Types::UInt128; };
template <> struct Field::TypeToEnum<UInt256> { static constexpr Types::Which value = Types::UInt256; };
template <> struct Field::TypeToEnum<UInt512> { static constexpr Types::Which value = Types::UInt512; };
template <> struct Field::TypeToEnum<Int64>   { static constexpr Types::Which value = Types::Int64; };
template <> struct Field::TypeToEnum<Int128>  { static constexpr Types::Which value = Types::Int128; };
template <> struct Field::TypeToEnum<Int256>  { static constexpr Types::Which value = Types::Int256; };
template <> struct Field::TypeToEnum<Int512>  { static constexpr Types::Which value = Types::Int512; };
template <> struct Field::TypeToEnum<UUID>    { static constexpr Types::Which value = Types::UUID; };
template <> struct Field::TypeToEnum<IPv4>    { static constexpr Types::Which value = Types::IPv4; };
template <> struct Field::TypeToEnum<IPv6>    { static constexpr Types::Which value = Types::IPv6; };
template <> struct Field::TypeToEnum<Float64> { static constexpr Types::Which value = Types::Float64; };
template <> struct Field::TypeToEnum<String>  { static constexpr Types::Which value = Types::String; };
template <> struct Field::TypeToEnum<Array>   { static constexpr Types::Which value = Types::Array; };
template <> struct Field::TypeToEnum<Tuple>   { static constexpr Types::Which value = Types::Tuple; };
template <> struct Field::TypeToEnum<Map>     { static constexpr Types::Which value = Types::Map; };
template <> struct Field::TypeToEnum<Object>  { static constexpr Types::Which value = Types::Object; };
template <> struct Field::TypeToEnum<ObjectWithSource> { static constexpr Types::Which value = Types::ObjectWithSource; };
template <> struct Field::TypeToEnum<DecimalField<Decimal32>>{ static constexpr Types::Which value = Types::Decimal32; };
template <> struct Field::TypeToEnum<DecimalField<Decimal64>>{ static constexpr Types::Which value = Types::Decimal64; };
template <> struct Field::TypeToEnum<DecimalField<Decimal128>>{ static constexpr Types::Which value = Types::Decimal128; };
template <> struct Field::TypeToEnum<DecimalField<Decimal256>>{ static constexpr Types::Which value = Types::Decimal256; };
template <> struct Field::TypeToEnum<DecimalField<Decimal512>>{ static constexpr Types::Which value = Types::Decimal512; };
template <> struct Field::TypeToEnum<DecimalField<DateTime64>>{ static constexpr Types::Which value = Types::Decimal64; };
template <> struct Field::TypeToEnum<DecimalField<Time64>>{ static constexpr Types::Which value = Types::Decimal64; };
template <> struct Field::TypeToEnum<AggregateFunctionStateData>{ static constexpr Types::Which value = Types::AggregateFunctionState; };
template <> struct Field::TypeToEnum<CustomType>{ static constexpr Types::Which value = Types::CustomType; };
template <> struct Field::TypeToEnum<NumberLiteral>{ static constexpr Types::Which value = Types::Number; };
template <> struct Field::TypeToEnum<bool>{ static constexpr Types::Which value = Types::Bool; };

template <> struct Field::EnumToType<Field::Types::Null>    { using Type = Null; };
template <> struct Field::EnumToType<Field::Types::UInt64>  { using Type = UInt64; };
template <> struct Field::EnumToType<Field::Types::UInt128> { using Type = UInt128; };
template <> struct Field::EnumToType<Field::Types::UInt256> { using Type = UInt256; };
template <> struct Field::EnumToType<Field::Types::UInt512> { using Type = UInt512; };
template <> struct Field::EnumToType<Field::Types::Int64>   { using Type = Int64; };
template <> struct Field::EnumToType<Field::Types::Int128>  { using Type = Int128; };
template <> struct Field::EnumToType<Field::Types::Int256>  { using Type = Int256; };
template <> struct Field::EnumToType<Field::Types::Int512>  { using Type = Int512; };
template <> struct Field::EnumToType<Field::Types::UUID>    { using Type = UUID; };
template <> struct Field::EnumToType<Field::Types::IPv4>    { using Type = IPv4; };
template <> struct Field::EnumToType<Field::Types::IPv6>    { using Type = IPv6; };
template <> struct Field::EnumToType<Field::Types::Float64> { using Type = Float64; };
template <> struct Field::EnumToType<Field::Types::String>  { using Type = String; };
template <> struct Field::EnumToType<Field::Types::Array>   { using Type = Array; };
template <> struct Field::EnumToType<Field::Types::Tuple>   { using Type = Tuple; };
template <> struct Field::EnumToType<Field::Types::Map>     { using Type = Map; };
template <> struct Field::EnumToType<Field::Types::Object>  { using Type = Object; };
template <> struct Field::EnumToType<Field::Types::ObjectWithSource> { using Type = ObjectWithSource; };
template <> struct Field::EnumToType<Field::Types::Decimal32> { using Type = DecimalField<Decimal32>; };
template <> struct Field::EnumToType<Field::Types::Decimal64> { using Type = DecimalField<Decimal64>; };
template <> struct Field::EnumToType<Field::Types::Decimal128> { using Type = DecimalField<Decimal128>; };
template <> struct Field::EnumToType<Field::Types::Decimal256> { using Type = DecimalField<Decimal256>; };
template <> struct Field::EnumToType<Field::Types::Decimal512> { using Type = DecimalField<Decimal512>; };
template <> struct Field::EnumToType<Field::Types::AggregateFunctionState> { using Type = AggregateFunctionStateData; };
template <> struct Field::EnumToType<Field::Types::CustomType> { using Type = CustomType; };
template <> struct Field::EnumToType<Field::Types::Number> { using Type = NumberLiteral; };
template <> struct Field::EnumToType<Field::Types::Bool> { using Type = UInt64; };

/// Use it to prevent inclusion of magic_enum in headers, which is very expensive for the compiler
std::string_view fieldTypeToString(Field::Types::Which type);

constexpr bool isInt64OrUInt64FieldType(Field::Types::Which t)
{
    return t == Field::Types::Int64
        || t == Field::Types::UInt64;
}

constexpr bool isInt64OrUInt64orBoolFieldType(Field::Types::Which t)
{
    return t == Field::Types::Int64
        || t == Field::Types::UInt64
        || t == Field::Types::Bool;
}

template <typename T>
requires not_field_or_bool_or_stringlike<T>
Field::Field(T && rhs) // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - `storage` is raw union storage placement-constructed by `createConcrete` before any read
{
    auto && val = castToNearestFieldType(std::forward<T>(rhs));
    createConcrete(std::forward<decltype(val)>(val));
}

template <typename T>
requires not_field_or_bool_or_stringlike<T>
Field & /// NOLINT
Field::operator=(T && rhs)
{
    auto && val = castToNearestFieldType(std::forward<T>(rhs));
    using U = decltype(val);
    if (which != TypeToEnum<std::decay_t<U>>::value)
    {
        destroy();
        createConcrete(std::forward<U>(val));
    }
    else
        assignConcrete(std::forward<U>(val));
    return *this;
}

inline Field & Field::operator=(std::string_view str)
{
    if (which != Types::String)
    {
        destroy();
        create(str.data(), str.size());
    }
    else
        assignString(str.data(), str.size());
    return *this;
}

inline Field & Field::operator=(String && str)
{
    if (which != Types::String)
    {
        destroy();
        create(std::move(str));
    }
    else
        assignString(std::move(str));
    return *this;
}

class ReadBuffer;
class WriteBuffer;

/// Binary serialization of generic field.
void writeFieldBinary(const Field & x, WriteBuffer & buf);
Field readFieldBinary(ReadBuffer & buf);

void readBinaryArray(Array & x, ReadBuffer & buf);
[[noreturn]] void readText(Array &, ReadBuffer &);
[[noreturn]] void readQuoted(Array &, ReadBuffer &);

void writeBinaryArray(const Array & x, WriteBuffer & buf);
void writeText(const Array & x, WriteBuffer & buf);
[[noreturn]] void writeQuoted(const Array &, WriteBuffer &);

void readBinary(Tuple & x, ReadBuffer & buf);
[[noreturn]] void readText(Tuple &, ReadBuffer &);
[[noreturn]] void readQuoted(Tuple &, ReadBuffer &);

void writeBinary(const Tuple & x, WriteBuffer & buf);
void writeText(const Tuple & x, WriteBuffer & buf);
[[noreturn]] void writeQuoted(const Tuple &, WriteBuffer &);

void readBinary(Map & x, ReadBuffer & buf);
[[noreturn]] void readText(Map &, ReadBuffer &);
[[noreturn]] void readQuoted(Map &, ReadBuffer &);

void writeBinary(const Map & x, WriteBuffer & buf);
void writeText(const Map & x, WriteBuffer & buf);
[[noreturn]] void writeQuoted(const Map &, WriteBuffer &);

void readBinary(Object & x, ReadBuffer & buf);
[[noreturn]] void readText(Object &, ReadBuffer &);
[[noreturn]] void readQuoted(Object &, ReadBuffer &);

void writeBinary(const Object & x, WriteBuffer & buf);
void writeText(const Object & x, WriteBuffer & buf);
void writeText(const ObjectWithSource & x, WriteBuffer & buf);

void writeBinary(const CustomType & x, WriteBuffer & buf);
void writeText(const CustomType & x, WriteBuffer & buf);

[[noreturn]] void writeQuoted(const Object &, WriteBuffer &);

[[noreturn]] void writeText(const AggregateFunctionStateData &, WriteBuffer &);

template <typename T>
inline void writeText(const DecimalField<T> & value, WriteBuffer & buf, bool trailing_zeros = false)
{
    writeText(value.getValue(), value.getScale(), buf, trailing_zeros);
}

template <typename T>
void readQuoted(DecimalField<T> & x, ReadBuffer & buf);

void writeFieldText(const Field & x, WriteBuffer & buf);


void writeFieldBinary(const Field & x, WriteBuffer & buf);
Field readFieldBinary(ReadBuffer & buf);

String fieldToString(const Field & x);

/// Rewrite every `Bool`-tagged `Field` inside `field`, recursively through `Tuple`/`Array`/`Map`, as
/// the `UInt64` form `IColumn::get` produces: a boolean has both representations, and `Field`
/// comparison and hashing read the tag before the value, so the two forms neither compare equal nor
/// hash alike. An `Object` is deliberately not entered, because its paths disagree: a dynamic path
/// keeps the `Bool` form on both sides, since `ColumnDynamic::get` rebuilds it, while a typed path is
/// read from its declared column as `UInt64`. Entering it needs path-aware handling, not this rewrite.
void normalizeBoolFields(Field & field);

/// Check if a Field contains a NaN value.
/// Float32 is stored as Float64 internally, so checking Float64 is sufficient.
inline bool isNaNField(const Field & f)
{
    return f.isNaN();
}

/// Check if a Field holds a floating-point zero of either sign. `-0.0` and `+0.0` compare equal, although
/// a function can tell the two representations apart: `toString(-0.0)` is `'-0'`.
/// Float32 is stored as Float64 internally, so checking Float64 is sufficient.
inline bool isFloatZeroField(const Field & f)
{
    return f.getType() == Field::Types::Float64 && f.safeGet<Float64>() == 0.0;
}

/// True when `field`, or any Field nested inside it at any depth, satisfies `predicate`.
/// The predicates above answer for a single value, while `Array`, `Tuple`, `Map` and `Object` hold Fields,
/// so they say nothing about what a container carries.
bool anyFieldSatisfies(const Field & field, bool (*predicate)(const Field &));

}

template <>
struct fmt::formatter<DB::Field>
{
    static constexpr auto parse(format_parse_context & ctx)
    {
        const auto * it = ctx.begin();
        const auto * end = ctx.end();

        /// Only support {}.
        if (it != end && *it != '}')
            throw fmt::format_error("Invalid format");

        return it;
    }

    template <typename FormatContext>
    auto format(const DB::Field & x, FormatContext & ctx) const
    {
        return fmt::format_to(ctx.out(), "{}", fieldToString(x));
    }
};
