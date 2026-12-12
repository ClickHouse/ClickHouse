#include <base/defines.h>
#include <Common/Exception.h>
#include <Common/checkStackSize.h>
#include <Common/FieldVisitorDump.h>
#include <Common/FieldVisitorToString.h>
#include <Common/FieldVisitorWriteBinary.h>
#include <Core/AccurateComparison.h>
#include <Core/DecimalComparison.h>
#include <Core/DecimalFunctions.h>
#include <Core/Field.h>
#include <Core/CompareHelper.h>
#include <IO/ReadBuffer.h>
#include <IO/WriteBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadBufferFromString.h>
#include <IO/readFloatText.h>
#include <IO/WriteBufferFromString.h>
#include <IO/readDecimalText.h>
#include <Common/LockMemoryExceptionInThread.h>

#include <absl/container/inlined_vector.h>


using namespace std::literals;

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_TYPE_OF_FIELD;
extern const int BAD_GET;
extern const int CANNOT_RESTORE_FROM_FIELD_DUMP;
extern const int CANNOT_PARSE_NUMBER;
extern const int DECIMAL_OVERFLOW;
extern const int INCORRECT_DATA;
extern const int NOT_IMPLEMENTED;
extern const int LOGICAL_ERROR;
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int ARGUMENT_OUT_OF_BOUND;
}

void Field::initEmptyContainer(Types::Which w)
{
    switch (w)
    {
        case Types::Array:  new (&storage) Array();  break;
        case Types::Tuple:  new (&storage) Tuple();  break;
        case Types::Map:    new (&storage) Map();    break;
        case Types::Object: new (&storage) Object(); break;
        default: break;
    }
    which = w;
}

void Field::createContainerIteratively(const Field & src)
{
    /// Build *this as a deep copy of `src`. Each pending entry is a (source, destination)
    /// pair of same-typed container Fields whose destination is empty and still needs its
    /// elements copied in. Container children are created empty and enqueued instead of
    /// being copied recursively, so the copy runs with a bounded native stack.
    initEmptyContainer(src.which);

    absl::InlinedVector<std::pair<const Field *, Field *>, 16> pending;

    /// On a mid-copy allocation failure, tear down what was built so we neither leak the
    /// partial container nor leave the storage in a half-constructed state (matches the
    /// strong guarantee the recursive std::vector copy used to provide).
    auto copy_level = [&pending](const Field & s, Field & d)
    {
        auto copy_vector = [&pending](const auto & sv, auto & dv)
        {
            dv.reserve(sv.size());  /// keep &dv.back() stable while we hand out pointers below
            for (const Field & se : sv)
            {
                if (isContainer(se.which))
                {
                    dv.emplace_back();
                    Field & de = dv.back();
                    de.initEmptyContainer(se.which);
                    pending.emplace_back(&se, &de);
                }
                else
                    dv.push_back(se);  /// leaf: a shallow copy, no recursion
            }
        };

        switch (d.which)
        {
            case Types::Array: copy_vector(s.get<Array>(), d.get<Array>()); break;
            case Types::Tuple: copy_vector(s.get<Tuple>(), d.get<Tuple>()); break;
            case Types::Map:   copy_vector(s.get<Map>(),   d.get<Map>());   break;
            case Types::Object:
            {
                /// std::map insertion never invalidates references to existing elements,
                /// so the &de pointers we enqueue stay valid.
                for (const auto & [key, se] : s.get<Object>())
                {
                    if (isContainer(se.which))
                    {
                        Field & de = d.get<Object>().emplace(key, Field()).first->second;
                        de.initEmptyContainer(se.which);
                        pending.emplace_back(&se, &de);
                    }
                    else
                        d.get<Object>().emplace(key, se);
                }
                break;
            }
            default: break;
        }
    };

    try
    {
        copy_level(src, *this);
        while (!pending.empty())
        {
            auto [s, d] = pending.back();
            pending.pop_back();
            copy_level(*s, *d);
        }
    }
    catch (...)
    {
        destroy();
        throw;
    }
}

static bool containerIsEmpty(const Field & f)
{
    switch (f.getType())
    {
        case Field::Types::Array:  return f.safeGet<Array>().empty();
        case Field::Types::Tuple:  return f.safeGet<Tuple>().empty();
        case Field::Types::Map:    return f.safeGet<Map>().empty();
        case Field::Types::Object: return f.safeGet<Object>().empty();
        default: return true;
    }
}

void Field::destroyContainerIteratively(Types::Which old_which) noexcept
{
    /// Tear down a (possibly deeply nested) container without native recursion: move every
    /// non-empty nested-container child into an explicit worklist so each vector/map
    /// destructor only ever destroys leaf elements (and already-emptied containers, which are
    /// trivial), keeping the native stack depth bounded regardless of the nesting depth.
    ///
    /// This runs from ~Field, so it must not throw. The worklist can allocate, and allocation
    /// goes through the throwing operator new, so suppress the memory-limit exception for its
    /// lifetime (memory is still tracked, so freeing the value being destroyed is still credited).
    /// The worklist only holds the current frontier of nested containers, which for a deeply
    /// nested value is narrow (a deep literal is query-size bounded, so it cannot also be wide);
    /// the inline buffer keeps that common case allocation-free.
    LockMemoryExceptionInThread block_memory_limit_exception;
    absl::InlinedVector<Field, 16> to_destroy;

    auto steal_children = [&to_destroy](Field & container, Types::Which w)
    {
        auto steal_from_vector = [&to_destroy](auto & vec)
        {
            for (Field & elem : vec)
                if (isContainer(elem.which) && !containerIsEmpty(elem))
                    to_destroy.push_back(std::move(elem));
        };

        switch (w)
        {
            case Types::Array: steal_from_vector(container.get<Array>()); break;
            case Types::Tuple: steal_from_vector(container.get<Tuple>()); break;
            case Types::Map:   steal_from_vector(container.get<Map>());   break;
            case Types::Object:
                for (auto & [key, elem] : container.get<Object>())
                    if (isContainer(elem.which) && !containerIsEmpty(elem))
                        to_destroy.push_back(std::move(elem));
                break;
            default: break;
        }
    };

    /// `which` is already Null here (set by destroy()), so drive off the saved `old_which`.
    steal_children(*this, old_which);
    switch (old_which)
    {
        case Types::Array:  destroy<Array>();  break;
        case Types::Tuple:  destroy<Tuple>();  break;
        case Types::Map:    destroy<Map>();    break;
        case Types::Object: destroy<Object>(); break;
        default: break;
    }

    while (!to_destroy.empty())
    {
        Field cur = std::move(to_destroy.back());
        to_destroy.pop_back();
        /// Empty `cur`'s nested containers into the worklist first, so destroying `cur` at the
        /// end of this scope stays shallow (its remaining children are leaves or emptied).
        steal_children(cur, cur.which);
    }
}

void Field::destroyContainerOrOutOfLine(Types::Which old_which) noexcept
{
    switch (old_which)
    {
        case Types::UInt512:    delete *reinterpret_cast<UInt512 **>(&storage); break;
        case Types::Int512:     delete *reinterpret_cast<Int512 **>(&storage); break;
        case Types::Decimal512: delete *reinterpret_cast<DecimalField<Decimal512> **>(&storage); break;
        default:                destroyContainerIteratively(old_which); break;
    }
}

bool AggregateFunctionStateData::operator < (const AggregateFunctionStateData &) const
{
    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Operator < is not implemented for AggregateFunctionStateData.");
}

bool AggregateFunctionStateData::operator <= (const AggregateFunctionStateData &) const
{
    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Operator <= is not implemented for AggregateFunctionStateData.");
}

bool AggregateFunctionStateData::operator > (const AggregateFunctionStateData &) const
{
    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Operator > is not implemented for AggregateFunctionStateData.");
}

bool AggregateFunctionStateData::operator >= (const AggregateFunctionStateData &) const
{
    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Operator >= is not implemented for AggregateFunctionStateData.");
}

bool NumberLiteral::operator < (const NumberLiteral &) const
{
    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Operator < is not implemented for NumberLiteral (resolve to concrete type first).");
}

bool NumberLiteral::operator <= (const NumberLiteral &) const
{
    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Operator <= is not implemented for NumberLiteral (resolve to concrete type first).");
}

bool NumberLiteral::operator > (const NumberLiteral &) const
{
    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Operator > is not implemented for NumberLiteral (resolve to concrete type first).");
}

bool NumberLiteral::operator >= (const NumberLiteral &) const
{
    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Operator >= is not implemented for NumberLiteral (resolve to concrete type first).");
}

Float64 NumberLiteral::toFloat64() const
{
    /// Hex floats (0x1p4) and hex integers can't be parsed by readFloatText, so use strtod for them.
    std::string_view digits = value;
    if (digits.starts_with('-'))
        digits.remove_prefix(1);
    if (digits.starts_with("0x") || digits.starts_with("0X"))
        return std::strtod(value.c_str(), nullptr);

    /// Decimal/exponent literals: use ClickHouse's own precise reader so the resolved value is
    /// deterministic and identical to how the same text is parsed elsewhere as Float64.
    ReadBufferFromString buf(value);
    Float64 result = 0;
    readFloatTextPrecise(result, buf);
    return result;
}

bool AggregateFunctionStateData::operator == (const AggregateFunctionStateData & rhs) const
{
    if (name != rhs.name)
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Comparing aggregate functions with different types: {} and {}",
                name, rhs.name);

    return data == rhs.data;
}

template <is_decimal T>
T DecimalField<T>::getScaleMultiplier() const
{
    return DecimalUtils::scaleMultiplier<T>(scale);
}

template <is_decimal T>
const DecimalField<T> & DecimalField<T>::operator += (const DecimalField<T> & r)
{
    if (scale != r.getScale())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Add different decimal fields");
    dec += r.getValue();
    return *this;
}

template <is_decimal T>
const DecimalField<T> & DecimalField<T>::operator -= (const DecimalField<T> & r)
{
    if (scale != r.getScale())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Sub different decimal fields");
    dec -= r.getValue();
    return *this;
}

static int compareContainersThreeWay(const Field & l, const Field & r);

/// -1 / 0 / +1 for a pair of container elements, ordered by type tag first and by value
/// second, which is how the container's own lexicographical comparison orders them.
static int compareFieldsThreeWay(const Field & l, const Field & r)
{
    if (l.getType() != r.getType())
        return l.getType() < r.getType() ? -1 : 1;

    switch (l.getType())
    {
        case Field::Types::Array:
        case Field::Types::Tuple:
        case Field::Types::Map:
        case Field::Types::Object:
            return compareContainersThreeWay(l, r);
        default:
            /// Probing both directions is O(1) for a scalar or opaque element, and it leaves
            /// `operator<` the single source of truth for every per-type rule (NaN placement,
            /// decimal rescaling, the types whose ordering throws).
            if (l < r)
                return -1;
            if (r < l)
                return 1;
            return 0;
    }
}

/// Each element must be visited once: `std::vector`'s own ordering compares an element type that
/// has no `operator<=>` by asking it both `a < b` and `b < a`, which costs 2^depth on a value
/// whose children compare equal.
static int compareContainersThreeWay(const Field & l, const Field & r)
{
    auto compare_vectors = [](const auto & lv, const auto & rv)
    {
        const size_t common_size = std::min(lv.size(), rv.size());
        for (size_t i = 0; i < common_size; ++i)
            if (int cmp = compareFieldsThreeWay(lv[i], rv[i]); cmp != 0)
                return cmp;
        if (lv.size() == rv.size())
            return 0;
        return lv.size() < rv.size() ? -1 : 1;
    };

    switch (l.getType())
    {
        case Field::Types::Array: return compare_vectors(l.safeGet<Array>(), r.safeGet<Array>());
        case Field::Types::Tuple: return compare_vectors(l.safeGet<Tuple>(), r.safeGet<Tuple>());
        case Field::Types::Map:   return compare_vectors(l.safeGet<Map>(),   r.safeGet<Map>());
        case Field::Types::Object:
        {
            /// A `std::map` is ordered lexicographically over its (key, value) pairs.
            const auto & lm = l.safeGet<Object>();
            const auto & rm = r.safeGet<Object>();
            auto lit = lm.begin();
            auto rit = rm.begin();
            for (; lit != lm.end() && rit != rm.end(); ++lit, ++rit)
            {
                if (lit->first != rit->first)
                    return lit->first < rit->first ? -1 : 1;
                if (int cmp = compareFieldsThreeWay(lit->second, rit->second); cmp != 0)
                    return cmp;
            }
            if (lit == lm.end() && rit == rm.end())
                return 0;
            return lit == lm.end() ? -1 : 1;
        }
        default:
            throw Exception(ErrorCodes::BAD_TYPE_OF_FIELD, "Bad type of Field");
    }
}

bool Field::operator< (const Field & rhs) const
{
    if (which < rhs.which)
        return true;
    if (which > rhs.which)
        return false;

    switch (which)
    {
        case Types::Null:    return get<Null>() < rhs.get<Null>();
        case Types::Bool:    [[fallthrough]];
        case Types::UInt64:  return get<UInt64>()  < rhs.get<UInt64>();
        case Types::UInt128: return get<UInt128>() < rhs.get<UInt128>();
        case Types::UInt256: return get<UInt256>() < rhs.get<UInt256>();
        case Types::UInt512: return get<UInt512>() < rhs.get<UInt512>();
        case Types::Int64:   return get<Int64>()   < rhs.get<Int64>();
        case Types::Int128:  return get<Int128>()  < rhs.get<Int128>();
        case Types::Int256:  return get<Int256>()  < rhs.get<Int256>();
        case Types::Int512:  return get<Int512>()  < rhs.get<Int512>();
        case Types::UUID:    return get<UUID>()    < rhs.get<UUID>();
        case Types::IPv4:    return get<IPv4>()    < rhs.get<IPv4>();
        case Types::IPv6:    return get<IPv6>()    < rhs.get<IPv6>();
        case Types::Float64:
            static constexpr int nan_direction_hint = 1; /// Put NaN at the end
            return FloatCompareHelper<Float64>::less(get<Float64>(), rhs.get<Float64>(), nan_direction_hint);
        case Types::String:  return get<String>()  < rhs.get<String>();
        case Types::Array:   [[fallthrough]];
        case Types::Tuple:   [[fallthrough]];
        case Types::Map:     [[fallthrough]];
        case Types::Object:  return compareContainersThreeWay(*this, rhs) < 0;
        case Types::Decimal32:  return get<DecimalField<Decimal32>>()  < rhs.get<DecimalField<Decimal32>>();
        case Types::Decimal64:  return get<DecimalField<Decimal64>>()  < rhs.get<DecimalField<Decimal64>>();
        case Types::Decimal128: return get<DecimalField<Decimal128>>() < rhs.get<DecimalField<Decimal128>>();
        case Types::Decimal256: return get<DecimalField<Decimal256>>() < rhs.get<DecimalField<Decimal256>>();
        case Types::Decimal512: return get<DecimalField<Decimal512>>() < rhs.get<DecimalField<Decimal512>>();
        case Types::AggregateFunctionState:  return get<AggregateFunctionStateData>() < rhs.get<AggregateFunctionStateData>();
        case Types::CustomType:  return get<CustomType>() < rhs.get<CustomType>();
        case Types::Number:  return get<NumberLiteral>() < rhs.get<NumberLiteral>();
    }

    throw Exception(ErrorCodes::BAD_TYPE_OF_FIELD, "Bad type of Field");
}

bool Field::operator<= (const Field & rhs) const
{
    if (which < rhs.which)
        return true;
    if (which > rhs.which)
        return false;

    switch (which)
    {
        case Types::Null:    return get<Null>() <= rhs.get<Null>();
        case Types::Bool: [[fallthrough]];
        case Types::UInt64:  return get<UInt64>()  <= rhs.get<UInt64>();
        case Types::UInt128: return get<UInt128>() <= rhs.get<UInt128>();
        case Types::UInt256: return get<UInt256>() <= rhs.get<UInt256>();
        case Types::UInt512: return get<UInt512>() <= rhs.get<UInt512>();
        case Types::Int64:   return get<Int64>()   <= rhs.get<Int64>();
        case Types::Int128:  return get<Int128>()  <= rhs.get<Int128>();
        case Types::Int256:  return get<Int256>()  <= rhs.get<Int256>();
        case Types::Int512:  return get<Int512>()  <= rhs.get<Int512>();
        case Types::UUID:    return get<UUID>().toUnderType() <= rhs.get<UUID>().toUnderType();
        case Types::IPv4:    return get<IPv4>()    <= rhs.get<IPv4>();
        case Types::IPv6:    return get<IPv6>()    <= rhs.get<IPv6>();
        case Types::Float64:
        {
            static constexpr int nan_direction_hint = 1; /// Put NaN at the end
            Float64 f1 = get<Float64>();
            Float64 f2 = rhs.get<Float64>();
            return FloatCompareHelper<Float64>::less(f1, f2, nan_direction_hint)
                || FloatCompareHelper<Float64>::equals(f1, f2, nan_direction_hint);
        }
        case Types::String:  return get<String>()  <= rhs.get<String>();
        case Types::Array:   [[fallthrough]];
        case Types::Tuple:   [[fallthrough]];
        case Types::Map:     [[fallthrough]];
        case Types::Object:  return compareContainersThreeWay(*this, rhs) <= 0;
        case Types::Decimal32:  return get<DecimalField<Decimal32>>()  <= rhs.get<DecimalField<Decimal32>>();
        case Types::Decimal64:  return get<DecimalField<Decimal64>>()  <= rhs.get<DecimalField<Decimal64>>();
        case Types::Decimal128: return get<DecimalField<Decimal128>>() <= rhs.get<DecimalField<Decimal128>>();
        case Types::Decimal256: return get<DecimalField<Decimal256>>() <= rhs.get<DecimalField<Decimal256>>();
        case Types::Decimal512: return get<DecimalField<Decimal512>>() <= rhs.get<DecimalField<Decimal512>>();
        case Types::AggregateFunctionState:  return get<AggregateFunctionStateData>() <= rhs.get<AggregateFunctionStateData>();
        case Types::CustomType:  return get<CustomType>() <= rhs.get<CustomType>();
        case Types::Number:  return get<NumberLiteral>() <= rhs.get<NumberLiteral>();
    }

    throw Exception(ErrorCodes::BAD_TYPE_OF_FIELD, "Bad type of Field");
}

bool Field::operator== (const Field & rhs) const
{
    if (which != rhs.which)
        return false;

    switch (which)
    {
        case Types::Null: return get<Null>() == rhs.get<Null>();
        case Types::Bool: [[fallthrough]];
        case Types::UInt64: return get<UInt64>() == rhs.get<UInt64>();
        case Types::Int64:   return get<Int64>() == rhs.get<Int64>();
        case Types::Float64:
            static constexpr int nan_direction_hint = 1; /// Put NaN at the end
            return FloatCompareHelper<Float64>::equals(get<Float64>(), rhs.get<Float64>(), nan_direction_hint);
        case Types::UUID:    return get<UUID>()    == rhs.get<UUID>();
        case Types::IPv4:    return get<IPv4>()    == rhs.get<IPv4>();
        case Types::IPv6:    return get<IPv6>()    == rhs.get<IPv6>();
        case Types::String:  return get<String>()  == rhs.get<String>();
        case Types::Array:   return get<Array>()   == rhs.get<Array>();
        case Types::Tuple:   return get<Tuple>()   == rhs.get<Tuple>();
        case Types::Map:     return get<Map>()     == rhs.get<Map>();
        case Types::Object:  return get<Object>()  == rhs.get<Object>();
        case Types::UInt128: return get<UInt128>() == rhs.get<UInt128>();
        case Types::UInt256: return get<UInt256>() == rhs.get<UInt256>();
        case Types::UInt512: return get<UInt512>() == rhs.get<UInt512>();
        case Types::Int128:  return get<Int128>()  == rhs.get<Int128>();
        case Types::Int256:  return get<Int256>()  == rhs.get<Int256>();
        case Types::Int512:  return get<Int512>()  == rhs.get<Int512>();
        case Types::Decimal32:  return get<DecimalField<Decimal32>>()  == rhs.get<DecimalField<Decimal32>>();
        case Types::Decimal64:  return get<DecimalField<Decimal64>>()  == rhs.get<DecimalField<Decimal64>>();
        case Types::Decimal128: return get<DecimalField<Decimal128>>() == rhs.get<DecimalField<Decimal128>>();
        case Types::Decimal256: return get<DecimalField<Decimal256>>() == rhs.get<DecimalField<Decimal256>>();
        case Types::Decimal512: return get<DecimalField<Decimal512>>() == rhs.get<DecimalField<Decimal512>>();
        case Types::AggregateFunctionState:  return get<AggregateFunctionStateData>() == rhs.get<AggregateFunctionStateData>();
        case Types::CustomType:  return get<CustomType>() == rhs.get<CustomType>();
        case Types::Number:  return get<NumberLiteral>() == rhs.get<NumberLiteral>();
    }

    throw Exception(ErrorCodes::BAD_TYPE_OF_FIELD, "Bad type of Field");
}

template <typename T>
static DecimalField<T> readDecimalFieldBinary(ReadBuffer & buf)
{
    T value{};
    readBinary(value, buf);
    UInt32 scale = 0;
    readBinary(scale, buf);
    /// The scale comes from the data; an out-of-range value later overruns a
    /// fixed-size buffer in the decimal text writer, so reject it here.
    if (scale > DecimalUtils::max_precision<T>)
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Scale {} is out of bounds (max scale: {})",
                        scale, DecimalUtils::max_precision<T>);
    return DecimalField<T>(value, scale);
}

static Field getBinaryValue(UInt8 type, ReadBuffer & buf)
{
    /// Containers are read recursively, and the nesting depth comes from the data.
    checkStackSize();

    switch (static_cast<Field::Types::Which>(type))
    {
        case Field::Types::Null:
        {
            return Field();
        }
        case Field::Types::UInt64:
        {
            UInt64 value = 0;
            readVarUInt(value, buf);
            return value;
        }
        case Field::Types::UInt128:
        {
            UInt128 value;
            readBinary(value, buf);
            return value;
        }
        case Field::Types::UInt256:
        {
            UInt256 value;
            readBinary(value, buf);
            return value;
        }
        case Field::Types::UInt512:
        {
            UInt512 value;
            readBinary(value, buf);
            return value;
        }
        case Field::Types::UUID:
        {
            UUID value;
            readBinary(value, buf);
            return value;
        }
        case Field::Types::IPv4:
        {
            IPv4 value;
            readBinary(value, buf);
            return value;
        }
        case Field::Types::IPv6:
        {
            IPv6 value;
            readBinary(value.toUnderType(), buf);
            return value;
        }
        case Field::Types::Int64:
        {
            Int64 value = 0;
            readVarInt(value, buf);
            return value;
        }
        case Field::Types::Int128:
        {
            Int128 value;
            readBinary(value, buf);
            return value;
        }
        case Field::Types::Int256:
        {
            Int256 value;
            readBinary(value, buf);
            return value;
        }
        case Field::Types::Int512:
        {
            Int512 value;
            readBinary(value, buf);
            return value;
        }
        case Field::Types::Float64:
        {
            Float64 value = 0;
            readFloatBinary(value, buf);
            return value;
        }
        case Field::Types::String:
        {
            std::string value;
            readStringBinaryGrowing(value, buf);
            return value;
        }
        case Field::Types::Array:
        {
            Array value;
            readBinaryArray(value, buf);
            return value;
        }
        case Field::Types::Tuple:
        {
            Tuple value;
            readBinary(value, buf);
            return value;
        }
        case Field::Types::Map:
        {
            Map value;
            readBinary(value, buf);
            return value;
        }
        case Field::Types::Object:
        {
            Object value;
            readBinary(value, buf);
            return value;
        }
        case Field::Types::AggregateFunctionState:
        {
            AggregateFunctionStateData value;
            readStringBinaryGrowing(value.name, buf);
            readStringBinaryGrowing(value.data, buf);
            return value;
        }
        case Field::Types::Bool:
        {
            UInt8 value = 0;
            readBinary(value, buf);
            return bool(value);
        }
        case Field::Types::Decimal32:
            return readDecimalFieldBinary<Decimal32>(buf);
        case Field::Types::Decimal64:
            return readDecimalFieldBinary<Decimal64>(buf);
        case Field::Types::Decimal128:
            return readDecimalFieldBinary<Decimal128>(buf);
        case Field::Types::Decimal256:
            return readDecimalFieldBinary<Decimal256>(buf);
        case Field::Types::Decimal512:
            return readDecimalFieldBinary<Decimal512>(buf);
        case Field::Types::CustomType:
            return Field();
        case Field::Types::Number:
        {
            std::string value;
            readStringBinary(value, buf);
            return NumberLiteral(std::move(value));
        }
    }
    throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown field type {}", std::to_string(type));
}

void readBinaryArray(Array & x, ReadBuffer & buf)
{
    size_t size = 0;
    readBinary(size, buf);

    for (size_t index = 0; index < size; ++index)
        x.push_back(readFieldBinary(buf));
}

void writeBinaryArray(const Array & x, WriteBuffer & buf)
{
    size_t size = x.size();
    writeBinary(size, buf);

    for (const auto & elem : x)
        writeFieldBinary(elem, buf);
}

void writeText(const Array & x, WriteBuffer & buf)
{
    String res = applyVisitor(FieldVisitorToString(), Field(x));
    buf.write(res.data(), res.size());
}

void readBinary(Tuple & x, ReadBuffer & buf)
{
    size_t size = 0;
    readBinary(size, buf);

    for (size_t index = 0; index < size; ++index)
        x.push_back(readFieldBinary(buf));
}

void writeBinary(const Tuple & x, WriteBuffer & buf)
{
    const size_t size = x.size();
    writeBinary(size, buf);

    for (const auto & elem : x)
        writeFieldBinary(elem, buf);
}

void writeText(const Tuple & x, WriteBuffer & buf)
{
    writeFieldText(Field(x), buf);
}

void readBinary(Map & x, ReadBuffer & buf)
{
    size_t size = 0;
    readBinary(size, buf);

    for (size_t index = 0; index < size; ++index)
        x.push_back(readFieldBinary(buf));
}

void writeBinary(const Map & x, WriteBuffer & buf)
{
    const size_t size = x.size();
    writeBinary(size, buf);

    for (const auto & elem : x)
        writeFieldBinary(elem, buf);
}

void writeText(const Map & x, WriteBuffer & buf)
{
    writeFieldText(Field(x), buf);
}

void readBinary(Object & x, ReadBuffer & buf)
{
    size_t size = 0;
    readBinary(size, buf);

    for (size_t index = 0; index < size; ++index)
    {
        UInt8 type = 0;
        String key;
        readBinary(type, buf);
        readStringBinaryGrowing(key, buf);
        x[key] = getBinaryValue(type, buf);
    }
}

void writeBinary(const Object & x, WriteBuffer & buf)
{
    const size_t size = x.size();
    writeBinary(size, buf);

    for (const auto & [key, value] : x)
    {
        const UInt8 type = value.getType();
        writeBinary(type, buf);
        writeBinary(key, buf);
        Field::dispatch([&buf] (const auto & val) { FieldVisitorWriteBinary()(val, buf); }, value);
    }
}

void writeText(const Object & x, WriteBuffer & buf)
{
    writeFieldText(Field(x), buf);
}

void writeBinary(const CustomType & x, WriteBuffer & buf)
{
    writeBinary(std::string_view(x.getTypeName()), buf);
    writeBinary(x.toString(), buf);
}

void writeText(const CustomType & x, WriteBuffer & buf)
{
    writeFieldText(Field(x), buf);
}

template <typename T>
void readQuoted(DecimalField<T> & x, ReadBuffer & buf)
{
    String text;
    readQuotedString(text, buf);
    ReadBufferFromString in(text);
    T value{};
    int32_t exponent = 0;
    uint32_t max_digits = static_cast<uint32_t>(-1);
    bool has_digits = false;
    if (!text.empty())
        readDigits<true>(in, value, max_digits, exponent, true, &has_digits);
    if (!has_digits || !in.eof())
        throw Exception(ErrorCodes::CANNOT_PARSE_NUMBER, "Cannot parse decimal dump '{}'", text);

    /// `readDigits` drops trailing fractional zeroes, but the dump writes them to keep the scale.
    size_t mantissa_end = std::min(text.find_first_of("eE"), text.size());
    uint32_t trailing_zeroes = 0;
    if (text.find('.') < mantissa_end)
        while (text[mantissa_end - 1 - trailing_zeroes] == '0')
            ++trailing_zeroes;
    if (!mulPow10AddChecked(value.value, trailing_zeroes, typename T::NativeType(0)))
        throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Decimal math overflow");

    /// An out-of-range scale overruns the decimal text writer.
    Int64 total_exponent = static_cast<Int64>(exponent) - trailing_zeroes;
    UInt32 scale = 0;
    if (total_exponent > 0)
    {
        if (!mulPow10AddChecked(value.value, static_cast<uint32_t>(std::min<Int64>(total_exponent, UINT32_MAX)), typename T::NativeType(0)))
            throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Decimal math overflow");
    }
    else if (-total_exponent > static_cast<Int64>(DecimalUtils::max_precision<T>))
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Scale {} is out of bounds (max scale: {})",
                        -total_exponent, DecimalUtils::max_precision<T>);
    else
        scale = static_cast<UInt32>(-total_exponent);
    x = DecimalField<T>{value, scale};
}

[[noreturn]] void readText(Array &, ReadBuffer &) { throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot read Array."); }
[[noreturn]] void readQuoted(Array &, ReadBuffer &) { throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot read Array."); }
[[noreturn]] void writeQuoted(const Array &, WriteBuffer &) { throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot write Array quoted."); }
[[noreturn]] void readText(Tuple &, ReadBuffer &) { throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot read Tuple."); }
[[noreturn]] void readQuoted(Tuple &, ReadBuffer &) { throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot read Tuple."); }
[[noreturn]] void writeQuoted(const Tuple &, WriteBuffer &) { throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot write Tuple quoted."); }
[[noreturn]] void readText(Map &, ReadBuffer &) { throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot read Map."); }
[[noreturn]] void readQuoted(Map &, ReadBuffer &) { throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot read Map."); }
[[noreturn]] void writeQuoted(const Map &, WriteBuffer &) { throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot write Map quoted."); }
[[noreturn]] void readText(Object &, ReadBuffer &) { throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot read Object."); }
[[noreturn]] void readQuoted(Object &, ReadBuffer &) { throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot read Object."); }
[[noreturn]] void writeQuoted(const Object &, WriteBuffer &) { throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot write Object quoted."); }
[[noreturn]] void writeText(const AggregateFunctionStateData &, WriteBuffer &)
{
    // This probably doesn't make any sense, but we have to have it for
    // completeness, so that we can use toString(field_value) in field visitors.
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot convert a Field of type AggregateFunctionStateData to human-readable text");
}


template void readQuoted<Decimal32>(DecimalField<Decimal32> & x, ReadBuffer & buf);
template void readQuoted<Decimal64>(DecimalField<Decimal64> & x, ReadBuffer & buf);
template void readQuoted<Decimal128>(DecimalField<Decimal128> & x, ReadBuffer & buf);
template void readQuoted<Decimal256>(DecimalField<Decimal256> & x, ReadBuffer & buf);
template void readQuoted<Decimal512>(DecimalField<Decimal512> & x, ReadBuffer & buf);

void writeFieldText(const Field & x, WriteBuffer & buf)
{
    String res = Field::dispatch(FieldVisitorToString(), x);
    buf.write(res.data(), res.size());
}

void writeFieldBinary(const Field & x, WriteBuffer & buf)
{
    const UInt8 type = x.getType();
    writeBinary(type, buf);
    Field::dispatch([&buf] (const auto & value) { FieldVisitorWriteBinary()(value, buf); }, x);
}

Field readFieldBinary(ReadBuffer & buf)
{
    UInt8 type = 0;
    readBinary(type, buf);
    return getBinaryValue(type, buf);
}

Field Field::resolveNumberLiteral() const
{
    /// Recurse into containers so nested literals (e.g. `[6.7]` used as an aggregate function
    /// parameter, parsed as an Array of NumberLiteral) are resolved element-wise.
    auto resolve_vector = [](const auto & container)
    {
        std::decay_t<decltype(container)> result;
        result.reserve(container.size());
        for (const auto & elem : container)
            result.push_back(elem.resolveNumberLiteral());
        return result;
    };

    if (which == Types::Array)
        return resolve_vector(get<Array>());
    if (which == Types::Tuple)
        return resolve_vector(get<Tuple>());
    if (which == Types::Map)
        return resolve_vector(get<Map>());

    if (which != Types::Number)
        return *this;

    const auto & num = get<NumberLiteral>();
    const String & s = num.value;

    if (s.empty())
        throw Exception(ErrorCodes::CANNOT_PARSE_NUMBER, "Empty numeric literal");

    /// Check if this looks like a pure integer (no decimal point or exponent).
    bool is_integer = true;
    for (size_t i = (s[0] == '-' ? 1 : 0); i < s.size(); ++i)
    {
        if (s[i] == '.' || s[i] == 'e' || s[i] == 'E')
        {
            is_integer = false;
            break;
        }
    }

    if (!is_integer)
    {
        /// Decimal/exponent literal → resolve to Float64 (backward compat).
        return num.toFloat64();
    }

    /// Integer literal → resolve to the smallest fitting integer type.
    /// tryReadIntText doesn't detect overflow for wide integers, so we verify
    /// by converting back to string and comparing with the original.
    bool negative = !s.empty() && s[0] == '-';
    std::string_view digits = s;
    if (negative)
        digits.remove_prefix(1);

    auto verifyRoundtrip = [](const auto & value, std::string_view expected) -> bool
    {
        WriteBufferFromOwnString wb;
        writeText(value, wb);
        return wb.str() == expected;
    };

    if (negative)
    {
        {
            ReadBufferFromString buf(s);
            Int128 value;
            if (tryReadIntText(value, buf) && buf.eof() && value < 0 && verifyRoundtrip(value, s))
                return value;
        }
        {
            ReadBufferFromString buf(s);
            Int256 value;
            if (tryReadIntText(value, buf) && buf.eof() && value < 0 && verifyRoundtrip(value, s))
                return value;
        }
    }
    else
    {
        {
            ReadBufferFromString buf(s);
            UInt128 value;
            if (tryReadIntText(value, buf) && buf.eof() && verifyRoundtrip(value, s))
                return value;
        }
        {
            ReadBufferFromString buf(s);
            UInt256 value;
            if (tryReadIntText(value, buf) && buf.eof() && verifyRoundtrip(value, s))
                return value;
        }
    }

    /// Value doesn't fit in any integer type. Fall back to Float64 (approximate).
    return num.toFloat64();
}

String Field::dump() const
{
    return applyVisitor(FieldVisitorDump(), *this);
}

Field Field::restoreFromDump(std::string_view dump_)
{
    auto show_error = [&dump_]
    {
        throw Exception(ErrorCodes::CANNOT_RESTORE_FROM_FIELD_DUMP, "Couldn't restore Field from dump: {}", String{dump_});
    };

    std::string_view dump = dump_;
    trim(dump);

    if (dump == "NULL")
        return {};

    std::string_view prefix = std::string_view{"Int64_"};
    if (dump.starts_with(prefix))
    {
        Int64 value = parseFromString<Int64>(dump.substr(prefix.length()));
        return value;
    }

    prefix = std::string_view{"UInt64_"};
    if (dump.starts_with(prefix))
    {
        UInt64 value = parseFromString<UInt64>(dump.substr(prefix.length()));
        return value;
    }

    prefix = std::string_view{"Int128_"};
    if (dump.starts_with(prefix))
    {
        Int128 value = parseFromString<Int128>(dump.substr(prefix.length()));
        return value;
    }

    prefix = std::string_view{"UInt128_"};
    if (dump.starts_with(prefix))
    {
        UInt128 value = parseFromString<UInt128>(dump.substr(prefix.length()));
        return value;
    }

    prefix = std::string_view{"Int256_"};
    if (dump.starts_with(prefix))
    {
        Int256 value = parseFromString<Int256>(dump.substr(prefix.length()));
        return value;
    }

    prefix = std::string_view{"UInt256_"};
    if (dump.starts_with(prefix))
    {
        UInt256 value = parseFromString<UInt256>(dump.substr(prefix.length()));
        return value;
    }

    prefix = std::string_view{"UInt512_"};
    if (dump.starts_with(prefix))
    {
        UInt512 value = parseFromString<UInt512>(dump.substr(prefix.length()));
        return value;
    }

    prefix = std::string_view{"Int512_"};
    if (dump.starts_with(prefix))
    {
        Int512 value = parseFromString<Int512>(dump.substr(prefix.length()));
        return value;
    }

    prefix = std::string_view{"Float64_"};
    if (dump.starts_with(prefix))
    {
        Float64 value = parseFromString<Float64>(dump.substr(prefix.length()));
        return value;
    }

    prefix = std::string_view{"Decimal32_"};
    if (dump_.starts_with(prefix))
    {
        DecimalField<Decimal32> decimal;
        ReadBufferFromString buf{dump.substr(prefix.length())};
        readQuoted(decimal, buf);
        if (!buf.eof())
            show_error();
        return decimal;
    }

    prefix = std::string_view{"Decimal64_"};
    if (dump_.starts_with(prefix))
    {
        DecimalField<Decimal64> decimal;
        ReadBufferFromString buf{dump.substr(prefix.length())};
        readQuoted(decimal, buf);
        if (!buf.eof())
            show_error();
        return decimal;
    }

    prefix = std::string_view{"Decimal128_"};
    if (dump_.starts_with(prefix))
    {
        DecimalField<Decimal128> decimal;
        ReadBufferFromString buf{dump.substr(prefix.length())};
        readQuoted(decimal, buf);
        if (!buf.eof())
            show_error();
        return decimal;
    }

    prefix = std::string_view{"Decimal256_"};
    if (dump_.starts_with(prefix))
    {
        DecimalField<Decimal256> decimal;
        ReadBufferFromString buf{dump.substr(prefix.length())};
        readQuoted(decimal, buf);
        if (!buf.eof())
            show_error();
        return decimal;
    }

    prefix = std::string_view{"Decimal512_"};
    if (dump_.starts_with(prefix))
    {
        DecimalField<Decimal512> decimal;
        ReadBufferFromString buf{dump.substr(prefix.length())};
        readQuoted(decimal, buf);
        if (!buf.eof())
            show_error();
        return decimal;
    }

    if (dump.starts_with("\'"))
    {
        String str;
        ReadBufferFromString buf{dump};
        readQuoted(str, buf);
        if (!buf.eof())
            show_error();
        return str;
    }

    /// `FieldVisitorDump` writes these as `UUID_'...'`, `IPv4_'...'`, `IPv6_'...'`.
    prefix = std::string_view{"UUID_"};
    if (dump.starts_with(prefix))
    {
        UUID value;
        ReadBufferFromString buf{dump.substr(prefix.length())};
        readQuoted(value, buf);
        if (!buf.eof())
            show_error();
        return value;
    }

    prefix = std::string_view{"IPv4_"};
    if (dump.starts_with(prefix))
    {
        IPv4 value;
        ReadBufferFromString buf{dump.substr(prefix.length())};
        readQuoted(value, buf);
        if (!buf.eof())
            show_error();
        return value;
    }

    prefix = std::string_view{"IPv6_"};
    if (dump.starts_with(prefix))
    {
        IPv6 value;
        ReadBufferFromString buf{dump.substr(prefix.length())};
        readQuoted(value, buf);
        if (!buf.eof())
            show_error();
        return value;
    }

    prefix = std::string_view{"Bool_"};
    if (dump.starts_with(prefix))
    {
        bool value = parseFromString<bool>(dump.substr(prefix.length()));
        return value;
    }

    prefix = std::string_view{"Array_["};
    if (dump.starts_with(prefix))
    {
        std::string_view tail = dump.substr(prefix.length());
        trimLeft(tail);
        Array array;
        while (tail != "]")
        {
            size_t separator = tail.find_first_of(",]");
            if (separator == std::string_view::npos)
                show_error();
            bool comma = (tail[separator] == ',');
            std::string_view element = tail.substr(0, separator);
            tail.remove_prefix(separator);
            if (comma)
                tail.remove_prefix(1);
            trimLeft(tail);
            if (!comma && tail != "]")
                show_error();
            array.push_back(Field::restoreFromDump(element));
        }
        return array;
    }

    prefix = std::string_view{"Tuple_("};
    if (dump.starts_with(prefix))
    {
        std::string_view tail = dump.substr(prefix.length());
        trimLeft(tail);
        Tuple tuple;
        while (tail != ")")
        {
            size_t separator = tail.find_first_of(",)");
            if (separator == std::string_view::npos)
                show_error();
            bool comma = (tail[separator] == ',');
            std::string_view element = tail.substr(0, separator);
            tail.remove_prefix(separator);
            if (comma)
                tail.remove_prefix(1);
            trimLeft(tail);
            if (!comma && tail != ")")
                show_error();
            tuple.push_back(Field::restoreFromDump(element));
        }
        return tuple;
    }

    prefix = std::string_view{"Map_("};
    if (dump.starts_with(prefix))
    {
        std::string_view tail = dump.substr(prefix.length());
        trimLeft(tail);
        Map map;
        while (tail != ")")
        {
            size_t separator = tail.find_first_of(",)");
            if (separator == std::string_view::npos)
                show_error();
            bool comma = (tail[separator] == ',');
            std::string_view element = tail.substr(0, separator);
            tail.remove_prefix(separator);
            if (comma)
                tail.remove_prefix(1);
            trimLeft(tail);
            if (!comma && tail != ")")
                show_error();
            map.push_back(Field::restoreFromDump(element));
        }
        return map;
    }

    prefix = std::string_view{"AggregateFunctionState_("};
    if (dump.starts_with(prefix))
    {
        /// `FieldVisitorDump` writes `AggregateFunctionState_('name', 'data')`. Both quoted strings
        /// may legitimately contain embedded `,` (e.g. `quantiles(0.5, 0.9)` as the name) or `)`
        /// (binary bytes in the serialized aggregate state), so a raw search for `,` / `)` is
        /// quote-unaware and rejects valid round-trips. Parse the two quoted strings in order and
        /// then require the closing paren and EOF.
        ReadBufferFromString buf{dump.substr(prefix.length())};
        AggregateFunctionStateData res;
        readQuotedString(res.name, buf);
        skipWhitespaceIfAny(buf);
        if (!checkChar(',', buf))
            show_error();
        skipWhitespaceIfAny(buf);
        readQuotedString(res.data, buf);
        skipWhitespaceIfAny(buf);
        if (!checkChar(')', buf))
            show_error();
        if (!buf.eof())
            show_error();
        return res;
    }

    prefix = std::string_view{"Number_"};
    if (dump.starts_with(prefix))
    {
        return NumberLiteral(String{dump.substr(prefix.length())});
    }

    show_error();
    UNREACHABLE();
}


template <typename T>
bool decimalEqual(T x, T y, UInt32 x_scale, UInt32 y_scale)
{
    bool check_overflow = true;
    using Comparator = DecimalComparison<T, T, EqualsOp>;
    return Comparator::compare(x, y, x_scale, y_scale, check_overflow);
}

template <typename T>
bool decimalLess(T x, T y, UInt32 x_scale, UInt32 y_scale)
{
    bool check_overflow = true;
    using Comparator = DecimalComparison<T, T, LessOp>;
    return Comparator::compare(x, y, x_scale, y_scale, check_overflow);
}

template <typename T>
bool decimalLessOrEqual(T x, T y, UInt32 x_scale, UInt32 y_scale)
{
    bool check_overflow = true;
    using Comparator = DecimalComparison<T, T, LessOrEqualsOp>;
    return Comparator::compare(x, y, x_scale, y_scale, check_overflow);
}


template bool decimalEqual<Decimal32>(Decimal32 x, Decimal32 y, UInt32 x_scale, UInt32 y_scale);
template bool decimalEqual<Decimal64>(Decimal64 x, Decimal64 y, UInt32 x_scale, UInt32 y_scale);
template bool decimalEqual<Decimal128>(Decimal128 x, Decimal128 y, UInt32 x_scale, UInt32 y_scale);
template bool decimalEqual<Decimal256>(Decimal256 x, Decimal256 y, UInt32 x_scale, UInt32 y_scale);
template bool decimalEqual<Decimal512>(Decimal512 x, Decimal512 y, UInt32 x_scale, UInt32 y_scale);
template bool decimalEqual<DateTime64>(DateTime64 x, DateTime64 y, UInt32 x_scale, UInt32 y_scale);
template bool decimalEqual<Time64>(Time64 x, Time64 y, UInt32 x_scale, UInt32 y_scale);

template bool decimalLess<Decimal32>(Decimal32 x, Decimal32 y, UInt32 x_scale, UInt32 y_scale);
template bool decimalLess<Decimal64>(Decimal64 x, Decimal64 y, UInt32 x_scale, UInt32 y_scale);
template bool decimalLess<Decimal128>(Decimal128 x, Decimal128 y, UInt32 x_scale, UInt32 y_scale);
template bool decimalLess<Decimal256>(Decimal256 x, Decimal256 y, UInt32 x_scale, UInt32 y_scale);
template bool decimalLess<Decimal512>(Decimal512 x, Decimal512 y, UInt32 x_scale, UInt32 y_scale);
template bool decimalLess<DateTime64>(DateTime64 x, DateTime64 y, UInt32 x_scale, UInt32 y_scale);
template bool decimalLess<Time64>(Time64 x, Time64 y, UInt32 x_scale, UInt32 y_scale);

template bool decimalLessOrEqual<Decimal32>(Decimal32 x, Decimal32 y, UInt32 x_scale, UInt32 y_scale);
template bool decimalLessOrEqual<Decimal64>(Decimal64 x, Decimal64 y, UInt32 x_scale, UInt32 y_scale);
template bool decimalLessOrEqual<Decimal128>(Decimal128 x, Decimal128 y, UInt32 x_scale, UInt32 y_scale);
template bool decimalLessOrEqual<Decimal256>(Decimal256 x, Decimal256 y, UInt32 x_scale, UInt32 y_scale);
template bool decimalLessOrEqual<Decimal512>(Decimal512 x, Decimal512 y, UInt32 x_scale, UInt32 y_scale);
template bool decimalLessOrEqual<DateTime64>(DateTime64 x, DateTime64 y, UInt32 x_scale, UInt32 y_scale);
template bool decimalLessOrEqual<Time64>(Time64 x, Time64 y, UInt32 x_scale, UInt32 y_scale);


static void writeText(const Null & x, WriteBuffer & buf)
{
    if (x.isNegativeInfinity())
        writeText("-Inf", buf);
    if (x.isPositiveInfinity())
        writeText("+Inf", buf);
    else
        writeText("NULL", buf);
}

inline void writeText(const NumberLiteral & x, WriteBuffer & buf)
{
    writeString(x.value, buf);
}

String fieldToString(const Field & x)
{
    return Field::dispatch(
        [] (const auto & value)
        {
            return toString(value);
        },
        x);
}

void normalizeBoolFields(Field & field)
{
    if (field.getType() == Field::Types::Bool)
    {
        field = field.safeGet<UInt64>();
    }
    else if (field.getType() == Field::Types::Tuple)
    {
        auto & tuple = field.safeGet<Tuple>();
        for (auto & elem : tuple)
            normalizeBoolFields(elem);
    }
    else if (field.getType() == Field::Types::Array)
    {
        auto & array = field.safeGet<Array>();
        for (auto & elem : array)
            normalizeBoolFields(elem);
    }
    else if (field.getType() == Field::Types::Map)
    {
        auto & map = field.safeGet<Map>();
        for (auto & elem : map)
            normalizeBoolFields(elem);
    }
}

bool anyFieldSatisfies(const Field & field, bool (*predicate)(const Field &))
{
    /// Walked with an explicit worklist, like the copy and destroy paths above, so the native stack
    /// depth does not follow the nesting depth of a value that arrives from data rather than a literal.
    absl::InlinedVector<const Field *, 16> pending{&field};

    while (!pending.empty())
    {
        const Field * current = pending.back();
        pending.pop_back();

        if (predicate(*current))
            return true;

        switch (current->getType())
        {
            case Field::Types::Array:
                for (const Field & element : current->safeGet<Array>())
                    pending.push_back(&element);
                break;
            case Field::Types::Tuple:
                for (const Field & element : current->safeGet<Tuple>())
                    pending.push_back(&element);
                break;
            case Field::Types::Map:
                for (const Field & element : current->safeGet<Map>())
                    pending.push_back(&element);
                break;
            case Field::Types::Object:
                for (const auto & [_, element] : current->safeGet<Object>())
                    pending.push_back(&element);
                break;
            default:
                break;
        }
    }

    return false;
}

bool sameConstantValue(const Field & lhs, const Field & rhs)
{
    /// An explicit worklist, like `anyFieldSatisfies`.
    absl::InlinedVector<std::pair<const Field *, const Field *>, 16> pending{{&lhs, &rhs}};

    auto push_elements = [&](const FieldVector & lhs_elements, const FieldVector & rhs_elements)
    {
        if (lhs_elements.size() != rhs_elements.size())
            return false;
        for (size_t i = 0; i < lhs_elements.size(); ++i)
            pending.emplace_back(&lhs_elements[i], &rhs_elements[i]);
        return true;
    };

    while (!pending.empty())
    {
        auto [lhs_value, rhs_value] = pending.back();
        pending.pop_back();

        if (lhs_value->getType() != rhs_value->getType())
            return false;

        switch (lhs_value->getType())
        {
            case Field::Types::AggregateFunctionState:
            {
                const auto & lhs_state = lhs_value->safeGet<AggregateFunctionStateData>();
                const auto & rhs_state = rhs_value->safeGet<AggregateFunctionStateData>();
                if (lhs_state.name != rhs_state.name || lhs_state.data != rhs_state.data)
                    return false;
                break;
            }
            case Field::Types::Array:
                if (!push_elements(lhs_value->safeGet<Array>(), rhs_value->safeGet<Array>()))
                    return false;
                break;
            case Field::Types::Tuple:
                if (!push_elements(lhs_value->safeGet<Tuple>(), rhs_value->safeGet<Tuple>()))
                    return false;
                break;
            case Field::Types::Map:
                if (!push_elements(lhs_value->safeGet<Map>(), rhs_value->safeGet<Map>()))
                    return false;
                break;
            case Field::Types::Object:
            {
                const auto & lhs_object = lhs_value->safeGet<Object>();
                const auto & rhs_object = rhs_value->safeGet<Object>();
                if (lhs_object.size() != rhs_object.size())
                    return false;
                for (auto lhs_it = lhs_object.begin(), rhs_it = rhs_object.begin(); lhs_it != lhs_object.end(); ++lhs_it, ++rhs_it)
                {
                    if (lhs_it->first != rhs_it->first)
                        return false;
                    pending.emplace_back(&lhs_it->second, &rhs_it->second);
                }
                break;
            }
            default:
                if (*lhs_value != *rhs_value)
                    return false;
                break;
        }
    }

    return true;
}

std::string_view fieldTypeToString(Field::Types::Which type)
{
    switch (type)
    {
        case Field::Types::Which::Null: return "Null"sv;
        case Field::Types::Which::Array: return "Array"sv;
        case Field::Types::Which::Tuple: return "Tuple"sv;
        case Field::Types::Which::Map: return "Map"sv;
        case Field::Types::Which::Object: return "Object"sv;
        case Field::Types::Which::AggregateFunctionState: return "AggregateFunctionState"sv;
        case Field::Types::Which::Bool: return "Bool"sv;
        case Field::Types::Which::String: return "String"sv;
        case Field::Types::Which::Decimal32: return "Decimal32"sv;
        case Field::Types::Which::Decimal64: return "Decimal64"sv;
        case Field::Types::Which::Decimal128: return "Decimal128"sv;
        case Field::Types::Which::Decimal256: return "Decimal256"sv;
        case Field::Types::Which::Decimal512: return "Decimal512"sv;
        case Field::Types::Which::Float64: return "Float64"sv;
        case Field::Types::Which::Int64: return "Int64"sv;
        case Field::Types::Which::Int128: return "Int128"sv;
        case Field::Types::Which::Int256: return "Int256"sv;
        case Field::Types::Which::Int512: return "Int512"sv;
        case Field::Types::Which::UInt64: return "UInt64"sv;
        case Field::Types::Which::UInt128: return "UInt128"sv;
        case Field::Types::Which::UInt256: return "UInt256"sv;
        case Field::Types::Which::UInt512: return "UInt512"sv;
        case Field::Types::Which::UUID: return "UUID"sv;
        case Field::Types::Which::IPv4: return "IPv4"sv;
        case Field::Types::Which::IPv6: return "IPv6"sv;
        case Field::Types::Which::CustomType: return "CustomType"sv;
        case Field::Types::Which::Number: return "Number"sv;
    }
}

/// Keep in mind, that "magic_enum" is very expensive for compiler, that's why we don't use it.
std::string_view Field::getTypeName() const
{
    return fieldTypeToString(which);
}

template class DecimalField<Decimal32>;
template class DecimalField<Decimal64>;
template class DecimalField<Decimal128>;
template class DecimalField<Decimal256>;
template class DecimalField<Decimal512>;
template class DecimalField<DateTime64>;
template class DecimalField<Time64>;

template <typename T>
NearestFieldType<std::decay_t<T>> & Field::safeGet() &
{
    const Types::Which target = TypeToEnum<NearestFieldType<std::decay_t<T>>>::value;

    /// bool is stored as uint64, will be returned as UInt64 when requested as bool or UInt64, as Int64 when requested as Int64
    /// also allow UInt64 <-> Int64 conversion
    if (target != which &&
        !(which == Field::Types::Bool && (target == Field::Types::UInt64 || target == Field::Types::Int64)) &&
        !(isInt64OrUInt64FieldType(which) && isInt64OrUInt64FieldType(target)))
        throw Exception(ErrorCodes::BAD_GET, "Bad get: has {}, requested {}", getTypeName(), fieldTypeToString(target));

    return get<T>();
}

template NearestFieldType<std::decay_t<bool>> & Field::safeGet<bool>() &;
template NearestFieldType<std::decay_t<UInt8>> & Field::safeGet<UInt8>() &;
template NearestFieldType<std::decay_t<UInt16>> & Field::safeGet<UInt16>() &;
template NearestFieldType<std::decay_t<UInt32>> & Field::safeGet<UInt32>() &;
template NearestFieldType<std::decay_t<UInt64>> & Field::safeGet<UInt64>() &;
template NearestFieldType<std::decay_t<UInt128>> & Field::safeGet<UInt128>() &;
template NearestFieldType<std::decay_t<UInt256>> & Field::safeGet<UInt256>() &;
template NearestFieldType<std::decay_t<UInt512>> & Field::safeGet<UInt512>() &;
template NearestFieldType<std::decay_t<Int8>> & Field::safeGet<Int8>() &;
template NearestFieldType<std::decay_t<Int16>> & Field::safeGet<Int16>() &;
template NearestFieldType<std::decay_t<Int32>> & Field::safeGet<Int32>() &;
template NearestFieldType<std::decay_t<Int64>> & Field::safeGet<Int64>() &;
template NearestFieldType<std::decay_t<Int128>> & Field::safeGet<Int128>() &;
template NearestFieldType<std::decay_t<Int256>> & Field::safeGet<Int256>() &;
template NearestFieldType<std::decay_t<Int512>> & Field::safeGet<Int512>() &;
template NearestFieldType<std::decay_t<BFloat16>> & Field::safeGet<BFloat16>() &;
template NearestFieldType<std::decay_t<Float32>> & Field::safeGet<Float32>() &;
template NearestFieldType<std::decay_t<Float64>> & Field::safeGet<Float64>() &;
template NearestFieldType<std::decay_t<String>> & Field::safeGet<String>() &;
template NearestFieldType<std::decay_t<UUID>> & Field::safeGet<UUID>() &;
template NearestFieldType<std::decay_t<IPv4>> & Field::safeGet<IPv4>() &;
template NearestFieldType<std::decay_t<IPv6>> & Field::safeGet<IPv6>() &;
template NearestFieldType<std::decay_t<Decimal32>> & Field::safeGet<Decimal32>() &;
template NearestFieldType<std::decay_t<Decimal64>> & Field::safeGet<Decimal64>() &;
template NearestFieldType<std::decay_t<Decimal128>> & Field::safeGet<Decimal128>() &;
template NearestFieldType<std::decay_t<Decimal256>> & Field::safeGet<Decimal256>() &;
template NearestFieldType<std::decay_t<Decimal512>> & Field::safeGet<Decimal512>() &;
template NearestFieldType<std::decay_t<DateTime64>> & Field::safeGet<DateTime64>() &;
template NearestFieldType<std::decay_t<Time64>> & Field::safeGet<Time64>() &;
template NearestFieldType<std::decay_t<DecimalField<Decimal32>>> & Field::safeGet<DecimalField<Decimal32>>() &;
template NearestFieldType<std::decay_t<DecimalField<Decimal64>>> & Field::safeGet<DecimalField<Decimal64>>() &;
template NearestFieldType<std::decay_t<DecimalField<Decimal128>>> & Field::safeGet<DecimalField<Decimal128>>() &;
template NearestFieldType<std::decay_t<DecimalField<Decimal256>>> & Field::safeGet<DecimalField<Decimal256>>() &;
template NearestFieldType<std::decay_t<DecimalField<Decimal512>>> & Field::safeGet<DecimalField<Decimal512>>() &;
template NearestFieldType<std::decay_t<DecimalField<DateTime64>>> & Field::safeGet<DecimalField<DateTime64>>() &;
template NearestFieldType<std::decay_t<DecimalField<Time64>>> & Field::safeGet<DecimalField<Time64>>() &;
template NearestFieldType<std::decay_t<AggregateFunctionStateData>> & Field::safeGet<AggregateFunctionStateData>() &;
template NearestFieldType<std::decay_t<Array>> & Field::safeGet<Array>() &;
template NearestFieldType<std::decay_t<Map>> & Field::safeGet<Map>() &;
template NearestFieldType<std::decay_t<Object>> & Field::safeGet<Object>() &;
template NearestFieldType<std::decay_t<Tuple>> & Field::safeGet<Tuple>() &;
template NearestFieldType<std::decay_t<CustomType>> & Field::safeGet<CustomType>() &;
template NearestFieldType<std::decay_t<NumberLiteral>> & Field::safeGet<NumberLiteral>() &;
/// `unsigned long` is not covered by the list above where it is a type of its own.
#if defined(LONG_IS_A_DISTINCT_TYPE)
template NearestFieldType<std::decay_t<unsigned long>> & Field::safeGet<unsigned long>() &;
#endif
}
