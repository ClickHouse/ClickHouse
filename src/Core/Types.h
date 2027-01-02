#pragma once

#include <Core/TypeId.h>
#include <cstdint>
#include <string>
#include <vector>
#include <unordered_set>
#include <base/strong_typedef.h>
#include <base/Decimal.h>
#include <base/defines.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <base/UUID.h>
#include <base/IPv4andIPv6.h>
#include <base/MacAddress.h>


namespace DB
{

/// Data types for representing elementary values from a database in RAM.

/// Hold a null value for untyped calculation. It can also store infinities to handle nullable
/// comparison which is used for nullable KeyCondition.
struct Null
{
    enum class Value : int8_t
    {
        NegativeInfinity = -1,
        Null = 0,
        PositiveInfinity = 1,
    };

    Value value{Value::Null};

    [[nodiscard]] bool isNull() const { return value == Value::Null; }
    [[nodiscard]] bool isPositiveInfinity() const { return value == Value::PositiveInfinity; }
    [[nodiscard]] bool isNegativeInfinity() const { return value == Value::NegativeInfinity; }

    auto operator<=>(const Null & other) const
    {
        return static_cast<int>(value) <=> static_cast<int>(other.value);
    }

    bool operator==(const Null &) const = default;
};

using UInt128 = ::UInt128;
using UInt256 = ::UInt256;
using UInt512 = ::UInt512;
using Int128 = ::Int128;
using Int256 = ::Int256;
using Int512 = ::Int512;

/// Not a data type in database, defined just for convenience.
using Strings = std::vector<String>;
using TypeIndexesSet = UnorderedSetWithMemoryTracking<TypeIndex>;
}
