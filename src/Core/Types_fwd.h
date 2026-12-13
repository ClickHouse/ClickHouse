#pragma once

#include <cstdint>
#include <vector>
#include <unordered_set>
#include <base/strong_typedef.h>
#include <base/defines.h>
#include <base/types.h>
#include <base/Decimal_fwd.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

namespace wide
{

template <size_t Bits, typename Signed>
class integer;

}

using Int128 = wide::integer<128, signed>;
using UInt128 = wide::integer<128, unsigned>;
using Int256 = wide::integer<256, signed>;
using UInt256 = wide::integer<256, unsigned>;
using Int512 = wide::integer<512, signed>;
using UInt512 = wide::integer<512, unsigned>;
class BFloat16;

namespace DB
{

using UUID = StrongTypedef<UInt128, struct UUIDTag>;

struct IPv4;
struct IPv6;
struct MacAddress;

struct Null;

enum class TypeIndex : uint8_t;

/// Not a data type in database, defined just for convenience.
using Strings = std::vector<String>;
using TypeIndexesSet = UnorderedSetWithMemoryTracking<TypeIndex>;

}
