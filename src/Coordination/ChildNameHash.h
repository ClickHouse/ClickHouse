#pragma once

#include <base/StringViewHash.h>

#include <cstddef>
#include <string_view>
#include <type_traits>

namespace DB
{

/// Hash of a child name for the children sets of Keeper nodes.
/// `CRC32Hash` returns only 32 bits for names shorter than 8 bytes, but abseil takes the control byte
/// from the top 7 bits. Copy the lower half to the upper half, as `CRC32Hash` does for longer names.
struct ChildNameHash
{
    size_t operator()(std::string_view name) const
    {
        size_t hash = StringViewHash{}(name);
        if constexpr (std::is_base_of_v<CRC32Hash, StringViewHash>)
        {
            if (name.size() < 8)
                hash |= hash << 32;
        }
        return hash;
    }
};

}
