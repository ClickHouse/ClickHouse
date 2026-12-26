#pragma once

#include <cstdint>
#include <string>

#include <mysqlxx/Protocol.h>


namespace mysqlxx
{

using UInt64 = uint64_t;
using Int64 = int64_t;
using UInt32 = uint32_t;
using Int32 = int32_t;

/// A column of a result set.
struct Field
{
    std::string name;
    FieldType type = FieldType::Null;
    /// A combination of `FieldFlag`.
    uint16_t flags = 0;
    /// The identifier of the collation.
    uint16_t charset = 0;
    /// The maximum length of a value.
    uint32_t length = 0;
    /// The number of digits after the decimal point.
    uint8_t decimals = 0;
};

}
