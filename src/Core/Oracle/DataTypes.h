#pragma once

#include <base/types.h>

#include <span>

namespace DB::Oracle
{

/// An entry of the data type negotiation message: the client tells the server which types it understands
/// and in which representation it expects them.
struct NegotiatedDataType
{
    UInt16 data_type;
    UInt16 converted_data_type;
    UInt16 representation;
};

std::span<const NegotiatedDataType> getNegotiatedDataTypes();

}
