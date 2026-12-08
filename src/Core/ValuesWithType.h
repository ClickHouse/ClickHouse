#pragma once


#include <Common/VectorWithMemoryTracking.h>
#include <Core/ValueWithType.h>


namespace DB
{

using ValuesWithType = VectorWithMemoryTracking<ValueWithType>;

}
