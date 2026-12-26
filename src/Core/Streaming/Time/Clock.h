#pragma once

#include <base/defines.h>

namespace DB
{

class Field;
class IDataType;

/// The system clock as a value of the time attribute type.
ALWAYS_INLINE Field getSystemTime(const IDataType & time_attribute_type);

}
