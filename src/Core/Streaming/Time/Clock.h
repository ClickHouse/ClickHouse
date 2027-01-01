#pragma once

#include <base/defines.h>

namespace DB
{

class Field;
class IDataType;

/// The current processing time as a value of the time attribute type.
ALWAYS_INLINE Field getProcessingTime(const IDataType & time_attribute_type);

}
