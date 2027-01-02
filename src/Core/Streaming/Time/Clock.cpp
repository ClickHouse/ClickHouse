#include <Core/Streaming/Time/Clock.h>
#include <Core/Streaming/Time/TimeUnits.h>
#include <Core/Field.h>

#include <chrono>

namespace DB
{

Field getProcessingTime(const IDataType & time_attribute_type)
{
    const auto since_epoch = std::chrono::system_clock::now().time_since_epoch();
    return fromTimeUnits(since_epoch / getTimeUnit(time_attribute_type), time_attribute_type);
}

}
