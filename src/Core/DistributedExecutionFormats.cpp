#include <Core/DistributedExecutionFormats.h>

#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

UInt64 resolveDistributedExecutionFormatsVersion(UInt64 setting_value)
{
    if (setting_value == 0)
        return DistributedExecutionFormatsVersion::max;
    getDistributedExecutionFormats(setting_value);
    return setting_value;
}

DistributedExecutionFormatsVersion getDistributedExecutionFormats(UInt64 version)
{
    const DistributedExecutionFormatsVersion formats(version);
    if (!formats.isSupported())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Unknown version {} of the formats of a distributed query plan (`distributed_execution_formats_version`), "
            "this server knows versions {} to {}",
            version, DistributedExecutionFormatsVersion::min, DistributedExecutionFormatsVersion::max);
    return formats;
}

UInt64 distributedExecutionFormatsVersionOfPlanVersion(UInt64 plan_version)
{
    /// Plan version 21 is release 26.11 and 22 is release 26.12. 23 is 26.12 with the backport of the plan format, and the 27.1 builds
    /// before plan version 24. Their builds before the setting send none.
    if (plan_version <= 21)
        return 1;
    if (plan_version <= 23)
        return 2;
    throw Exception(ErrorCodes::LOGICAL_ERROR, "The initiator of a plan at version {} sent no `distributed_execution_formats_version`", plan_version);
}

}
