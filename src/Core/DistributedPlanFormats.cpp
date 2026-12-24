#include <Core/DistributedPlanFormats.h>

#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

UInt64 resolveDistributedPlanFormatsVersion(UInt64 setting_value)
{
    if (setting_value == 0)
        return DBMS_DISTRIBUTED_PLAN_FORMATS_VERSION;
    getDistributedPlanFormats(setting_value);
    return setting_value;
}

DistributedPlanFormats getDistributedPlanFormats(UInt64 version)
{
    if (version == 0 || version > DBMS_DISTRIBUTED_PLAN_FORMATS_VERSION)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Unknown version {} of the formats of a distributed query plan (`distributed_plan_formats_version`), "
            "this server knows versions 1 to {}",
            version, DBMS_DISTRIBUTED_PLAN_FORMATS_VERSION);
    return DISTRIBUTED_PLAN_FORMATS_BY_VERSION[version];
}

UInt64 distributedPlanFormatsVersionOfPlanVersion(UInt64 plan_version)
{
    /// Plan version 21 is release 26.11. Plan versions 22 and 23 are release 26.12, whose builds before the setting send none:
    /// 26.12 writes plan version 23 since the backport of the plan format (https://github.com/ClickHouse/ClickHouse/pull/141455),
    /// with the same formats as at plan version 22.
    if (plan_version <= 21)
        return 1;
    if (plan_version <= 23)
        return 2;
    throw Exception(ErrorCodes::LOGICAL_ERROR, "The initiator of a plan at version {} sent no `distributed_plan_formats_version`", plan_version);
}

}
