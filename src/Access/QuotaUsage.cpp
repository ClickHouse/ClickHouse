#include <Access/QuotaUsage.h>
#include <algorithm>


namespace DB
{
QuotaUsage::QuotaUsage() : quota_id(UUID(UInt128(0)))
{
}


QuotaUsage::Interval::Interval()
{
    std::ranges::fill(used, 0);
}
}
