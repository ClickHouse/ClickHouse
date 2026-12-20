#pragma once

#include <chrono>
#include <string_view>

namespace DB
{

/// A conservative offline age check, not an exact support-status lookup.
constexpr bool isOldOfficialRelease(
    unsigned major, unsigned minor, std::string_view version_describe, bool official_build, std::chrono::year_month_day today)
{
    if (!official_build || !today.ok() || major < 18 || major > 99 || minor < 1 || minor > 12)
        return false;

    unsigned min_age_months = 0;
    if (version_describe.ends_with("-lts"))
        min_age_months = 14; /// At least one full month beyond the one-year LTS support period.
    else if (version_describe.ends_with("-stable"))
        min_age_months = 6; /// Stable support depends on newer releases, so only say it may have ended.
    else
        return false;

    const int release_month = static_cast<int>(major) * 12 + static_cast<int>(minor);
    const int current_month = (static_cast<int>(today.year()) - 2000) * 12 + static_cast<unsigned>(today.month());
    return current_month - release_month >= static_cast<int>(min_age_months);
}

}
