#pragma once

#include <base/types.h>

#include <functional>
#include <string>
#include <unordered_map>

namespace DB
{

/// Settings of the `EXPLAIN WHATIF` query itself (the `SETTINGS` clause of the EXPLAIN)
struct WhatIfSettings
{
    bool empirical = true;
    /// row budget for projection estimates, 0 means no limit
    Int64 projection_scan_budget_rows = 10'000'000;
    /// row budget for index estimates, 0 means no limit
    Int64 index_scan_budget_rows = 10'000'000;

    constexpr static char name[] = "WHATIF";

    std::unordered_map<std::string, std::reference_wrapper<bool>> boolean_settings =
    {
        {"empirical", empirical}
    };

    std::unordered_map<std::string, std::reference_wrapper<Int64>> integer_settings =
    {
        {"projection_scan_budget_rows", projection_scan_budget_rows},
        {"index_scan_budget_rows", index_scan_budget_rows}
    };
};

}
