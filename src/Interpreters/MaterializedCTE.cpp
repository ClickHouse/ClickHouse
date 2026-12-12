#include <Interpreters/MaterializedCTE.h>

#include <Common/thread_local_rng.h>
#include <Processors/QueryPlan/QueryPlan.h>

namespace DB
{

namespace
{

constexpr std::string_view TEMPORARY_TABLE_NAME_PREFIX = "_materialized_cte_";

}

MaterializedCTE::MaterializedCTE(const std::string & cte_name_)
    : cte_name(cte_name_)
    , temporary_table_name(fmt::format("{}{}_{}", TEMPORARY_TABLE_NAME_PREFIX, cte_name, thread_local_rng()))
{}

std::optional<std::string_view> MaterializedCTE::tryGetCTEName(std::string_view temporary_table_name_)
{
    if (!temporary_table_name_.starts_with(TEMPORARY_TABLE_NAME_PREFIX))
        return std::nullopt;
    const std::string_view name_and_number = temporary_table_name_.substr(TEMPORARY_TABLE_NAME_PREFIX.size());
    const size_t separator = name_and_number.rfind('_');
    if (separator == std::string_view::npos)
        return std::nullopt;
    return name_and_number.substr(0, separator);
}

MaterializedCTE::~MaterializedCTE() noexcept = default;

}
