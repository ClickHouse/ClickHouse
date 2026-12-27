#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterDefs.h>

#include <optional>


namespace DB::PrometheusQueryToSQL
{
struct ConverterContext;

struct StoredTags
{
    /// Whether the selector stores only `tags` or all tags except `tags`.
    bool keep = false;

    /// Sorted, without duplicates.
    Strings tags;

    /// Whether these are the tags of the result of an aggregation operator, so multiple time series can have the same ones.
    bool for_aggregation = false;

    bool isStored(std::string_view tag_name) const;

    /// Depends on the set of tags, because an identifier can have only one set of tags in the query context.
    UInt64 getScope() const;
};

/// Returns the tags which the query uses from the time series of an instant or range selector, or nullopt if it can use any of them.
std::optional<StoredTags> getStoredTags(const Node * selector_node, const ConverterContext & context);

}
