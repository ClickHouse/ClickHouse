#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterDefs.h>

#include <optional>


namespace DB::PrometheusQueryToSQL
{
struct ConverterContext;

/// The tags of the time series which a selector stores in the query context, if it doesn't store all of them.
struct StoredTags
{
    /// Whether the selector stores only `tags` or all tags except `tags`.
    bool keep = false;

    /// Sorted, without duplicates.
    Strings tags;

    /// Whether the stored tags are the tags of the result of the aggregation operator applied to the selector.
    /// Then multiple time series of the selector can have the same stored tags.
    bool for_aggregation = false;

    bool isStored(std::string_view tag_name) const;

    /// The argument `stored_tags_scope` of the table function `timeSeriesSelector`. Different sets of tags have different scopes,
    /// because an identifier can have only one set of tags in the query context.
    UInt64 getScope() const;
};

/// Returns the tags which the query uses from the time series of an instant or range selector, or nullopt if it can use any of them.
std::optional<StoredTags> getStoredTags(const Node * selector_node, const ConverterContext & context);

}
