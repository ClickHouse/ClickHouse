#pragma once

#include <Core/NamesAndTypes.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/Elasticsearch/ElasticsearchFieldCatalog.h>
#include <Poco/JSON/Object.h>

namespace DB
{

/// The main rule for the filter that we push down into Elasticsearch: it must return a superset of the matching documents,
/// since ClickHouse applies the filter again on its side.
///
/// Elasticsearch applies the filter to the values in its index, and then returns the _source of the documents that it found.
/// ClickHouse reads the values from the _source, and they can differ from the values in the index. If a document can match
/// in ClickHouse but not in Elasticsearch, we would lose it. In such cases we do not push down the filter, or we make it wider.
/// Below are the rules that drive the decisions in the code.
///
/// Rules for atomic expressions:
/// - Missing value: if a field is not in the document, ClickHouse reads the default value, unless the type is `Nullable`.
///     Document: {}. Filter: `n::Int64 < 10`.
///     ClickHouse reads 0, so the document matches. The index has no value, so it does not match.
///     We do not push down the filter if the default value matches it.
/// - Unindexed value: a value can be in the document, but not in the index. The reason is a setting of the field
///     (`ignore_above`, `ignore_malformed`) or the value itself (`[]`).
///     Document: {"s": "long value"}, and `s` has `ignore_above: 5`. Filter: `s::String = 'long value'`.
///     ClickHouse reads the value, so the document matches. The index has no value, so it does not match.
///     We do not push down the filter, or we also ask for the documents where Elasticsearch ignored this field.
/// - Conversion: ClickHouse can change a value when it converts it to another type.
///     Document: {"s": 5.0}, and `s` is a `keyword`. Filter: `s::String = '5'`.
///     ClickHouse reads '5', so the document matches. The index has "5.0", so it does not match.
///     We do not push down the filter if the constant or the type shows that such a conversion is possible.
/// - Date precision: ClickHouse drops the fraction of a second if the type cannot store it.
///     Document: {"ts": "2026-01-01T10:00:00.700Z"}. Filter: `ts::DateTime64(0, 'UTC') = '2026-01-01 10:00:00'`.
///     ClickHouse reads 10:00:00, so the document matches. The index has 10:00:00.700, so an exact search does not find it.
///     We push down a wider range: from 09:59:59 to 10:00:01.
/// - Time zone: a date in the document can have no time zone. Elasticsearch reads it as UTC,
///     and ClickHouse can read it in the session time zone.
///     Document: {"ts": "2026-01-01T10:00:00"}. Filter: `ts < 05:00 UTC`. Session time zone: `Asia/Tokyo`.
///     ClickHouse reads 01:00 UTC, so the document matches. Elasticsearch reads 10:00 UTC, so it does not match.
///     We push down the filter only if ClickHouse also reads such dates as UTC.
/// - Date range: if a date does not fit into the type, ClickHouse gets a different date without an error.
///     Document: {"ts": "1900-01-01T00:00:00Z"}. Filter: `ts::DateTime('UTC') > '2030-01-01 00:00:00'`.
///     ClickHouse reads the year 2036, so the document matches. The index has the year 1900, so it does not match.
///     We push down such filters only for typed paths of the `JSON` column, for example `JSON(ts DateTime('UTC'))`.
///     There such a document can be lost. See also the setting `date_time_overflow_behavior`.
///
/// Rules for logical operators:
/// - `AND` can skip a child that is not translated: Elasticsearch returns more documents, and ClickHouse removes them.
/// - `OR` cannot skip a child: the documents that match only this child would be lost.
/// - `NOT` is moved to the atoms first: `NOT (n < 5)` becomes `n >= 5`.
Poco::JSON::Object::Ptr translateFilter(
    const ActionsDAG & filter_actions_dag, const ElasticsearchFieldCatalog & catalog, const NamesAndTypesList & requested_columns, const ContextPtr & context);

}
