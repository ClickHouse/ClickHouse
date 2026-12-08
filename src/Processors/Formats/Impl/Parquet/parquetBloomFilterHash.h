#pragma once

#include <config.h>

#include <Columns/IColumn.h>

#if USE_PARQUET

#include <Common/VectorWithMemoryTracking.h>
#include <Processors/Formats/Impl/Parquet/ThriftUtil.h> // IWYU pragma: keep

namespace DB
{

class Field;

}


namespace DB
{

/// Hashes values the way Parquet bloom filters do: `XXH64` with seed 0 of the value represented as
/// the column's physical type. `schema_element` describes a primitive column.

/*
 * Try to hash a ClickHouse field, nullopt in case it can't be done
 * */
std::optional<uint64_t> parquetTryHashField(const Field & field, const Parquet::parq::SchemaElement & schema_element);


/*
 * Try to hash elements in a ClickHouse column; Will return std::nullopt in case one of them can't be hashed
 * */
std::optional<VectorWithMemoryTracking<uint64_t>> parquetTryHashColumn(const IColumn * data_column, const Parquet::parq::SchemaElement & schema_element);

/// Identifies everything besides the values that the two functions above read from `schema_element`.
String parquetHashKind(const Parquet::parq::SchemaElement & schema_element);

}

#endif
