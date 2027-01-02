#pragma once

#include <config.h>

#include <Core/Field.h>
#include <Columns/ColumnString.h>

#if USE_PARQUET

#include <Common/HashTable/HashSet.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/Formats/Impl/Parquet/ThriftUtil.h>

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

/// The INT32/INT64 value that `parquetTryHashField` hashes for `field`; nullopt if it does not hash an integer.
std::optional<Int64> parquetTryGetInteger(const Field & field, const Parquet::parq::SchemaElement & schema_element);

using ParquetIntegers = HashSet<Int64, HashCRC32<Int64>>;

/// Hashes, each once, of those of the `integers` that are among the values of an array of the native integer `type`.
/// `parquetTryHashColumn` returns the same hashes for these values of a column of this type.
VectorWithMemoryTracking<uint64_t> parquetHashIntegersFoundIn(
    std::span<const char> values, const IDataType & type, const Parquet::parq::SchemaElement & schema_element, const ParquetIntegers & integers);

/// Identifies everything besides the values that the two functions above read from `schema_element`.
String parquetHashKind(const Parquet::parq::SchemaElement & schema_element);

}

#endif
