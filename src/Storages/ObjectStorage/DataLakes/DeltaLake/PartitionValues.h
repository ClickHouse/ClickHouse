#pragma once

#include <Core/Field.h>
#include <Core/NamesAndTypes.h>
#include <DataTypes/IDataType.h>

#include <memory>
#include <optional>
#include <string_view>
#include <unordered_map>

namespace DB
{
class ActionsDAG;
}

namespace DeltaLake
{

/// The number of days since 1970-01-01 of a date in the form `YYYY-MM-DD` of the proleptic Gregorian calendar.
/// The transaction log can have dates outside of the range of the date types of ClickHouse (the years 0 to 9999):
/// they are not parsed.
std::optional<Int64> tryParseDate(std::string_view str);

/// The number of microseconds since 1970-01-01 00:00:00 UTC of a timestamp in the forms
/// `YYYY-MM-DD hh:mm:ss[.f]`, `YYYY-MM-DDThh:mm:ss[.f][Z|+hh:mm|-hh:mm]` or `YYYY-MM-DD`.
/// A timestamp without a time zone is in UTC. The digits of the fraction after the sixth one are dropped.
std::optional<Int64> tryParseTimestamp(std::string_view str);

/// Parses the value of a partition column from its form in the `partitionValues` of an action of the log
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#partition-value-serialization).
/// `type` is the type of the column, without `Nullable`. Returns the value as the constant of that type takes it.
/// An empty string is an empty string for a string or binary column and NULL (a `Field` of the type `Null`) for
/// a column of any other type, the same as in `delta-kernel-rs` (the cast of Spark), see
/// https://github.com/delta-io/delta-kernel-rs/pull/2859.
DB::Field parsePartitionValue(std::string_view value, const DB::DataTypePtr & type);

/// The constant columns of a data file: the values of its partition columns and, for the change data feed,
/// the values of the columns of the feed. A NULL is a `Field` of the type `Null`.
using ConstantColumns = std::unordered_map<std::string, DB::Field>;

/// The transform from the columns read from a data file to the columns of `schema`: the columns of
/// `schema` in `constants` are constants, and the other ones are the columns of the file.
/// A constant has the type of its column, and a NULL is `Nullable` even if its column is not.
std::shared_ptr<DB::ActionsDAG> makeFileTransform(const DB::NamesAndTypesList & schema, const ConstantColumns & constants);

}
