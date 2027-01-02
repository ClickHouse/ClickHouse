#pragma once

#include <Parsers/IAST_fwd.h>
#include <base/types.h>

#include <optional>


class DateLUTImpl;

namespace DB
{

class ColumnsDescription;
class NamesAndTypesList;
struct StorageInMemoryMetadata;

/** The data parts of a `MergeTree` table keep values that the table calculated: the partition of a part, the order
  * of its rows, its primary and secondary indices, its projections. A function that takes the time zone of the server,
  * such as `toYYYYMM(time)` of a `DateTime` without a time zone or `toUnixTimestamp(string)`, gives other values
  * on a server with another time zone, so a table of such a server cannot use what the part keeps, although both tables
  * are defined with the same text. This is what tells if it can be the case, when a table gets the data parts
  * of a table of another server (`ALTER TABLE ... FETCH PARTITION ... FROM remote(...)`).
  *
  * Nothing tells which functions take the time zone of the server: a function can take it for an argument of any type
  * (`fromUnixTimestamp(number, format)`), at the time when a constant expression is calculated, and inside a lambda.
  * So the answer is conservative, and it is made of the definition as it is written, not of the calculated expression:
  * every function can depend on the time zone, except
  * - the functions of a short list that do not look at a calendar whatever their arguments are (the hash functions
  *   and the functions that take a part of a composite value), and the aggregate functions of a short list;
  * - the functions of another short list (arithmetic, conversions to numbers, a few functions of strings) if nothing
  *   that they calculate with is a date or a time: `date + time_of_day` is a moment in the time zone of the server;
  * - a function of dates and times whose last argument is a constant that names a time zone:
  *   `toYYYYMM(time, 'America/New_York')`. These functions are a list as well: `concat(time, 'UTC')` is not one of them.
  * The arguments of these functions are looked at as well, and so is the expression of an `ALIAS` column
  * that the definition mentions. The values of a `DEFAULT` or a `MATERIALIZED` column are in the data parts,
  * except for a part that was written before the column was added: see `findMissingColumnDependentOnServerTimeZone`.
  */

/** What of `expression` can depend on the time zone of the server, if anything does, as a part of a message:
  * "the function `toDate`", "the conversion of the expression of the column `ts` to its type DateTime".
  * `columns` are the columns of the table: the expression can mention its `ALIAS` columns, and the values of such
  * a column are the values of its expression converted to the type of the column, which is not written in the expression.
  */
[[nodiscard]] std::optional<String> findDependenceOnServerTimeZone(const ASTPtr & expression, const ColumnsDescription & columns);

/** What of a table with the definition `metadata`, besides the partition key, can depend on the time zone of the server:
  * "The sorting key has the function `toDate`", also for a secondary index and a projection.
  * See `findDependenceOnServerTimeZone` for the second part.
  * An empty string if nothing does. The partition key is not looked at: a data part can get a partition
  * of another table anew.
  */
[[nodiscard]] String findWhatDependsOnServerTimeZone(const StorageInMemoryMetadata & metadata);

/// A column that a data part does not have, and what of its values can depend on the time zone of the server,
/// see `findDependenceOnServerTimeZone`.
struct MissingColumnDependentOnServerTimeZone
{
    String column;
    String dependence;
};

/** A data part that was written before a column was added does not have the column, and its values are calculated
  * from the `DEFAULT` or `MATERIALIZED` expression of the column when the part is read, while an index or a projection
  * of the part that was built later keeps the values that the other server calculated.
  * Returns such a column of `columns`, which is not among `part_columns`, if its expression or the conversion
  * of the expression to the type of the column can depend on the time zone of the server.
  */
[[nodiscard]] std::optional<MissingColumnDependentOnServerTimeZone>
findMissingColumnDependentOnServerTimeZone(const ColumnsDescription & columns, const NamesAndTypesList & part_columns);

/** Whether the time zone with the name `other_name` is the time zone `mine` for every moment that a `DateTime` or
  * a `DateTime64` can have. Time zones with different names can be the same one: `UTC` and `Etc/UTC`.
  * A name that this server does not know is another time zone.
  */
[[nodiscard]] bool isSameTimeZone(const String & other_name, const DateLUTImpl & mine);

}
