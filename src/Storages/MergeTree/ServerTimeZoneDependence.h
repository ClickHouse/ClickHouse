#pragma once

#include <base/types.h>


class DateLUTImpl;

namespace DB
{

class ActionsDAG;
struct StorageInMemoryMetadata;

/** The data parts of a `MergeTree` table keep values that the table calculated: the partition of a part, the order
  * of its rows, its primary and secondary indices, its projections. A function that takes the time zone of the server,
  * such as `toYYYYMM(time)` or `toDate(time)` of a `DateTime` without a time zone, gives other values on a server with
  * another time zone, so a table of such a server cannot use what the part keeps, although both tables are defined
  * with the same text. This is what tells if it is the case, when a table gets the data parts of a table of another
  * server (`ALTER TABLE ... FETCH PARTITION ... FROM remote(...)`).
  */

/** Whether the values of an expression can depend on the time zone of the server. They do if the expression has
  * a function that converts between a moment and a calendar date or time and is not told a time zone, see the rules
  * in the definition. The answer is conservative: `true` for some expressions that do not depend on it.
  * A column of the type `DateTime` itself does not depend on it: it is a number of seconds since the epoch.
  */
[[nodiscard]] bool expressionDependsOnServerTimeZone(const ActionsDAG & actions);

/** What of a table with the definition `metadata`, besides the partition key, can depend on the time zone of the server:
  * "The sorting key", "The index `name`", "The projection `name`". An empty string if nothing does.
  * The partition key is not looked at: a data part can get a partition of another table anew.
  */
[[nodiscard]] String findWhatDependsOnServerTimeZone(const StorageInMemoryMetadata & metadata);

/** Whether the time zone with the name `other_name` is the time zone `mine` for every moment that a `DateTime` or
  * a `DateTime64` can have. Time zones with different names can be the same one: `UTC` and `Etc/UTC`.
  * A name that this server does not know is another time zone.
  */
[[nodiscard]] bool isSameTimeZone(const String & other_name, const DateLUTImpl & mine);

}
