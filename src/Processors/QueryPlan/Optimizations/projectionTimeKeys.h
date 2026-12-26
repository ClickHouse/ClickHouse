#pragma once

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context_fwd.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>

namespace DB
{

/// Functions of time that are computed from a key of an aggregate projection instead of the source column.
///
/// A projection keyed by a `DateTime` column `t` rounded to a unit of time, such as `toStartOfMinute(t)`, `toStartOfHour(t)`,
/// `toDate(t)` or `toStartOfMonth(t)`, has one group per unit. A query can ask for a function that has one value over every
/// such group: the same unit in another form, as `CAST(t AS Date)` for the key `toStartOfDay(t)`, or a larger unit, as
/// `toStartOfHour(t)` for the key `toStartOfMinute(t)` and `toYear(t)` for the key `toStartOfMonth(t)`. The value of such
/// a function on the key is its value on `t`, so the projection can serve the query: its groups are merged further.
///
/// Whether a key computes a function depends on the time zones and on how each of the two rounds the time, so it is not
/// taken from a table of pairs: both are evaluated, when the query is planned, on the moments that decide it. The functions
/// and the keys are of two kinds, and nothing is assumed about them beyond the kind:
///
/// - A function of a day has one value over a calendar day in its time zone: `toDate`, `toStartOfWeek`, `toStartOfMonth`,
///   `toYear`. Such a function is computed from a key that is a function of a day in the same time zone and returns a date or
///   a time, if the two agree on one moment of every day that a `DateTime` can hold. It tells `toYear(t)`, which the key
///   `toStartOfMonth(t)` computes, from `toStartOfWeek(t)`, which it does not, and it accounts for the days at the ends of
///   the range, which the functions saturate in different ways. A key that is the day itself, such as `toStartOfDay(t)` or
///   `toDate(t)`, has a group per day, so only the first day, which is the day of the zero moment, has to be compared: in
///   a time zone east of UTC `toStartOfDay` of the zero moment is the start of 1970-01-02, and `toDate` cannot be computed
///   from it.
///
/// - A function of a part of a day has one value over a part of a day that is a whole number of seconds long:
///   `toStartOfMinute`, `toStartOfFifteenMinutes`, `toStartOfHour`, `toStartOfInterval(t, INTERVAL 10 MINUTE)`, `toHour`.
///   A key that returns the first moment of its part is not after `t` and, as it is checked, does not decrease when `t`
///   grows. So the key of `t` is not before the last start of a part of the key, and a function has the same value for
///   the key and for `t` if every moment where the function changes its value starts a part of the key.
///
///   For a function of a day, these moments are the midnights of its time zone, and every one of them is checked.
///   The key `toStartOfHour(t)` of a `DateTime('UTC')` computes `toDate(t, 'Europe/Berlin')` and does not compute
///   `toDate(t, 'Asia/Kolkata')`, whose days start at half past an hour of UTC, and the key `toStartOfTenMinutes(t)` does not
///   compute `toDate(t)` in `Asia/Kathmandu`, whose offset from UTC is 5:45.
///
///   For a function of a part of a day, the part has to be a whole number of the parts of the key long, and every part of
///   the function has to start together with a part of the key. Each of the two counts its parts from 1970-01-01 00:00:00
///   UTC, from the midnight, or on the clock, which is moved when the offset of the time zone changes. So the parts of the
///   function start together with parts of the key between two moments where one of the two can start to count in another
///   way if one of them does: the last part before every such moment and the part of the moment itself are checked. These
///   moments are the offset changes and the midnights of both time zones. If 86400 seconds are a whole number of the parts,
///   only a midnight after a day of another length is such a moment. A function that returns the start of its part tells
///   where its parts start. A function that reads the clock, such as `toHour`, does not, so its parts are counted on the
///   clock of its time zone, and the function confirms them: it has another value before the start of a part.
///   `toHour(t)` is not computed from the key `toStartOfInterval(t, INTERVAL 20 MINUTE)` in `Pacific/Kiritimati`, where
///   a day in 1979 starts with the clock at half past midnight, as the functions see it, and an hour starts ten minutes
///   after a part of the key.
///
/// A comparison of `t` with a constant is one more function that has one value over the groups when the constant is a boundary
/// between them: `t >= '2024-03-01 10:00:00'` is `toStartOfHour(t) >= '2024-03-01 10:00:00'`. Such comparisons are what
/// a query has in the filter for a range of time, and what the setting `optimize_time_filter_with_preimage` turns
/// `toYear(t) = 2024` into. A key that does not decrease when `t` grows, which every rounding is, computes the comparison
/// if it changes its value exactly at the constant, and it is checked on the two moments around the constant. Here the key
/// can also be a number, such as `toYear(t)` or `toYYYYMM(t)`.
///
/// A function says whether it decreases, but not about every moment, so a key is checked where it could decrease.
/// A function of a day can have no value for the day before 1970-01-01, which is the day of the zero moment to the west of
/// UTC: `toRelativeDayNum` returns 65535 for it. A function that returns the start of a part of a day can follow the clock:
/// `toStartOfInterval(t, INTERVAL 2 HOUR)` in `Antarctica/Troll`, where the clock is moved back by two hours, returns for
/// the hours that repeat the start of a part that was over before.
struct FunctionsOfTimeFromKeys
{
    /// Other keys read alongside a substitution must also be independent of the settings of the `INSERT`.
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> stable_keys;
    /// Holds the nodes that compute the functions from the keys.
    ActionsDAG dag;
    /// A function of the query -> the node of `dag` that has the same value.
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> substitutions;
    /// An input of `dag` -> the key of the projection that it reads.
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> inputs;
};

/// `matches` maps the nodes of `query_dag` to the nodes of the projection, and `keys` are the keys of the projection under the
/// names of the columns of its parts. The functions are built in `context`, which is the context of the query.
FunctionsOfTimeFromKeys computeFunctionsOfTimeFromKeys(
    const ActionsDAG & query_dag,
    const MatchedTrees::Matches & matches,
    const ActionsDAG::NodeRawConstPtrs & keys,
    const ContextPtr & context);

}
