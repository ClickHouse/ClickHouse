#pragma once

#include <array>
#include <string_view>

#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

namespace DB::MySQLReplication
{

/// The origin of a transaction in the MySQL replication topology: the UUID of the server where it was committed and,
/// since MySQL 8.3, an optional tag.
struct GTIDSource
{
    /// In the order of the textual form.
    std::array<UInt8, 16> uuid{};
    /// Lower case, at most 32 characters.
    String tag;

    auto operator<=>(const GTIDSource &) const = default;

    [[nodiscard]] String toString() const;
};

/// Global transaction identifier of MySQL.
struct GTID
{
    GTIDSource source;
    UInt64 number = 0;

    bool operator==(const GTID &) const = default;

    [[nodiscard]] String toString() const;
};

/** A set of global transaction identifiers of MySQL, such as the value of `@@global.gtid_executed`:
  * for every source a list of intervals of transaction numbers.
  *
  * Transactions can be added in any order: a server commits them out of order when `binlog_order_commits` is off,
  * and a replica with several applier threads leaves gaps which are filled later. Adjacent intervals are merged,
  * so the size of the set is determined by the number of gaps, not by the number of transactions.
  */
class GTIDSet
{
public:
    /// [begin, end)
    struct Interval
    {
        UInt64 begin = 0;
        UInt64 end = 0;

        bool operator==(const Interval &) const = default;
    };

    using Intervals = VectorWithMemoryTracking<Interval>;

    /// Parses the textual form: `uuid:1-5:7,uuid:tag:1-3`. Whitespace around the separators is allowed
    /// (MySQL puts a line feed after every comma). Throws an exception if the text is not a set.
    static GTIDSet parse(std::string_view text);
    [[nodiscard]] String toString() const;

    /// The binary form which is used in the `COM_BINLOG_DUMP_GTID` command and in the `PREVIOUS_GTIDS` event.
    [[nodiscard]] String encode() const;
    static GTIDSet decode(std::string_view data);

    [[nodiscard]] bool empty() const { return intervals_by_source.empty(); }

    [[nodiscard]] bool contains(const GTID & gtid) const;
    /// Whether `other` is a subset of this set.
    [[nodiscard]] bool contains(const GTIDSet & other) const;

    void add(const GTID & gtid);
    void addInterval(const GTIDSource & source, UInt64 begin, UInt64 end);
    void add(const GTIDSet & other);

    void remove(const GTID & gtid);
    void subtract(const GTIDSet & other);

    /// The number of transactions in the set.
    [[nodiscard]] UInt64 size() const;

    [[nodiscard]] const MapWithMemoryTracking<GTIDSource, Intervals> & getIntervals() const { return intervals_by_source; }

    bool operator==(const GTIDSet &) const = default;

private:
    static void removeInterval(Intervals & intervals, UInt64 begin, UInt64 end);

    /// The intervals of a source are sorted, do not intersect and are not adjacent. There are no empty lists.
    MapWithMemoryTracking<GTIDSource, Intervals> intervals_by_source;
};

/// Parses and formats the UUID of a server in the form which MySQL uses (`3e11fa47-71ca-11e1-9e33-c80aa9429562`).
std::array<UInt8, 16> parseServerUUID(std::string_view text);
String formatServerUUID(const std::array<UInt8, 16> & uuid);

}
