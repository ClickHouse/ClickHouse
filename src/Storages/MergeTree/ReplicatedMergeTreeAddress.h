#pragma once
#include <base/types.h>

namespace DB
{

class ReadBuffer;
class WriteBuffer;

}


namespace DB
{

/// Lets you know where to send requests to get to the replica.

struct ReplicatedMergeTreeAddress
{
    String host;
    UInt16 replication_port{};
    UInt16 queries_port{};
    String database;
    String table;
    String scheme;

    ReplicatedMergeTreeAddress() = default;
    explicit ReplicatedMergeTreeAddress(const String & str)
    {
        fromString(str);
    }

    void writeText(WriteBuffer & out) const;

    void readText(ReadBuffer & in);

    [[nodiscard]] String toString() const;

    void fromString(const String & str);
};

}
