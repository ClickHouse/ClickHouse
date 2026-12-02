#include <Storages/MergeTree/SimpleReplicated/SimpleReplicatedPartEntry.h>

#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Common/Exception.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_FORMAT_VERSION;
    extern const int INCORRECT_DATA;
}

namespace
{

void writeStrings(WriteBuffer & out, const Strings & strings)
{
    out << strings.size() << "\n";
    for (const auto & str : strings)
    {
        writeEscapedString(str, out);
        out << "\n";
    }
}

Strings readStrings(ReadBuffer & in)
{
    size_t count = 0;
    in >> count >> "\n";

    Strings res;
    res.reserve(count);
    for (size_t i = 0; i < count; ++i)
    {
        String str;
        readEscapedString(str, in);
        in >> "\n";
        res.push_back(std::move(str));
    }
    return res;
}

}

const char * SimpleReplicatedPartEntry::typeToString(Type type)
{
    switch (type)
    {
        case Type::Insert: return "insert";
        case Type::Merge: return "merge";
        case Type::Mutate: return "mutate";
        case Type::Drop: return "drop";
    }
}

String SimpleReplicatedPartEntry::toString() const
{
    WriteBufferFromOwnString out;

    out << "format version: 1\n"
        << "type: " << typeToString(type) << "\n"
        << "create time: " << static_cast<UInt64>(create_time) << "\n"
        << "creator: " << escape << creator << "\n";

    out << "source parts: ";
    writeStrings(out, source_parts);

    out << "merge type: " << static_cast<UInt64>(merge_type) << "\n"
        << "deduplicate: " << deduplicate << "\n"
        << "deduplicate by columns: ";
    writeStrings(out, deduplicate_by_columns);
    out << "cleanup: " << cleanup << "\n"
        << "part type: " << part_type << "\n"
        << "storage type: " << storage_type << "\n"
        << "mutations version: " << mutations_version << "\n"
        << "detach: " << detach << "\n";

    out << "block ids: ";
    writeStrings(out, block_ids);

    out << "part header: " << part_header << "\n";

    out << "replicas: ";
    writeStrings(out, replicas);

    out << "replicas with sources: ";
    writeStrings(out, replicas_with_sources);

    return out.str();
}

SimpleReplicatedPartEntry SimpleReplicatedPartEntry::parse(const String & str)
{
    SimpleReplicatedPartEntry res;
    ReadBufferFromString in(str);

    UInt64 format_version = 0;
    in >> "format version: " >> format_version >> "\n";
    if (format_version != 1)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unknown format version {} of an entry of a part of a SimpleReplicatedMergeTree table", format_version);

    String type_str;
    in >> "type: " >> type_str >> "\n";
    if (type_str == "insert")
        res.type = Type::Insert;
    else if (type_str == "merge")
        res.type = Type::Merge;
    else if (type_str == "mutate")
        res.type = Type::Mutate;
    else if (type_str == "drop")
        res.type = Type::Drop;
    else
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown type '{}' of an entry of a part of a SimpleReplicatedMergeTree table", type_str);

    UInt64 create_time = 0;
    in >> "create time: " >> create_time >> "\n";
    res.create_time = static_cast<time_t>(create_time);

    in >> "creator: " >> escape >> res.creator >> "\n";

    in >> "source parts: ";
    res.source_parts = readStrings(in);

    UInt64 merge_type = 0;
    in >> "merge type: " >> merge_type >> "\n";
    res.merge_type = checkAndGetMergeType(static_cast<std::underlying_type_t<MergeType>>(merge_type));

    in >> "deduplicate: " >> res.deduplicate >> "\n";
    in >> "deduplicate by columns: ";
    res.deduplicate_by_columns = readStrings(in);
    in >> "cleanup: " >> res.cleanup >> "\n";
    in >> "part type: " >> res.part_type >> "\n";
    in >> "storage type: " >> res.storage_type >> "\n";
    in >> "mutations version: " >> res.mutations_version >> "\n";
    in >> "detach: " >> res.detach >> "\n";

    in >> "block ids: ";
    res.block_ids = readStrings(in);

    in >> "part header: " >> res.part_header >> "\n";

    in >> "replicas: ";
    res.replicas = readStrings(in);

    in >> "replicas with sources: ";
    res.replicas_with_sources = readStrings(in);

    assertEOF(in);
    return res;
}

bool SimpleReplicatedPartEntry::hasReplica(const String & replica) const
{
    return std::ranges::find(replicas, replica) != replicas.end();
}

void SimpleReplicatedPartEntry::addReplica(const String & replica)
{
    if (!hasReplica(replica))
        replicas.push_back(replica);
}

void SimpleReplicatedPartEntry::removeReplica(const String & replica)
{
    std::erase(replicas, replica);
    /// The replica has lost the part or could not use it: do not count on its source parts as well.
    std::erase(replicas_with_sources, replica);
}

Strings SimpleReplicatedPartEntry::getReplicasWithData() const
{
    Strings res = replicas;
    for (const auto & replica : replicas_with_sources)
        if (std::ranges::find(res, replica) == res.end())
            res.push_back(replica);
    return res;
}

}
