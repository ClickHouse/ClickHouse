#include <Storages/MergeTree/SimpleReplicated/SimpleReplicatedPartEntry.h>

#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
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

String SimpleReplicatedPartEntry::toString(bool with_replicas) const
{
    WriteBufferFromOwnString out;

    out << "format version: 1\n"
        << "type: " << typeToString(type) << "\n"
        << "create time: " << static_cast<UInt64>(create_time) << "\n"
        << "oldest rows time: " << static_cast<UInt64>(oldest_rows_time) << "\n"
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

    out << "rows: " << rows << "\n"
        << "bytes on disk: " << bytes_on_disk << "\n"
        << "bytes uncompressed: " << bytes_uncompressed << "\n";

    out << "part header: " << part_header << "\n";

    out << "replicas: ";
    writeStrings(out, with_replicas ? replicas : Strings{});

    out << "replicas with sources: ";
    writeStrings(out, replicas_with_sources);

    out << "replicas with some sources: " << replicas_with_some_sources.size() << "\n";
    for (const auto & elem : replicas_with_some_sources)
    {
        out << "replica: " << escape << elem.replica << "\n";
        out << "parts: ";
        writeStrings(out, elem.parts);
        out << "rows missing since: " << static_cast<UInt64>(elem.rows_missing_since) << "\n";
    }

    out << "source part replicas: " << source_part_replicas.size() << "\n";
    for (const auto & replicas_of_source_part : source_part_replicas)
        writeStrings(out, replicas_of_source_part);

    /// It is written only when it is needed: most entries do not have it.
    if (!source_part_digests.empty())
    {
        out << "source part digests: ";
        writeStrings(out, source_part_digests);
    }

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

    UInt64 oldest_rows_time = 0;
    in >> "oldest rows time: " >> oldest_rows_time >> "\n";
    res.oldest_rows_time = static_cast<time_t>(oldest_rows_time);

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

    in >> "rows: " >> res.rows >> "\n";
    in >> "bytes on disk: " >> res.bytes_on_disk >> "\n";
    in >> "bytes uncompressed: " >> res.bytes_uncompressed >> "\n";

    in >> "part header: " >> res.part_header >> "\n";

    in >> "replicas: ";
    res.replicas = readStrings(in);

    in >> "replicas with sources: ";
    res.replicas_with_sources = readStrings(in);

    size_t num_replicas_with_some_sources = 0;
    in >> "replicas with some sources: " >> num_replicas_with_some_sources >> "\n";
    for (size_t i = 0; i < num_replicas_with_some_sources; ++i)
    {
        ReplicaWithSomeSources replica_with_some_sources;
        in >> "replica: " >> escape >> replica_with_some_sources.replica >> "\n";
        in >> "parts: ";
        replica_with_some_sources.parts = readStrings(in);

        UInt64 rows_missing_since = 0;
        in >> "rows missing since: " >> rows_missing_since >> "\n";
        replica_with_some_sources.rows_missing_since = static_cast<time_t>(rows_missing_since);

        res.replicas_with_some_sources.push_back(std::move(replica_with_some_sources));
    }

    size_t num_source_part_replicas = 0;
    in >> "source part replicas: " >> num_source_part_replicas >> "\n";
    res.source_part_replicas.reserve(num_source_part_replicas);
    for (size_t i = 0; i < num_source_part_replicas; ++i)
        res.source_part_replicas.push_back(readStrings(in));

    if (!in.eof())
    {
        in >> "source part digests: ";
        res.source_part_digests = readStrings(in);
    }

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
    std::erase_if(replicas_with_some_sources, [&](const ReplicaWithSomeSources & elem) { return elem.replica == replica; });
}

static void addReplicaIfNotExists(Strings & replicas, const String & replica)
{
    if (std::ranges::find(replicas, replica) == replicas.end())
        replicas.push_back(replica);
}

Strings SimpleReplicatedPartEntry::getReplicasWithData() const
{
    Strings res = replicas;
    for (const auto & replica : replicas_with_sources)
        addReplicaIfNotExists(res, replica);
    return res;
}

Strings SimpleReplicatedPartEntry::getReplicasWithDataOfPart(const MergeTreePartInfo & info, MergeTreeDataFormatVersion format_version) const
{
    Strings res = getReplicasWithData();
    for (const auto & elem : replicas_with_some_sources)
    {
        bool has_part = std::ranges::any_of(elem.parts, [&](const String & part_name)
        {
            return MergeTreePartInfo::fromPartName(part_name, format_version).contains(info);
        });

        if (has_part)
            addReplicaIfNotExists(res, elem.replica);
    }
    return res;
}

Strings SimpleReplicatedPartEntry::getReplicasWithSomeData() const
{
    Strings res = getReplicasWithData();
    for (const auto & elem : replicas_with_some_sources)
        addReplicaIfNotExists(res, elem.replica);
    return res;
}

time_t SimpleReplicatedPartEntry::getRowsMissingSince(const String & replica) const
{
    if (hasReplica(replica) || std::ranges::find(replicas_with_sources, replica) != replicas_with_sources.end())
        return create_time;

    for (const auto & elem : replicas_with_some_sources)
        if (elem.replica == replica && elem.rows_missing_since)
            return elem.rows_missing_since;

    return getOldestRowsTime();
}

bool SimpleReplicatedPartEntry::addReplicaWithSourcePart(
    const String & replica, const String & part_name, MergeTreeDataFormatVersion format_version)
{
    if (hasReplica(replica) || std::ranges::find(replicas_with_sources, replica) != replicas_with_sources.end())
        return false;

    auto it = std::ranges::find_if(replicas_with_some_sources, [&](const ReplicaWithSomeSources & elem) { return elem.replica == replica; });
    if (it == replicas_with_some_sources.end())
    {
        replicas_with_some_sources.push_back(ReplicaWithSomeSources{.replica = replica, .parts = {part_name}, .rows_missing_since = 0});
        return true;
    }

    const auto info = MergeTreePartInfo::fromPartName(part_name, format_version);

    bool is_known = std::ranges::any_of(it->parts, [&](const String & name)
    {
        return MergeTreePartInfo::fromPartName(name, format_version).contains(info);
    });

    if (is_known)
        return false;

    /// The parts inside the new part are not needed anymore.
    std::erase_if(it->parts, [&](const String & name) { return info.contains(MergeTreePartInfo::fromPartName(name, format_version)); });
    it->parts.push_back(part_name);
    return true;
}

bool SimpleReplicatedPartEntry::removeReplicaWithSourcePart(
    const String & replica, const String & part_name, MergeTreeDataFormatVersion format_version)
{
    /// A replica that has the part itself has all its rows.
    if (hasReplica(replica))
        return false;

    const auto info = MergeTreePartInfo::fromPartName(part_name, format_version);

    auto contains_part = [&](const String & name)
    {
        return MergeTreePartInfo::fromPartName(name, format_version).contains(info);
    };

    if (auto it = std::ranges::find(replicas_with_sources, replica); it != replicas_with_sources.end())
    {
        replicas_with_sources.erase(it);

        /// The replica has the other source parts. The source part that contains the part is not kept:
        /// the parts that it was made of are not known anymore.
        ReplicaWithSomeSources replica_with_some_sources;
        replica_with_some_sources.replica = replica;
        for (const auto & source_part : source_parts)
            if (!contains_part(source_part))
                replica_with_some_sources.parts.push_back(source_part);

        if (!replica_with_some_sources.parts.empty())
            replicas_with_some_sources.push_back(std::move(replica_with_some_sources));

        return true;
    }

    auto it = std::ranges::find_if(replicas_with_some_sources, [&](const ReplicaWithSomeSources & elem) { return elem.replica == replica; });
    if (it == replicas_with_some_sources.end())
        return false;

    if (!std::erase_if(it->parts, contains_part))
        return false;

    if (it->parts.empty())
        replicas_with_some_sources.erase(it);

    return true;
}

Strings SimpleReplicatedPartEntry::getReplicasOfSourcePart(const String & source_part_name) const
{
    for (size_t i = 0; i < source_parts.size() && i < source_part_replicas.size(); ++i)
        if (source_parts[i] == source_part_name)
            return source_part_replicas[i];

    return {};
}

void SimpleReplicatedPartEntry::setSourcePartReplicas(const std::vector<SimpleReplicatedPartEntry> & source_entries)
{
    chassert(source_entries.size() == source_parts.size());

    source_part_replicas.clear();
    source_part_replicas.reserve(source_entries.size());
    for (const auto & source_entry : source_entries)
        source_part_replicas.push_back(source_entry.replicas);
}

void SimpleReplicatedPartEntry::setReplicasWithSources(const std::vector<SimpleReplicatedPartEntry> & source_entries)
{
    chassert(source_entries.size() == source_parts.size());

    replicas_with_sources.clear();
    replicas_with_some_sources.clear();

    auto update_min_time = [](time_t & min_time, time_t time)
    {
        if (time && (!min_time || time < min_time))
            min_time = time;
    };

    oldest_rows_time = 0;
    rows = 0;
    bytes_on_disk = 0;
    bytes_uncompressed = 0;
    for (const auto & source_entry : source_entries)
    {
        update_min_time(oldest_rows_time, source_entry.getOldestRowsTime());
        rows += source_entry.rows;
        bytes_on_disk += source_entry.bytes_on_disk;
        bytes_uncompressed += source_entry.bytes_uncompressed;
    }

    /// For every source part: the replicas that have all its rows.
    std::vector<Strings> replicas_with_data;
    replicas_with_data.reserve(source_entries.size());
    for (const auto & source_entry : source_entries)
        replicas_with_data.push_back(source_entry.getReplicasWithData());

    auto has_data = [&](size_t i, const String & replica)
    {
        return std::ranges::find(replicas_with_data[i], replica) != replicas_with_data[i].end();
    };

    /// The replicas that have some rows of the result, in the order of their first appearance.
    Strings candidates;
    for (const auto & source_entry : source_entries)
        for (const auto & replica : source_entry.getReplicasWithSomeData())
            addReplicaIfNotExists(candidates, replica);

    for (const auto & replica : candidates)
    {
        bool has_all_sources = true;
        for (size_t i = 0; i < source_entries.size(); ++i)
            has_all_sources = has_all_sources && has_data(i, replica);

        if (has_all_sources)
        {
            replicas_with_sources.push_back(replica);
            continue;
        }

        /// The source parts that the replica has as a whole, and the parts inside the other source parts that it has.
        ReplicaWithSomeSources replica_with_some_sources;
        replica_with_some_sources.replica = replica;
        for (size_t i = 0; i < source_entries.size(); ++i)
        {
            if (has_data(i, replica))
            {
                replica_with_some_sources.parts.push_back(source_parts[i]);
                continue;
            }

            update_min_time(replica_with_some_sources.rows_missing_since, source_entries[i].getRowsMissingSince(replica));

            for (const auto & elem : source_entries[i].replicas_with_some_sources)
                if (elem.replica == replica)
                    replica_with_some_sources.parts.insert(replica_with_some_sources.parts.end(), elem.parts.begin(), elem.parts.end());
        }

        if (!replica_with_some_sources.parts.empty())
            replicas_with_some_sources.push_back(std::move(replica_with_some_sources));
    }
}

}
