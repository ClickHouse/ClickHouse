#include <Storages/KDB/KDBTable.h>

#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/filesystemHelpers.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>

#include <base/find_symbols.h>
#include <base/pathToString.h>

#include <algorithm>
#include <filesystem>

#include <sys/stat.h>


namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_STAT;
    extern const int DATABASE_ACCESS_DENIED;
    extern const int INCORRECT_DATA;
    extern const int NOT_IMPLEMENTED;
}

namespace KDB
{

namespace
{

constexpr auto columns_file_name = ".d";
constexpr auto segments_file_name = "par.txt";

struct Segment
{
    /// A directory of the local file system, or a URL.
    String path;
    FilesPtr files;
};
using Segments = VectorWithMemoryTracking<Segment>;

/// The directories of the segments of a segmented database, or the directory of the database itself.
Segments readSegments(const fs::path & root, const PathPolicy & policy, const RemoteFilesFactory & remote_files_factory)
{
    fs::path segments_file = root / segments_file_name;
    std::error_code ec;
    if (!fs::is_regular_file(segments_file, ec))
        return {{pathToString(root), getLocalFiles()}};

    String content;
    {
        ReadBufferFromFile in(pathToString(segments_file));
        readStringUntilEOF(content, in);
    }

    Segments res;
    /// The directories as the file system has them, whatever way they are written in the file.
    SetWithMemoryTracking<String> canonical_paths;
    /// The places of the segments in an object storage as the storage has them, whatever way their URLs are written.
    SetWithMemoryTracking<String> places_of_remote_segments;
    const char * pos = content.data();
    const char * end = pos + content.size();
    while (pos < end)
    {
        const char * line_end = find_first_symbols<'\n'>(pos, end);
        std::string_view line(pos, line_end - pos);
        pos = line_end < end ? line_end + 1 : end;

        while (!line.empty() && (line.back() == '\r' || line.back() == ' ' || line.back() == '\t' || line.back() == '/'))
            line.remove_suffix(1);
        if (line.empty())
            continue;

        /// A segment in an object storage, as kdb+ lists it: `s3://bucket/path`. The file can be written by anyone
        /// who can write to the directory, so what makes the place of the files checks if the query can read from there.
        if (isURL(line))
        {
            String url(line);
            if (!canonical_paths.insert(url).second)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "The file {} lists the segment {} more than once", pathToString(segments_file), url);
            FilesPtr files = remote_files_factory(url);
            /// Two URLs can tell one place: with another case of the scheme or of the host, with the endpoint
            /// that a scheme is mapped to, with a character of the path encoded.
            String place = files->getPlace();
            if (!place.empty() && !places_of_remote_segments.insert(place).second)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "The file {} lists the segment {} more than once: another line tells the same place of the object storage",
                    pathToString(segments_file), url);
            res.push_back({url, std::move(files)});
            continue;
        }

        fs::path segment = pathFromString(line);
        if (segment.is_relative())
            segment = root / segment;

        /// The file can be written by anyone who can write to the directory, so its lines are not trusted.
        policy.check(pathToString(segment));
        if (!fs::is_directory(segment, ec))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The file {} lists the segment {}, which is not a directory", pathToString(segments_file), pathToString(segment));

        /// The partitions of a segment that is listed twice would be found twice, and every row of their tables read twice.
        fs::path canonical = fs::canonical(segment, ec);
        if (ec)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The file {} lists the segment {}, and its path cannot be resolved: {}",
                pathToString(segments_file), pathToString(segment), ec.message());
        if (!canonical_paths.insert(pathToString(canonical)).second)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The file {} lists the segment {} more than once", pathToString(segments_file), pathToString(segment));

        res.push_back({pathToString(segment), getLocalFiles()});
    }

    if (res.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} does not list any segment", pathToString(segments_file));
    return res;
}

/// The value of a partition as kdb+ counts it.
Int64 getPartitionValueOfKDB(PartitionKind kind, Int64 value)
{
    switch (kind)
    {
        case PartitionKind::Date:
            return value - 10957;
        case PartitionKind::Month:
        {
            const auto & lut = DateLUT::instance("UTC");
            ExtendedDayNum day(static_cast<Int32>(value));
            return (static_cast<Int64>(lut.toYear(day)) - 2000) * 12 + lut.toMonth(day) - 1;
        }
        case PartitionKind::Year:
        case PartitionKind::Int:
            return value;
    }
}

struct TableOfObject
{
    const Object * names = nullptr;
    const Object * columns = nullptr;
};

TableOfObject getTableOfObject(const Object & object, const String & path)
{
    if (object.type != TypeCode::Table)
        throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} is not a table: it has {}", path, typeName(object.type));

    const Object & dict = object.items[0];
    TableOfObject res{&dict.items.front(), &dict.items.back()};
    if (res.names->type != TypeCode::Symbol || res.names->is_atom || res.columns->type != TypeCode::List
        || res.names->symbols.size() != res.columns->items.size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} has a table with an incorrect list of columns", path);
    return res;
}

}


void PathPolicy::check(const String & path) const
{
    if (!restricted)
        return;

    auto is_inside = [&](const String & directory)
    {
        std::error_code ec;
        return !directory.empty() && fileOrSymlinkPathStartsWithResolvingDotDot(path, directory, ec) && !ec;
    };

    /// The symbolic links of the path are not followed, so it is inside of the directory if it starts with one of the paths to it.
    if (!is_inside(user_files_path) && !is_inside(configured_user_files_path))
        throw Exception(ErrorCodes::DATABASE_ACCESS_DENIED, "The path {} is not inside of {}", path, user_files_path);
}

FilesPtr refuseSegmentInObjectStorage(const String & url)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "The kdb+ database has the segment {} in an object storage. Rows cannot be inserted into the tables of such a database: "
        "what is in an object storage is only read, as it is for kdb+", url);
}

bool hasTable(const TablePart & part)
{
    return part.files->isLocal() || part.files->isFile(joinPath(part.path, columns_file_name));
}

TableLocation locateTable(
    const String & path_,
    const String & table_name,
    const PathPolicy & policy,
    std::optional<PartitionKind> requested_partition_kind,
    const RemoteFilesFactory & remote_files_factory)
{
    String path_string = path_;
    while (path_string.size() > 1 && path_string.back() == '/')
        path_string.pop_back();
    if (path_string.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The path to a kdb+ table is empty");

    policy.check(path_string);
    fs::path path = pathFromString(path_string);
    std::error_code ec;

    TableLocation res;
    res.table_name = table_name;

    if (table_name.empty())
    {
        String file_name = pathToString(path.filename());
        if (file_name.empty() || file_name == "." || file_name == "..")
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The path {} does not end with the name of a kdb+ table", path_string);

        res.path = path_string;
        /// The directory where the table is is the directory of its database, as it is for the table that is told by the directory
        /// and the name: the lists of symbols are there. Nothing tells a database in a directory with the name of a partition
        /// from a partition: not the name, and not what the directory has (a database without symbols yet has nothing
        /// but the directories of its tables, and the lists of a segmented database are not next to its partitions).
        res.root = pathToString(path.parent_path());
        policy.check(res.root);

        auto status = fs::status(path, ec);
        if (fs::is_regular_file(status))
        {
            res.exists = true;
            res.form = TableForm::Flat;
        }
        else if (fs::is_directory(status))
        {
            /// Only a file is the list of the columns: a directory with this name is something else in the directory.
            if (fs::is_regular_file(path / columns_file_name, ec))
            {
                res.exists = true;
                res.form = TableForm::Splayed;
                res.parts.push_back({path_string, 0});
            }
            else if (!fs::is_empty(path))
            {
                /// A table can be created in an empty directory, but not in a directory with something else.
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The directory {} is not a splayed kdb+ table: it does not have the file .d. "
                    "To use a table of a partitioned database, specify the directory of the database and the name of the table",
                    path_string);
            }
        }
        else if (fs::exists(status))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} is neither a file nor a directory", path_string);
        return res;
    }

    if (!isSafeFileName(table_name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'{}' cannot be the name of a kdb+ table", table_name);

    res.root = path_string;
    fs::path direct_path = path / table_name;
    res.path = pathToString(direct_path);

    auto status = fs::status(direct_path, ec);
    if (fs::is_regular_file(status))
    {
        res.exists = true;
        res.form = TableForm::Flat;
        return res;
    }
    if (fs::is_directory(status) && fs::is_regular_file(direct_path / columns_file_name, ec))
    {
        res.exists = true;
        res.form = TableForm::Splayed;
        res.parts.push_back({res.path, 0});
        return res;
    }

    if (!fs::is_directory(path, ec))
        return res;

    Segments segments = readSegments(path, policy, remote_files_factory);
    for (const auto & segment : segments)
    {
        res.segments.push_back(segment.path);
        res.has_remote_segments |= !segment.files->isLocal();
    }

    /// kdb+ tells the kind of the partitions by the names of the directories.
    struct Candidate
    {
        /// The directory of the partition.
        String path;
        String name;
        FilesPtr files;
    };
    VectorWithMemoryTracking<Candidate> candidates;
    bool has_dates = false;
    bool has_months = false;
    bool has_numbers = false;
    bool all_numbers_are_years = true;

    for (const auto & segment : segments)
    {
        for (auto & name : segment.files->listDirectories(segment.path))
        {
            PartitionKind kind = PartitionKind::Int;
            Int64 value = 0;
            if (!tryParsePartitionName(name, kind, value))
                continue;

            has_dates |= kind == PartitionKind::Date;
            has_months |= kind == PartitionKind::Month;
            if (kind == PartitionKind::Year || kind == PartitionKind::Int)
            {
                has_numbers = true;
                all_numbers_are_years &= kind == PartitionKind::Year;
            }
            String partition_path = joinPath(segment.path, name);
            candidates.push_back({std::move(partition_path), std::move(name), segment.files});
        }
    }

    if (candidates.empty())
        return res;

    res.database_partition_kind = has_dates ? PartitionKind::Date
        : has_months ? PartitionKind::Month
        : (has_numbers && all_numbers_are_years) ? PartitionKind::Year
        : PartitionKind::Int;
    /// A name of digits is a number, and a name of four digits is a year as well, so the names do not tell one from the other
    /// for sure. What the query tells decides: otherwise a table with the partitions `1000` and `1001` could not be used
    /// after it is created by number, and a partition `5` of another table would turn the years of a table into numbers.
    /// A table that is partitioned by year has only the directories with the names of four digits.
    bool names_are_numbers = !has_dates && !has_months;
    if (names_are_numbers && (requested_partition_kind == PartitionKind::Year || requested_partition_kind == PartitionKind::Int))
        res.database_partition_kind = requested_partition_kind;
    res.partition_kind = *res.database_partition_kind;

    for (const auto & candidate : candidates)
    {
        Int64 value = 0;
        if (!tryParsePartitionNameOfKind(candidate.name, res.partition_kind, value))
            continue;
        /// The file with the names of the columns is written last: a directory without it is a table that is being written
        /// for the first time, or what is left of one. In an object storage this is a request for every partition,
        /// so it is asked when a partition is read: see `hasTable`.
        String table_path = joinPath(candidate.path, table_name);
        if (!candidate.files->isLocal() || candidate.files->isFile(joinPath(table_path, columns_file_name)))
            res.parts.push_back({std::move(table_path), value, candidate.files});
    }

    std::sort(res.parts.begin(), res.parts.end(), [](const TablePart & lhs, const TablePart & rhs)
    {
        return std::tie(lhs.partition_value, lhs.path) < std::tie(rhs.partition_value, rhs.path);
    });

    /// The latest partition of the table tells its columns, so the table has to be there.
    while (!res.parts.empty() && !hasTable(res.parts.back()))
        res.parts.pop_back();

    if (res.parts.empty())
        return res;

    /// A partition can be in several segments, and its rows are the rows of all of them. But a directory that two paths lead to
    /// (a symbolic link in a segment to a partition of another one) would be read twice, like a segment that is listed twice.
    /// So the directories of one partition are told apart as the file system tells them: by the device and the inode.
    for (size_t begin = 0; begin < res.parts.size();)
    {
        size_t end = begin + 1;
        while (end < res.parts.size() && res.parts[end].partition_value == res.parts[begin].partition_value)
            ++end;

        if (end - begin > 1)
        {
            MapWithMemoryTracking<std::pair<UInt64, UInt64>, size_t> directories;
            for (size_t i = begin; i < end; ++i)
            {
                /// The directories of an object storage are told apart by their URLs, and a segment is not listed twice.
                if (!res.parts[i].files->isLocal())
                    continue;
                const String & part_path = res.parts[i].path;
                struct stat directory{};
                if (0 != stat(part_path.c_str(), &directory))
                    ErrnoException::throwFromPath(ErrorCodes::CANNOT_STAT, part_path, "Cannot execute stat for the directory {}", part_path);

                auto [it, inserted] = directories.emplace(std::pair<UInt64, UInt64>(directory.st_dev, directory.st_ino), i);
                if (!inserted)
                    throw Exception(ErrorCodes::INCORRECT_DATA,
                        "The directories {} and {} of the kdb+ table {} are one directory, so its rows would be read twice",
                        res.parts[it->second].path, part_path, table_name);
            }
        }
        begin = end;
    }

    res.exists = true;
    res.form = TableForm::Partitioned;
    return res;
}

String getPathForNewPartition(const TableLocation & location, Int64 partition_value)
{
    const Strings & segments = location.segments;
    String partition_name = formatPartitionName(location.partition_kind, partition_value);

    fs::path segment = pathFromString(location.root);
    if (!segments.empty())
    {
        Int64 value = getPartitionValueOfKDB(location.partition_kind, partition_value);
        Int64 count = static_cast<Int64>(segments.size());
        segment = pathFromString(segments[((value % count) + count) % count]);
    }
    return pathToString(segment / partition_name / location.table_name);
}

Names readColumnNames(const IFiles & files, const String & table_path, const String & column_of_partitions)
{
    String path = joinPath(table_path, columns_file_name);
    Strings names = readSymbolsFile(files, path);
    /// A table has columns: a list without names is not a table without columns, it is a file that is not written yet.
    if (names.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} lists no columns", path);

    SetWithMemoryTracking<String> unique_names;
    for (const auto & name : names)
    {
        /// The names are the names of files, and they come from a file.
        if (!isSafeFileName(name))
            throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} lists a column with an incorrect name", path);
        if (!unique_names.insert(name).second)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} lists the column {} twice", path, name);
    }

    if (!column_of_partitions.empty())
    {
        std::erase(names, column_of_partitions);
        if (names.empty())
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The file {} lists no columns besides `{}`, which is the column of the partitions and not a column of the table",
                path, column_of_partitions);
    }
    return names;
}

void prefetchColumnFiles(const IFiles & files, const String & table_path, const Names & columns, const Names & columns_with_rows)
{
    if (files.isLocal())
        return;

    auto get_paths = [&](const Names & names)
    {
        Strings paths;
        paths.reserve(names.size() * 3);
        for (const auto & name : names)
        {
            String path = joinPath(table_path, name);
            /// The files that go together with the file of a column of lists.
            paths.push_back(path + "#");
            paths.push_back(path + "##");
            paths.push_back(std::move(path));
        }
        return paths;
    };
    files.prefetch(get_paths(columns), get_paths(columns_with_rows));
}

TableColumns readSplayedTableColumns(
    const FilesPtr & files, const String & table_path, const String & root, SymbolDomainCache & domains, const String & column_of_partitions,
    const Names * only)
{
    TableColumns res;
    Names names = readColumnNames(*files, table_path, column_of_partitions);
    if (only)
        std::erase_if(names, [&](const String & name) { return std::ranges::find(*only, name) == only->end(); });
    prefetchColumnFiles(*files, table_path, names, {});
    for (const auto & name : names)
    {
        ColumnReader reader(files, joinPath(table_path, name), root, domains, {});
        res.push_back({name, reader.getKind(), reader.isKindTold()});
    }
    return res;
}

UInt64 countSplayedTableRows(const IFiles & files, const String & table_path, const String & column_of_partitions)
{
    Names names = readColumnNames(files, table_path, column_of_partitions);
    return countColumnRows(files, joinPath(table_path, names.front()));
}

FlatTable readFlatTable(const String & path, const std::function<FlatColumnRequest(const String &)> & get_request)
{
    FileReader file(*getLocalFiles(), path);
    PODArray<char> content;
    file.readTo(content, 0, file.size());
    Object object = parseObjectFile(std::string_view(content.data(), content.size()), path);

    /// A keyed table is a dictionary from the table of keys to the table of the other columns.
    VectorWithMemoryTracking<TableOfObject> tables;
    if (object.type == TypeCode::Dict && object.items[0].type == TypeCode::Table && object.items[1].type == TypeCode::Table)
    {
        tables.push_back(getTableOfObject(object.items[0], path));
        tables.push_back(getTableOfObject(object.items[1], path));
    }
    else
        tables.push_back(getTableOfObject(object, path));

    /// The enumerations of a flat table refer to the lists of symbols in the directory of its file.
    String root = pathToString(pathFromString(path).parent_path());
    SymbolDomainCache domains;

    FlatTable res;
    SetWithMemoryTracking<String> unique_names;
    for (const auto & table : tables)
    {
        for (size_t i = 0; i < table.names->symbols.size(); ++i)
        {
            String name(table.names->symbols[i]);
            /// The names are not names of files here, so any name will do, but a column has to have one.
            if (name.empty())
                throw Exception(ErrorCodes::INCORRECT_DATA, "The table in the file {} has a column with an empty name", path);
            if (!unique_names.insert(name).second)
                throw Exception(ErrorCodes::INCORRECT_DATA, "The table in the file {} has the column {} twice", path, name);

            const Object & column_object = table.columns->items[i];
            FlatColumnRequest request = get_request(name);
            /// The column is named in the messages about what is wrong with it.
            String description = fmt::format("{} of the table {}", name, path);

            ColumnKind kind;
            if (request.needed || request.kind_needed)
            {
                auto inferred = inferKind(column_object, description);
                kind = inferred ? *inferred : getKindOfEmptyLists(request.hint);
            }

            UInt64 column_rows = column_object.type == TypeCode::List ? column_object.items.size() : column_object.count;
            if (res.data.empty())
                res.rows = column_rows;
            else if (column_rows != res.rows)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "The column {} of the table in the file {} has {} rows, and the other columns have {} rows",
                    name, path, column_rows, res.rows);

            ColumnPtr column;
            if (request.needed)
                column = makeColumn(column_object, kind, description, root, domains);

            res.columns.push_back({std::move(name), kind});
            res.data.push_back(std::move(column));
        }
    }
    return res;
}

}

}
