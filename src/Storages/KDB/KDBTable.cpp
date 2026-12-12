#include <Storages/KDB/KDBTable.h>

#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/filesystemHelpers.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>

#include <base/find_symbols.h>

#include <filesystem>


namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int DATABASE_ACCESS_DENIED;
    extern const int INCORRECT_DATA;
}

namespace KDB
{

namespace
{

constexpr auto columns_file_name = ".d";
constexpr auto segments_file_name = "par.txt";

/// The directories of the segments of a segmented database, or the directory of the database itself.
Strings readSegments(const fs::path & root, const PathPolicy & policy)
{
    fs::path segments_file = root / segments_file_name;
    std::error_code ec;
    if (!fs::is_regular_file(segments_file, ec))
        return {root.string()};

    String content;
    {
        ReadBufferFromFile in(segments_file.string());
        readStringUntilEOF(content, in);
    }

    Strings res;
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

        fs::path segment(line);
        if (segment.is_relative())
            segment = root / segment;

        /// The file can be written by anyone who can write to the directory, so its lines are not trusted.
        policy.check(segment.string());
        if (!fs::is_directory(segment, ec))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The file {} lists the segment {}, which is not a directory", segments_file.string(), segment.string());
        res.push_back(segment.string());
    }

    if (res.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} does not list any segment", segments_file.string());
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

    std::error_code ec;
    if (!fileOrSymlinkPathStartsWithResolvingDotDot(path, user_files_path, ec) || ec)
        throw Exception(ErrorCodes::DATABASE_ACCESS_DENIED, "The path {} is not inside of {}", path, user_files_path);
}

TableLocation locateTable(
    const String & path_, const String & table_name, const PathPolicy & policy, std::optional<PartitionKind> requested_partition_kind)
{
    String path_string = path_;
    while (path_string.size() > 1 && path_string.back() == '/')
        path_string.pop_back();
    if (path_string.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The path to a kdb+ table is empty");

    policy.check(path_string);
    fs::path path(path_string);
    std::error_code ec;

    TableLocation res;
    res.table_name = table_name;

    if (table_name.empty())
    {
        String file_name = path.filename().string();
        if (file_name.empty() || file_name == "." || file_name == "..")
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The path {} does not end with the name of a kdb+ table", path_string);

        res.path = path_string;
        fs::path parent = path.parent_path();
        /// A table in a partition of a database: the lists of symbols are in the directory of the database.
        PartitionKind parent_kind = PartitionKind::Int;
        Int64 parent_value = 0;
        if (tryParsePartitionName(parent.filename().string(), parent_kind, parent_value))
            parent = parent.parent_path();
        res.root = parent.string();
        policy.check(res.root);

        auto status = fs::status(path, ec);
        if (fs::is_regular_file(status))
        {
            res.exists = true;
            res.form = TableForm::Flat;
        }
        else if (fs::is_directory(status))
        {
            if (fs::exists(path / columns_file_name, ec))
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
    res.path = direct_path.string();

    auto status = fs::status(direct_path, ec);
    if (fs::is_regular_file(status))
    {
        res.exists = true;
        res.form = TableForm::Flat;
        return res;
    }
    if (fs::is_directory(status) && fs::exists(direct_path / columns_file_name, ec))
    {
        res.exists = true;
        res.form = TableForm::Splayed;
        res.parts.push_back({res.path, 0});
        return res;
    }

    if (!fs::is_directory(path, ec))
        return res;

    res.segments = readSegments(path, policy);

    /// kdb+ tells the kind of the partitions by the names of the directories.
    struct Candidate
    {
        fs::path path;
        String name;
    };
    VectorWithMemoryTracking<Candidate> candidates;
    bool has_dates = false;
    bool has_months = false;
    bool has_numbers = false;
    bool all_numbers_are_years = true;

    for (const auto & segment : res.segments)
    {
        for (const auto & entry : fs::directory_iterator(segment))
        {
            String name = entry.path().filename().string();
            PartitionKind kind = PartitionKind::Int;
            Int64 value = 0;
            if (!tryParsePartitionName(name, kind, value) || !entry.is_directory(ec))
                continue;

            has_dates |= kind == PartitionKind::Date;
            has_months |= kind == PartitionKind::Month;
            if (kind == PartitionKind::Year || kind == PartitionKind::Int)
            {
                has_numbers = true;
                all_numbers_are_years &= kind == PartitionKind::Year;
            }
            candidates.push_back({entry.path(), std::move(name)});
        }
    }

    if (candidates.empty())
        return res;

    res.database_partition_kind = has_dates ? PartitionKind::Date
        : has_months ? PartitionKind::Month
        : (has_numbers && all_numbers_are_years) ? PartitionKind::Year
        : PartitionKind::Int;
    /// Names of four digits are years, unless the table is told to be partitioned by number:
    /// otherwise a table with the partitions `1000` and `1001` could not be used after it is created.
    if (res.database_partition_kind == PartitionKind::Year && requested_partition_kind == PartitionKind::Int)
        res.database_partition_kind = PartitionKind::Int;
    res.partition_kind = *res.database_partition_kind;

    for (const auto & candidate : candidates)
    {
        Int64 value = 0;
        if (!tryParsePartitionNameOfKind(candidate.name, res.partition_kind, value))
            continue;
        fs::path table_path = candidate.path / table_name;
        if (fs::is_directory(table_path, ec))
            res.parts.push_back({table_path.string(), value});
    }

    if (res.parts.empty())
        return res;

    std::sort(res.parts.begin(), res.parts.end(), [](const TablePart & lhs, const TablePart & rhs)
    {
        return std::tie(lhs.partition_value, lhs.path) < std::tie(rhs.partition_value, rhs.path);
    });

    res.exists = true;
    res.form = TableForm::Partitioned;
    return res;
}

String getPathForNewPartition(const TableLocation & location, Int64 partition_value)
{
    const Strings & segments = location.segments;
    String partition_name = formatPartitionName(location.partition_kind, partition_value);

    fs::path segment = location.root;
    if (!segments.empty())
    {
        Int64 value = getPartitionValueOfKDB(location.partition_kind, partition_value);
        Int64 count = static_cast<Int64>(segments.size());
        segment = segments[((value % count) + count) % count];
    }
    return (segment / partition_name / location.table_name).string();
}

Names readColumnNames(const String & table_path)
{
    String path = (fs::path(table_path) / columns_file_name).string();
    Strings names = readSymbolsFile(path);

    SetWithMemoryTracking<String> unique_names;
    for (const auto & name : names)
    {
        /// The names are the names of files, and they come from a file.
        if (!isSafeFileName(name))
            throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} lists a column with an incorrect name", path);
        if (!unique_names.insert(name).second)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} lists the column {} twice", path, name);
    }
    return names;
}

TableColumns readSplayedTableColumns(const String & table_path, const String & root, SymbolDomainCache & domains)
{
    TableColumns res;
    for (const auto & name : readColumnNames(table_path))
    {
        ColumnReader reader((fs::path(table_path) / name).string(), root, domains, {});
        res.push_back({name, reader.getKind(), reader.isKindTold()});
    }
    return res;
}

UInt64 countSplayedTableRows(const String & table_path, const String & root, SymbolDomainCache & domains)
{
    Names names = readColumnNames(table_path);
    if (names.empty())
        return 0;
    ColumnReader reader((fs::path(table_path) / names.front()).string(), root, domains, {});
    return reader.rows();
}

FlatTable readFlatTable(const String & path, const std::function<FlatColumnRequest(const String &)> & get_request)
{
    FileReader file(path);
    PODArray<char> content(file.size());
    file.read(0, content.data(), content.size());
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
    String root = fs::path(path).parent_path().string();
    SymbolDomainCache domains;

    FlatTable res;
    SetWithMemoryTracking<String> unique_names;
    for (const auto & table : tables)
    {
        for (size_t i = 0; i < table.names->symbols.size(); ++i)
        {
            String name(table.names->symbols[i]);
            if (!unique_names.insert(name).second)
                throw Exception(ErrorCodes::INCORRECT_DATA, "The table in the file {} has the column {} twice", path, name);

            const Object & column_object = table.columns->items[i];
            FlatColumnRequest request = get_request(name);
            auto kind = inferKind(column_object, path);
            if (!kind)
                kind = request.hint;
            if (!kind)
                kind = ColumnKind{TypeCode::Char, 1};

            UInt64 column_rows = column_object.type == TypeCode::List ? column_object.items.size() : column_object.count;
            if (res.data.empty())
                res.rows = column_rows;
            else if (column_rows != res.rows)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "The column {} of the table in the file {} has {} rows, and the other columns have {} rows",
                    name, path, column_rows, res.rows);

            /// The column is named in the messages about what is wrong with it.
            ColumnPtr column;
            if (request.needed)
                column = makeColumn(column_object, *kind, fmt::format("{} of the table {}", name, path), root, domains);

            res.columns.push_back({std::move(name), *kind});
            res.data.push_back(std::move(column));
        }
    }
    return res;
}

}

}
