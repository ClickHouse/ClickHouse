#pragma once

#include <base/types.h>

#include <optional>
#include <string>
#include <tuple>
#include <vector>


namespace DB
{

//TODO replace with StorageID
struct QualifiedTableName
{
    std::string database;
    std::string table;

    bool operator==(const QualifiedTableName & other) const
    {
        return database == other.database && table == other.table;
    }

    bool operator<(const QualifiedTableName & other) const
    {
        return std::forward_as_tuple(database, table) < std::forward_as_tuple(other.database, other.table);
    }

    [[nodiscard]] UInt64 hash() const;

    [[nodiscard]] std::vector<std::string> getParts() const
    {
        if (database.empty())
            return {table};
        return {database, table};
    }

    [[nodiscard]] std::string getFullName() const;

    /// NOTE: It's different from compound identifier parsing and does not support escaping and dots in name.
    /// Usually it's better to use ParserIdentifier instead,
    /// but we parse DDL dictionary name (and similar things) this way for historical reasons.
    static std::optional<QualifiedTableName> tryParseFromString(const String & maybe_qualified_name);
    static QualifiedTableName parseFromString(const String & maybe_qualified_name);

    /// Binds an unqualified `name` to `database` if `exists(qualified_name)` holds. The bound name is passed on as one
    /// string, so it is kept only if it parses back, which a database name with a dot does not. Otherwise `name` is
    /// returned as written.
    template <typename Exists>
    static QualifiedTableName qualifyWithDatabaseIfExists(const String & name, const String & database, Exists && exists)
    {
        auto parsed = tryParseFromString(name);
        if (!parsed)
            return {.database = {}, .table = name};
        if (!parsed->database.empty() || database.empty())
            return *parsed;

        QualifiedTableName qualified{database, parsed->table};
        if (tryParseFromString(qualified.getFullName()) != qualified || !exists(qualified))
            return *parsed;
        return qualified;
    }
};

}

namespace std
{

template <> struct hash<DB::QualifiedTableName>
{
    using argument_type = DB::QualifiedTableName;
    using result_type = size_t;

    result_type operator()(const argument_type & qualified_table) const
    {
        return qualified_table.hash();
    }
};

}
