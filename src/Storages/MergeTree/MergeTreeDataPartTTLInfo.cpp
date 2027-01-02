#include <Storages/MergeTree/MergeTreeDataPartTTLInfo.h>
#include <Compression/CompressionFactory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/quoteString.h>
#include <algorithm>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/IAST.h>
#include <Parsers/parseQuery.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/TTLDescription.h>

#include <base/JSON.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

void MergeTreeDataPartTTLInfo::update(time_t time)
{
    if (time && (!min || time < min))
        min = time;

    if (!time)
        has_zero_ttl = true;
    else if ((!max && !has_zero_ttl) || time > max)
        max = time;

    if (has_zero_ttl && max < 0)
        max = 0;
}

void MergeTreeDataPartTTLInfo::updateZeroAsNever(time_t time)
{
    if (time)
        update(time);
    else
        max = NEVER;
}

void MergeTreeDataPartTTLInfo::update(const MergeTreeDataPartTTLInfo & other_info)
{
    if (other_info.min && (!min || other_info.min < min))
        min = other_info.min;

    /// `ttl.txt` keeps only `min` and `max`, so a zero TTL is seen here only as a `max` of 0 next to a nonzero `min`.
    /// This way a part loaded from disk merges the same as a freshly written one, whose `has_zero_ttl` is lost on load.
    if (other_info.min && !other_info.max)
        has_zero_ttl = true;
    else if (other_info.max && ((!max && !has_zero_ttl) || other_info.max > max))
        max = other_info.max;

    if (has_zero_ttl && max < 0)
        max = 0;

    if (ttl_finished.has_value())
        ttl_finished = ttl_finished.value() && other_info.finished();
    else
        ttl_finished = other_info.finished();
}

void MergeTreeDataPartTTLInfos::update(const MergeTreeDataPartTTLInfos & other_infos)
{
    for (const auto & [name, ttl_info] : other_infos.columns_ttl)
    {
        columns_ttl[name].update(ttl_info);
        updatePartMinMaxColumnTTL(ttl_info);
    }

    for (const auto & [name, ttl_info] : other_infos.rows_where_ttl)
    {
        rows_where_ttl[name].update(ttl_info);
        updatePartMinMaxTTL(ttl_info);
    }

    for (const auto & [name, ttl_info] : other_infos.group_by_ttl)
    {
        const MergeTreeDataPartTTLInfo not_finished_ttl_info{ .min = ttl_info.min, .max = ttl_info.max, .ttl_finished = false };
        group_by_ttl[name].update(not_finished_ttl_info);
        updatePartMinMaxTTL(not_finished_ttl_info);
    }

    for (const auto & [name, ttl_info] : other_infos.recompression_ttl)
        recompression_ttl[name].update(ttl_info);

    for (const auto & [expression, ttl_info] : other_infos.moves_ttl)
        moves_ttl[expression].update(ttl_info);

    table_ttl.update(other_infos.table_ttl);
    updatePartMinMaxTTL(table_ttl);

    delete_ttl_applied_at = std::max(delete_ttl_applied_at, other_infos.delete_ttl_applied_at);
    group_by_ttl_applied_at = std::max(group_by_ttl_applied_at, other_infos.group_by_ttl_applied_at);
    recompression_ttl_applied_at = std::max(recompression_ttl_applied_at, other_infos.recompression_ttl_applied_at);
}

void MergeTreeDataPartTTLInfos::resetBounds()
{
    MergeTreeDataPartTTLInfos reset;
    reset.delete_ttl_applied_at = delete_ttl_applied_at;
    reset.group_by_ttl_applied_at = group_by_ttl_applied_at;
    reset.recompression_ttl_applied_at = recompression_ttl_applied_at;
    *this = std::move(reset);
}


void MergeTreeDataPartTTLInfos::read(ReadBuffer & in)
{
    String json_str;
    readString(json_str, in);
    assertEOF(in);

    JSON json(json_str);
    if (json.has("columns"))
    {
        const JSON & columns = json["columns"];
        for (auto col : columns) // NOLINT
        {
            MergeTreeDataPartTTLInfo ttl_info;
            /// A TTL before 1970 is negative.
            ttl_info.min = col["min"].getInt();
            ttl_info.max = col["max"].getInt();

            if (col.has("finished"))
                ttl_info.ttl_finished = col["finished"].getUInt();

            String name = col["name"].getString();
            columns_ttl.emplace(name, ttl_info);

            updatePartMinMaxColumnTTL(ttl_info);
        }
    }
    if (json.has("table"))
    {
        const JSON & table = json["table"];
        table_ttl.min = table["min"].getInt();
        table_ttl.max = table["max"].getInt();

        if (table.has("finished"))
            table_ttl.ttl_finished = table["finished"].getUInt();

        updatePartMinMaxTTL(table_ttl);
    }

    auto fill_ttl_info_map = [this](const JSON & json_part, TTLInfoMap & ttl_info_map, bool update_min_max)
    {
        for (auto elem : json_part) // NOLINT
        {
            MergeTreeDataPartTTLInfo ttl_info;
            ttl_info.min = elem["min"].getInt();
            ttl_info.max = elem["max"].getInt();

            if (elem.has("finished"))
                ttl_info.ttl_finished = elem["finished"].getUInt();

            String expression = elem["expression"].getString();
            ttl_info_map.emplace(expression, ttl_info);

            if (update_min_max)
                updatePartMinMaxTTL(ttl_info);
        }
    };

    if (json.has("moves"))
    {
        const JSON & moves = json["moves"];
        fill_ttl_info_map(moves, moves_ttl, false);
    }
    if (json.has("recompression"))
    {
        const JSON & recompressions = json["recompression"];
        fill_ttl_info_map(recompressions, recompression_ttl, false);
    }
    if (json.has("group_by"))
    {
        const JSON & group_by = json["group_by"];
        fill_ttl_info_map(group_by, group_by_ttl, true);
    }
    if (json.has("rows_where"))
    {
        const JSON & rows_where = json["rows_where"];
        fill_ttl_info_map(rows_where, rows_where_ttl, true);
    }

    /// The versions that do not know these keys skip them; a time out of the `DateTime` range is malformed metadata.
    auto read_time = [&json](const char * key) -> time_t
    {
        if (!json.has(key))
            return 0;

        const UInt64 time = json[key].getUInt();
        if (time > std::numeric_limits<UInt32>::max())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid value {} of `{}` in ttl.txt", time, key);
        return static_cast<time_t>(time);
    };

    delete_ttl_applied_at = read_time("delete_ttl_applied_at");
    group_by_ttl_applied_at = read_time("group_by_ttl_applied_at");
    recompression_ttl_applied_at = read_time("recompression_ttl_applied_at");
}

bool MergeTreeDataPartTTLInfos::applyColumnRenames(const AlterConversions & alter_conversions)
{
    if (alter_conversions.getRenameMap().empty())
        return false;

    TTLInfoMap new_columns_ttl;
    bool changed = false;
    for (const auto & [name, ttl_info] : columns_ttl)
    {
        if (alter_conversions.columnHasNewName(name))
        {
            auto new_name = alter_conversions.getColumnNewName(name);
            if (new_name != name)
                changed = true;
            new_columns_ttl.insert_or_assign(std::move(new_name), ttl_info);
        }
        else if (alter_conversions.isColumnRenamed(name))
            changed = true;
        else
            new_columns_ttl.emplace(name, ttl_info);
    }

    if (!changed)
        return false;

    columns_ttl = std::move(new_columns_ttl);

    part_min_ttl = 0;
    part_max_ttl = 0;
    for (const auto & [_, ttl_info] : columns_ttl)
        updatePartMinMaxColumnTTL(ttl_info);
    updatePartMinMaxTTL(table_ttl);
    for (const auto & [_, ttl_info] : group_by_ttl)
        updatePartMinMaxTTL(ttl_info);
    for (const auto & [_, ttl_info] : rows_where_ttl)
        updatePartMinMaxTTL(ttl_info);

    return true;
}


void MergeTreeDataPartTTLInfos::write(WriteBuffer & out) const
{
    writeString("ttl format version: 1\n", out);
    writeString("{", out);
    if (!columns_ttl.empty())
    {
        writeString("\"columns\":[", out);
        for (auto it = columns_ttl.begin(); it != columns_ttl.end(); ++it)
        {
            if (it != columns_ttl.begin())
                writeString(",", out);

            writeString("{\"name\":", out);
            writeString(doubleQuoteString(it->first), out);
            writeString(",\"min\":", out);
            writeIntText(it->second.min, out);
            writeString(",\"max\":", out);
            writeIntText(it->second.max, out);
            writeString(R"(,"finished":)", out);
            writeIntText(static_cast<uint8_t>(it->second.finished()), out);
            writeString("}", out);
        }
        writeString("]", out);
    }
    if (table_ttl.initialized())
    {
        if (!columns_ttl.empty())
            writeString(",", out);
        writeString(R"("table":{"min":)", out);
        writeIntText(table_ttl.min, out);
        writeString(R"(,"max":)", out);
        writeIntText(table_ttl.max, out);
        writeString(R"(,"finished":)", out);
        writeIntText(static_cast<uint8_t>(table_ttl.finished()), out);
        writeString("}", out);
    }

    auto write_infos = [&out](const TTLInfoMap & infos, const String & type, bool is_first)
    {
        if (!is_first)
            writeString(",", out);

        writeDoubleQuotedString(type, out);
        writeString(":[", out);
        for (auto it = infos.begin(); it != infos.end(); ++it)
        {
            if (it != infos.begin())
                writeString(",", out);

            writeString(R"({"expression":)", out);
            writeString(doubleQuoteString(it->first), out);
            writeString(R"(,"min":)", out);
            writeIntText(it->second.min, out);
            writeString(R"(,"max":)", out);
            writeIntText(it->second.max, out);
            writeString(R"(,"finished":)", out);
            writeIntText(static_cast<uint8_t>(it->second.finished()), out);
            writeString("}", out);
        }
        writeString("]", out);
    };

    bool is_first = columns_ttl.empty() && !table_ttl.initialized();
    if (!moves_ttl.empty())
    {
        write_infos(moves_ttl, "moves", is_first);
        is_first = false;
    }

    if (!recompression_ttl.empty())
    {
        write_infos(recompression_ttl, "recompression", is_first);
        is_first = false;
    }

    if (!group_by_ttl.empty())
    {
        write_infos(group_by_ttl, "group_by", is_first);
        is_first = false;
    }

    if (!rows_where_ttl.empty())
    {
        write_infos(rows_where_ttl, "rows_where", is_first);
        is_first = false;
    }

    /// Written only when set, so that the file of a part with no applied TTL stays the same as before.
    auto write_time = [&out, &is_first](time_t time, const String & key)
    {
        if (!time)
            return;

        if (!is_first)
            writeString(",", out);
        is_first = false;

        writeDoubleQuotedString(key, out);
        writeString(":", out);
        writeIntText(time, out);
    };

    write_time(delete_ttl_applied_at, "delete_ttl_applied_at");
    write_time(group_by_ttl_applied_at, "group_by_ttl_applied_at");
    write_time(recompression_ttl_applied_at, "recompression_ttl_applied_at");

    writeString("}", out);
}

time_t MergeTreeDataPartTTLInfos::getMinimalMaxRecompressionTTL() const
{
    time_t max = std::numeric_limits<time_t>::max();
    for (const auto & [name, info] : recompression_ttl)
        if (info.max != 0)
            max = std::min(info.max, max);

    if (max == std::numeric_limits<time_t>::max())
        return 0;

    return max;
}

namespace
{

bool hasAnyNonFinishedTTLInMap(const TTLInfoMap & map)
{
    for (const auto & [name, info] : map)
        if (info.initialized() && !info.finished())
            return true;

    return false;
}

}

bool MergeTreeDataPartTTLInfos::hasAnyNonFinishedColumnTTLs() const
{
    return hasAnyNonFinishedTTLInMap(columns_ttl);
}

time_t MergeTreeDataPartTTLInfos::getMinimalNonFinishedColumnTTL() const
{
    time_t min_ttl = 0;

    for (const auto & [name, info] : columns_ttl)
        if (info.initialized() && !info.finished())
            if (info.min && (!min_ttl || info.min < min_ttl))
                min_ttl = info.min;

    return min_ttl;
}

bool MergeTreeDataPartTTLInfos::hasAnyNonFinishedRowDeleteTTLs() const
{
    if (table_ttl.initialized() && !table_ttl.finished())
        return true;

    return hasAnyNonFinishedTTLInMap(rows_where_ttl);
}

time_t MergeTreeDataPartTTLInfos::getMinimalNonFinishedRowDeleteTTL() const
{
    time_t min_ttl = 0;

    auto update_min = [&](const MergeTreeDataPartTTLInfo & info)
    {
        if (info.initialized() && !info.finished() && info.min && (!min_ttl || info.min < min_ttl))
            min_ttl = info.min;
    };

    update_min(table_ttl);
    for (const auto & [name, info] : rows_where_ttl)
        update_min(info);

    return min_ttl;
}

bool MergeTreeDataPartTTLInfos::hasAnyNonFinishedGroupByTTLs() const
{
    return hasAnyNonFinishedTTLInMap(group_by_ttl);
}

time_t MergeTreeDataPartTTLInfos::getMinimalNonFinishedGroupByTTL() const
{
    time_t min_ttl = 0;

    for (const auto & [name, info] : group_by_ttl)
        if (info.initialized() && !info.finished())
            if (info.min && (!min_ttl || info.min < min_ttl))
                min_ttl = info.min;

    return min_ttl;
}

time_t MergeTreeDataPartTTLInfos::getMinimalNonFinishedGroupByMaxTTL() const
{
    /// A row with the TTL of 0 never expires and is not in the bounds, so it is not waited for.
    /// `TTLAggregationAlgorithm` marks the TTL finished for the part by the same `max`.
    time_t min_of_max_ttl = 0;

    for (const auto & [name, info] : group_by_ttl)
    {
        if (!info.initialized() || info.finished())
            continue;

        /// `max` is zero when the expiring TTLs of the part are all before 1970, so they have expired as `min` has.
        const time_t max_ttl = info.max ? info.max : info.min;
        if (!min_of_max_ttl || max_ttl < min_of_max_ttl)
            min_of_max_ttl = max_ttl;
    }

    return min_of_max_ttl;
}

time_t MergeTreeDataPartTTLInfos::getDropTTL(bool table_has_rows_ttl) const
{
    if (!table_has_rows_ttl || !table_ttl.min)
        return 0;

    return std::max(part_max_ttl, table_ttl.max);
}

bool MergeTreeDataPartTTLInfos::hasAnyNonFinishedTTLs() const
{
    if (table_ttl.initialized() && !table_ttl.finished())
        return true;

    if (hasAnyNonFinishedTTLInMap(columns_ttl))
        return true;

    if (hasAnyNonFinishedTTLInMap(rows_where_ttl))
        return true;

    if (hasAnyNonFinishedTTLInMap(moves_ttl))
        return true;

    if (hasAnyNonFinishedTTLInMap(recompression_ttl))
        return true;

    if (hasAnyNonFinishedTTLInMap(group_by_ttl))
        return true;

    return false;
}

namespace
{
    /// We had backward incompatibility in representation of serialized expressions, example:
    ///
    /// `expired + toIntervalSecond(20)` vs `plus(expired, toIntervalSecond(20))`
    /// Since they are stored as strings we cannot compare them directly as strings
    /// To avoid backward incompatibility we parse them and check AST hashes.
    /// This O(N^2), but amount of TTLs should be small, so it should be Ok.
    auto tryToFindTTLExpressionInMapByASTMatching(const TTLInfoMap & ttl_info_map, const std::string & result_column)
    {
        ParserExpression parser;
        auto ast_needle = parseQuery(parser, result_column.data(), result_column.data() + result_column.size(), "", 0, 0, 0);
        for (auto it = ttl_info_map.begin(); it != ttl_info_map.end(); ++it)
        {
            const std::string & stored_expression = it->first;
            auto ast_candidate = parseQuery(parser, stored_expression.data(), stored_expression.data() + stored_expression.size(), "", 0, 0, 0);
            if (ast_candidate->getTreeHash(false) == ast_needle->getTreeHash(false))
                return it;
        }
        return ttl_info_map.end();
    }
}

std::optional<TTLDescription> selectTTLDescriptionForTTLInfos(const TTLDescriptions & descriptions, const TTLInfoMap & ttl_info_map, time_t current_time, bool use_max)
{
    time_t best_ttl_time = 0;
    TTLDescriptions::const_iterator best_entry_it;
    for (auto ttl_entry_it = descriptions.begin(); ttl_entry_it != descriptions.end(); ++ttl_entry_it)
    {
        auto ttl_info_it = ttl_info_map.find(ttl_entry_it->result_column);

        if (ttl_info_it == ttl_info_map.end())
        {
            ttl_info_it = tryToFindTTLExpressionInMapByASTMatching(ttl_info_map, ttl_entry_it->result_column);
            if (ttl_info_it == ttl_info_map.end())
                continue;
        }

        time_t ttl_time = 0;

        if (use_max)
            ttl_time = ttl_info_it->second.max;
        else
            ttl_time = ttl_info_it->second.min;

        /// Prefer TTL rule which went into action last.
        if (ttl_time <= current_time
                && best_ttl_time <= ttl_time)
        {
            best_entry_it = ttl_entry_it;
            best_ttl_time = ttl_time;
        }
    }

    return best_ttl_time ? *best_entry_it : std::optional<TTLDescription>();
}

bool isExplicitRecompression(
    const TTLDescriptions & recompression_ttl_entries, const TTLInfoMap & recompression_ttl_info, time_t current_time)
{
    auto best_ttl_entry
        = selectTTLDescriptionForTTLInfos(recompression_ttl_entries, recompression_ttl_info, current_time, /*use_max=*/true);
    return best_ttl_entry && !CompressionCodecFactory::isDefaultCodec(best_ttl_entry->recompression_codec);
}

}
