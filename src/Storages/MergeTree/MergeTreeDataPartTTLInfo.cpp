#include <Storages/MergeTree/MergeTreeDataPartTTLInfo.h>
#include <Compression/CompressionFactory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/quoteString.h>
#include <algorithm>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/IAST.h>
#include <Parsers/parseQuery.h>
#include <Storages/TTLDescription.h>
#include <Storages/MergeTree/MergeTreeDataPartChecksum.h>
#include <Common/SipHash.h>
#include <Common/Hex.h>
#include <Core/NamesAndTypes.h>
#include <DataTypes/IDataType.h>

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
    else if (!time)
        has_epoch_timestamps = true;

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
    {
        update(time);
    }
    else
    {
        /// The row is still invisible in `min`, so the bounds are not a complete summary of the part.
        has_epoch_timestamps = true;
        max = NEVER;
    }
}

void MergeTreeDataPartTTLInfo::update(const MergeTreeDataPartTTLInfo & other_info)
{
    if (other_info.min && (!min || other_info.min < min))
        min = other_info.min;

    has_epoch_timestamps |= other_info.has_epoch_timestamps;

    /// `ttl.txt` keeps only `min`, `max` and `has_epoch_timestamps`, so a zero TTL is seen here as that marker
    /// or as a `max` of 0 next to a nonzero `min` (parts written without the marker).
    /// This way a part loaded from disk merges the same as a freshly written one, whose `has_zero_ttl` is lost on load.
    if (other_info.has_epoch_timestamps || (other_info.min && !other_info.max))
        has_zero_ttl = true;
    if (other_info.max && ((!max && !has_zero_ttl) || other_info.max > max))
        max = other_info.max;

    if (has_zero_ttl && max < 0)
        max = 0;

    if (ttl_finished.has_value())
        ttl_finished = ttl_finished.value() && other_info.finished();
    else
        ttl_finished = other_info.finished();
}

void MergeTreeDataPartTTLInfos::update(const MergeTreeDataPartTTLInfos & other_infos, bool other_part_has_rows)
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

    /// Propagate the rows-TTL fingerprint (expression and time zone). A source without a fingerprint can
    /// be an old epoch-only part: before `has_epoch_timestamps` was serialized, such a part had neither a
    /// table TTL section nor a fingerprint. Preserve that unknown provenance across the rest of the merge
    /// so a sibling fingerprint cannot make the merged part eligible for the metadata-only fast path.
    /// A source with no rows is exempt: it describes no row timestamps, so its missing fingerprint says
    /// nothing about the rows the merged part will contain (an empty part is produced with no fingerprint
    /// by every `createEmptyPart` caller, e.g. the fully expired fast path of `MutateTask` and the
    /// `TTLDrop` short circuit of `MergeTask`), and it must not disable the fast path for its live siblings.
    if (other_part_has_rows)
    {
        const bool other_has_known_rows_ttl_provenance =
            !other_infos.table_ttl_expression.empty() && !other_infos.table_ttl_timezone.empty()
            && !other_infos.has_unknown_rows_ttl_provenance;
        if (!other_has_known_rows_ttl_provenance || has_unknown_rows_ttl_provenance)
        {
            table_ttl_expression.clear();
            table_ttl_timezone.clear();
            has_unknown_rows_ttl_provenance = true;
        }
        else if (table_ttl_expression.empty() && table_ttl_timezone.empty())
        {
            table_ttl_expression = other_infos.table_ttl_expression;
            table_ttl_timezone = other_infos.table_ttl_timezone;
        }
        else
        {
            if (table_ttl_expression != other_infos.table_ttl_expression)
            {
                table_ttl_expression.clear();
                has_unknown_rows_ttl_provenance = true;
            }
            if (table_ttl_timezone != other_infos.table_ttl_timezone)
            {
                table_ttl_timezone.clear();
                has_unknown_rows_ttl_provenance = true;
            }
        }
    }

    /// The rows-TTL bounds of a source with no rows are stale as well: they can still describe rows that a
    /// merge or mutation removed from it (e.g. a lightweight delete of the whole part merged into an empty
    /// part). Merging them would attach a deleted row's maximum to the live siblings' fingerprint, and a
    /// later metadata-only `MATERIALIZE TTL` would shift that bound instead of recomputing it.
    if (other_part_has_rows)
    {
        table_ttl.update(other_infos.table_ttl);
        updatePartMinMaxTTL(table_ttl);
    }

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


String MergeTreeDataPartTTLInfos::getRowsTTLDataChecksum(const MergeTreeDataPartChecksums & checksums, const NamesAndTypesList & columns)
{
    SipHash hash;
    for (const auto & [name, checksum] : checksums.files)
    {
        if (!name.ends_with(".bin"))
            continue;
        hash.update(name.size());
        hash.update(name.data(), name.size());
        /// Use the hash of the uncompressed data: replicas may compress the same data with different codecs,
        /// and `ttl.txt` must be byte-identical on all replicas.
        hash.update(checksum.is_compressed ? checksum.uncompressed_hash : checksum.file_hash);
    }
    /// The same bytes can have another meaning after a type conversion that keeps them as is,
    /// for example `DateTime` (seconds) to `UInt32` to `Date32` (days).
    hash.update(columns.size());
    for (const auto & column : columns)
    {
        hash.update(column.name.size());
        hash.update(column.name.data(), column.name.size());
        const String type_name = column.type->getName();
        hash.update(type_name.size());
        hash.update(type_name.data(), type_name.size());
    }
    return getHexUIntLowercase(getSipHash128AsPair(hash));
}

void MergeTreeDataPartTTLInfos::setRowsTTLDataChecksum(const MergeTreeDataPartChecksums & checksums, const NamesAndTypesList & columns)
{
    if (table_ttl_expression.empty())
        table_ttl_data_checksum.clear();
    else
        table_ttl_data_checksum = getRowsTTLDataChecksum(checksums, columns);
}

void MergeTreeDataPartTTLInfos::dropRowsTTLFingerprintIfDataChanged(const MergeTreeDataPartChecksums & checksums, const NamesAndTypesList & columns)
{
    if (table_ttl_expression.empty() && table_ttl_timezone.empty())
        return;

    if (table_ttl_data_checksum.empty() || table_ttl_data_checksum != getRowsTTLDataChecksum(checksums, columns))
    {
        table_ttl_expression.clear();
        table_ttl_timezone.clear();
        table_ttl_data_checksum.clear();
        has_unknown_rows_ttl_provenance = true;
    }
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

        /// NB the value is a JSON boolean (`true`); `getUInt` would silently parse it as 0.
        if (table.has("has_epoch_timestamps"))
            table_ttl.has_epoch_timestamps = table["has_epoch_timestamps"].getBool();

        if (table.has("expression"))
            table_ttl_expression = table["expression"].getString();

        if (table.has("timezone"))
            table_ttl_timezone = table["timezone"].getString();

        if (table.has("data_checksum"))
            table_ttl_data_checksum = table["data_checksum"].getString();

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
    if (table_ttl.initialized() || table_ttl.has_epoch_timestamps)
    {
        if (!columns_ttl.empty())
            writeString(",", out);
        writeString(R"("table":{"min":)", out);
        writeIntText(table_ttl.min, out);
        writeString(R"(,"max":)", out);
        writeIntText(table_ttl.max, out);
        writeString(R"(,"finished":)", out);
        writeIntText(static_cast<uint8_t>(table_ttl.finished()), out);
        if (table_ttl.has_epoch_timestamps)
            writeString(R"(,"has_epoch_timestamps":true)", out);
        if (!table_ttl_expression.empty())
        {
            writeString(R"(,"expression":)", out);
            writeString(doubleQuoteString(table_ttl_expression), out);
        }
        if (!table_ttl_timezone.empty())
        {
            writeString(R"(,"timezone":)", out);
            writeString(doubleQuoteString(table_ttl_timezone), out);
        }
        if (!table_ttl_expression.empty() && !table_ttl_data_checksum.empty())
        {
            writeString(R"(,"data_checksum":)", out);
            writeString(doubleQuoteString(table_ttl_data_checksum), out);
        }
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

    bool is_first = columns_ttl.empty() && !table_ttl.initialized() && !table_ttl.has_epoch_timestamps;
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
