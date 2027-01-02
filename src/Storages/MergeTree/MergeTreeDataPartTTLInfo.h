#pragma once

#include <base/types.h>

#include <limits>
#include <map>
#include <optional>
#include <vector>
#include <ctime>

namespace DB
{

class ReadBuffer;
class WriteBuffer;
struct TTLDescription;
struct MergeTreeDataPartChecksums;
class NamesAndTypesList;
using TTLDescriptions = std::vector<TTLDescription>;

/// Minimal and maximal ttl for column or table
struct MergeTreeDataPartTTLInfo
{
    static constexpr time_t NEVER = std::numeric_limits<time_t>::max();

    time_t min = 0;
    time_t max = 0;

    /// This TTL was computed on completely expired part. It doesn't make sense
    /// to select such parts for TTL again. But make sense to recalculate TTL
    /// again for merge with multiple parts.
    std::optional<bool> ttl_finished;

    /// A zero TTL never expires. Once one is seen, `max` stays zero so the part is not treated as fully expired.
    bool has_zero_ttl = false;
    [[nodiscard]] bool finished() const { return ttl_finished.value_or(false); }
    [[nodiscard]] bool initialized() const { return min != 0 || max != 0; }

    /// Whether `update` saw a timestamp of exactly 0 (the epoch). The TTL machinery treats such a
    /// timestamp as "no TTL": `ITTLAlgorithm::isTTLExpired` never expires it and `update` excludes it
    /// from `min`, so a row that computed to it is invisible in the stored bounds.
    bool has_epoch_timestamps = false;

    void update(time_t time);
    void update(const MergeTreeDataPartTTLInfo & other_info);

    /// A TTL of 0 never expires, so it sets `max` to `NEVER` and leaves `min` unchanged.
    void updateZeroAsNever(time_t time);
};

/// Order is important as it would be serialized and hashed for checksums
using TTLInfoMap = std::map<String, MergeTreeDataPartTTLInfo>;

/// PartTTLInfo for all columns and table with minimal ttl for whole part
struct MergeTreeDataPartTTLInfos
{
    TTLInfoMap columns_ttl;
    MergeTreeDataPartTTLInfo table_ttl;

    /// The rows-TTL (DELETE) expression under which `table_ttl` was computed, formatted by
    /// `getRowsTTLExpressionFingerprint`. Empty means unknown: a part written by an older server, a merge
    /// whose source parts disagree on the expression, or an expression the fast path could never shift
    /// anyway (only shiftable ones are recorded - see `getRowsTTLExpressionFingerprint`).
    /// The fast `MATERIALIZE TTL` optimization uses this to verify that a part's stored TTL timestamps really
    /// correspond to the expression it is shifting from; otherwise it falls back to a full rewrite.
    String table_ttl_expression;

    /// The time zone the rows-TTL timestamps of `table_ttl` were computed under, as returned by
    /// `getRowsTTLTimeZoneFingerprint`. Empty means unknown, exactly like `table_ttl_expression`.
    /// It is a separate part of the fingerprint because the expression text does not pin the time zone
    /// down: a `DateTime` column can change its zone with a metadata-only `MODIFY COLUMN`, and the
    /// server time zone can change with a restart.
    String table_ttl_timezone;

    /// A merge source without a rows-TTL fingerprint may have been written by an older server, including
    /// an epoch-only part that had no serializable TTL bounds. Do not let a later source fingerprint make
    /// the merged part eligible for the metadata-only `MATERIALIZE TTL` path.
    bool has_unknown_rows_ttl_provenance = false;

    /// The checksum of the data files and column types of the part the rows-TTL fingerprint was written for, as
    /// computed by `getRowsTTLDataChecksum`. It is written to `ttl.txt` next to the fingerprint, and the
    /// fingerprint is trusted on load only if the part still has the same data. A mutation that does not
    /// write `ttl.txt` hardlinks it from the source part, including a mutation that changed the columns the
    /// bounds were computed from: by a server that did not load `ttl.txt` (the table had no TTL then), or by
    /// a server that does not know about the fingerprint at all. Such a part has other data files or column
    /// types, so its stale fingerprint is dropped instead of letting a metadata-only `MATERIALIZE TTL` shift its bounds.
    String table_ttl_data_checksum;

    /// The checksum of the uncompressed contents of all data (`.bin`) files and of the column names and
    /// types of the part with the given checksums and columns.
    static String getRowsTTLDataChecksum(const MergeTreeDataPartChecksums & checksums, const NamesAndTypesList & columns);

    /// Set `table_ttl_data_checksum` for a part with the given checksums and columns before writing `ttl.txt`.
    void setRowsTTLDataChecksum(const MergeTreeDataPartChecksums & checksums, const NamesAndTypesList & columns);

    /// Called after `read` with the checksums of the loaded part: drop the rows-TTL fingerprint if it
    /// was written for other data (see `table_ttl_data_checksum`).
    void dropRowsTTLFingerprintIfDataChanged(const MergeTreeDataPartChecksums & checksums, const NamesAndTypesList & columns);

    /// `part_min_ttl` and `part_max_ttl` are TTLs which are used for selecting parts
    /// to merge in order to remove expired rows.
    time_t part_min_ttl = 0;
    time_t part_max_ttl = 0;

    TTLInfoMap rows_where_ttl;

    TTLInfoMap moves_ttl;

    TTLInfoMap recompression_ttl;

    TTLInfoMap group_by_ttl;

    /// The latest time when the delete, `GROUP BY` or recompression TTL was applied to the data of the part, zero if never.
    /// Only the TTL merges set it, to `time_of_merge`, each one for its own kind. Without `persist_ttl_merge_times` it is not kept.
    time_t delete_ttl_applied_at = 0;
    time_t group_by_ttl_applied_at = 0;
    time_t recompression_ttl_applied_at = 0;

    /// Return the smallest max recompression TTL value
    [[nodiscard]] time_t getMinimalMaxRecompressionTTL() const;

    void read(ReadBuffer & in);
    void write(WriteBuffer & out) const;
    /// `other_part_has_rows` tells whether the source part these infos come from contains any rows.
    /// A part with no rows describes no rows-TTL timestamps at all, so it neither carries nor destroys
    /// the rows-TTL provenance of the other merge sources.
    void update(const MergeTreeDataPartTTLInfos & other_infos, bool other_part_has_rows = true);

    /// Drop all TTL bounds before they are calculated again, but keep the times of the past TTL merges.
    void resetBounds();

    /// Has any TTLs which are not calculated on completely expired parts.
    [[nodiscard]] bool hasAnyNonFinishedTTLs() const;

    /// Has any column TTL which is not calculated on a completely expired part. A column TTL can only
    /// be honoured by rewriting the part, never by dropping it, so it is tracked separately.
    [[nodiscard]] bool hasAnyNonFinishedColumnTTLs() const;

    /// The earliest time at which a column TTL becomes due. Zero if there is no unfinished column TTL.
    [[nodiscard]] time_t getMinimalNonFinishedColumnTTL() const;

    /// Has any TTL deleting rows (table or `WHERE`) which is not calculated on a completely expired part.
    [[nodiscard]] bool hasAnyNonFinishedRowDeleteTTLs() const;

    /// The earliest time at which a row expires for an unfinished TTL deleting rows (table or `WHERE`). Zero if there is none.
    [[nodiscard]] time_t getMinimalNonFinishedRowDeleteTTL() const;

    /// Has any `GROUP BY` TTL which is not calculated on a completely expired part.
    [[nodiscard]] bool hasAnyNonFinishedGroupByTTLs() const;

    /// The earliest time at which a row expires for an unfinished `GROUP BY` TTL. Zero if there is none.
    [[nodiscard]] time_t getMinimalNonFinishedGroupByTTL() const;

    /// The earliest time at which all the rows of the part have expired for some unfinished `GROUP BY` TTL:
    /// the minimum of their `max` bounds. Zero if there is no unfinished `GROUP BY` TTL.
    [[nodiscard]] time_t getMinimalNonFinishedGroupByMaxTTL() const;

    /// The time when the whole part can be dropped, zero if never: only the DELETE TTL empties it, other TTLs write rows back.
    [[nodiscard]] time_t getDropTTL(bool table_has_rows_ttl) const;

    void updatePartMinMaxTTL(const MergeTreeDataPartTTLInfo & ttl_info)
    {
        if (ttl_info.finished())
            return;

        if (ttl_info.min && (!part_min_ttl || ttl_info.min < part_min_ttl))
            part_min_ttl = ttl_info.min;

        if (ttl_info.max && (!part_max_ttl || ttl_info.max > part_max_ttl))
            part_max_ttl = ttl_info.max;
    }

    /// A column TTL never deletes rows, so its values of 0, which never expire, must not keep the part from being dropped.
    void updatePartMinMaxColumnTTL(const MergeTreeDataPartTTLInfo & ttl_info)
    {
        MergeTreeDataPartTTLInfo part_ttl_info = ttl_info;
        if (part_ttl_info.max == MergeTreeDataPartTTLInfo::NEVER)
            part_ttl_info.max = 0;
        updatePartMinMaxTTL(part_ttl_info);
    }

    /// Has the bounds of any TTL. `part_min_ttl` is the minimum of the rows, rows_where and group_by TTLs.
    /// The rows TTL can have bounds that are not in `part_min_ttl`: rows with the TTL of 0 never expire.
    [[nodiscard]] bool hasAnyTTLBounds() const
    {
        return part_min_ttl || table_ttl.initialized() || !moves_ttl.empty() || !recompression_ttl.empty() || !columns_ttl.empty() || !rows_where_ttl.empty()
            || !group_by_ttl.empty();
    }

    /// Has anything to store in `ttl.txt`: the TTL bounds, the times when the TTL was applied, or the
    /// epoch marker of the rows TTL. An epoch-only rows TTL leaves all the bounds at zero (the "unset"
    /// sentinel), but `has_epoch_timestamps` is TTL state that must be persisted in `ttl.txt`: without it
    /// the part would look TTL-uncalculated after a reload and force a needless TTL recalculation on merge.
    [[nodiscard]] bool needWriteTTLFile() const
    {
        return hasAnyTTLBounds() || table_ttl.has_epoch_timestamps || delete_ttl_applied_at || group_by_ttl_applied_at || recompression_ttl_applied_at;
    }
};

/// Selects the most appropriate TTLDescription using TTL info and current time.
std::optional<TTLDescription> selectTTLDescriptionForTTLInfos(const TTLDescriptions & descriptions, const TTLInfoMap & ttl_info_map, time_t current_time, bool use_max);

/// True if a `RECOMPRESS` TTL entry from `recompression_ttl_entries` is due at `current_time` and its codec is not `Default` (=is explicit).
bool isExplicitRecompression(
    const TTLDescriptions & recompression_ttl_entries, const TTLInfoMap & recompression_ttl_info, time_t current_time);

}
