#pragma once

#include <Parsers/ASTViewTargets.h>
#include <Core/UUID.h>

#include <optional>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{
class ASTCreateQuery;

/// The UUID of a table or a database defined with a CREATE QUERY along with the UUIDs of its inner targets.
struct CreateQueryUUIDs
{
    CreateQueryUUIDs() = default;

    /// Collect UUIDs from ASTCreateQuery.
    /// Parameters:
    /// `generate_random` - if it's true then unspecified in the query UUIDs will be generated randomly;
    /// `for_restore` - set when restoring from a backup: all UUIDs (even specified in the query) will be
    /// (re)generated randomly.
    explicit CreateQueryUUIDs(const ASTCreateQuery & query, bool generate_random = false, bool for_restore = false);

    [[nodiscard]] bool empty() const;
    explicit operator bool() const { return !empty(); }

    [[nodiscard]] String toString() const;
    static CreateQueryUUIDs fromString(const String & str);

    void setTargetInnerUUID(ViewTarget::Kind kind, const UUID & new_inner_uuid);
    [[nodiscard]] UUID getTargetInnerUUID(ViewTarget::Kind kind) const;

    /// Copies UUIDs to ASTCreateQuery.
    void copyToQuery(ASTCreateQuery & query) const;

    /// UUID of the table.
    UUID uuid = UUIDHelpers::Nil;

    /// UUIDs of its target table (or tables).
    VectorWithMemoryTracking<std::pair<ViewTarget::Kind, UUID>> targets_inner_uuids;

    /// The version of a TimeSeries table (see TimeSeriesVersion.h): toString() writes the "metric families" target
    /// under its old name "Metrics" in the versions before TimeSeriesVersion::MIN_WITH_METRIC_FAMILIES_TARGET_NAME.
    /// Not set for other tables.
    std::optional<UInt64> time_series_version;
};

/// Generates a random UUID for a create query if it's not specified already.
/// Also generates random UUIDs for inner target tables if the create query implies that
/// (for example, if it's a `CREATE MATERIALIZED VIEW` query with an inner storage).
void generateRandomUUIDs(ASTCreateQuery & query);

/// Removes the UUID from a create query, and the UUIDs of its inner target tables (see also `generateRandomUUIDs`).
void resetUUIDs(ASTCreateQuery & query);

}
