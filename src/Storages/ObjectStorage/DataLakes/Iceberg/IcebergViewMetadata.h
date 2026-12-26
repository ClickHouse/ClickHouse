#pragma once

#include "config.h"

#if USE_AVRO

#include <map>
#include <optional>
#include <string_view>
#include <variant>
#include <vector>

#include <Core/NamesAndTypes.h>
#include <base/types.h>
#include <Poco/JSON/Object.h>

namespace DB::Iceberg
{

/// Metadata of an Iceberg view, format version 1: https://iceberg.apache.org/view-spec/
/// Modelled on the view metadata of iceberg-cpp (`iceberg/view/`).

/// A SQL `SELECT` statement that defines the view, written in the SQL of some engine (`dialect`).
struct ViewSQLRepresentation
{
    String sql;
    /// As written in the metadata, for example `spark`, `trino` or `clickhouse`.
    String dialect;

    bool operator==(const ViewSQLRepresentation &) const = default;
};

/// A representation whose `type` is not `sql`. It is kept, so that errors can name it, but it cannot be run.
struct ViewUnknownRepresentation
{
    /// Lowercase.
    String type;

    bool operator==(const ViewUnknownRepresentation &) const = default;
};

using ViewRepresentation = std::variant<ViewSQLRepresentation, ViewUnknownRepresentation>;

/// The definition of a view at a point in time. A change of the definition creates a new version.
struct ViewVersion
{
    Int32 version_id = 0;
    Int32 schema_id = 0;
    Int64 timestamp_ms = 0;
    std::map<String, String> summary;
    /// At most one SQL representation per dialect, dialects compared case-insensitively.
    std::vector<ViewRepresentation> representations;
    /// The catalog of a table reference in the SQL that names no catalog. Unset means the catalog of the view.
    std::optional<String> default_catalog;
    /// The namespace of a table reference in the SQL that is a single identifier. Can be empty.
    std::vector<String> default_namespace;

    /// The dialects of the SQL representations, in the order of the metadata.
    [[nodiscard]] std::vector<String> getSQLDialects() const;

    /// The SQL representation in the first of `dialects` that the version has, compared case-insensitively,
    /// or `nullptr` if it has none of them.
    [[nodiscard]] const ViewSQLRepresentation * findSQLRepresentation(const std::vector<String> & dialects) const;
};

struct ViewHistoryEntry
{
    Int64 timestamp_ms = 0;
    Int32 version_id = 0;
};

struct ViewMetadata
{
    static constexpr Int32 SUPPORTED_FORMAT_VERSION = 1;

    Int32 format_version = SUPPORTED_FORMAT_VERSION;
    String view_uuid;
    String location;
    Int32 current_version_id = 0;
    /// Iceberg schemas as they are written in the metadata, each with a unique `schema-id`.
    std::vector<Poco::JSON::Object::Ptr> schemas;
    std::vector<ViewVersion> versions;
    /// Can name versions that are no longer in `versions`.
    std::vector<ViewHistoryEntry> version_log;
    std::map<String, String> properties;

    /// Parses and validates view metadata. Throws `ICEBERG_SPECIFICATION_VIOLATION` if it does not follow the spec:
    /// a missing or malformed field, a format version other than 1, an invalid schema, a duplicate schema or version id,
    /// two SQL representations in one dialect, or a current version or current schema that does not exist.
    static ViewMetadata parse(const Poco::JSON::Object::Ptr & json);
    static ViewMetadata parse(std::string_view json);

    [[nodiscard]] const ViewVersion & getCurrentVersion() const;
    [[nodiscard]] const ViewVersion & getVersion(Int32 version_id) const;
    [[nodiscard]] Poco::JSON::Object::Ptr getSchema(Int32 schema_id) const;

    /// The columns of the schema `schema_id`, with the ClickHouse types that the columns of an Iceberg table would get.
    [[nodiscard]] NamesAndTypesList getClickHouseSchema(Int32 schema_id, bool allow_geo_types, const String & timezone_for_timestamptz) const;
};

}

#endif
