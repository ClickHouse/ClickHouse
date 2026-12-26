#pragma once

#include "config.h"

#if USE_PARQUET && USE_DELTA_KERNEL_RS

#include <Core/Names.h>
#include <Core/NamesAndTypes.h>
#include <Core/Types.h>
#include <Poco/JSON/Array.h>

#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace DeltaLake
{

/// The `protocol` action: the versions and the features of the Delta protocol that a reader and a writer
/// of the table must support (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#protocol-evolution).
struct Protocol
{
    Int64 min_reader_version = 0;
    Int64 min_writer_version = 0;
    /// Only for the reader version 3 and the writer version 7. The older versions imply fixed sets of features.
    std::vector<std::string> reader_features;
    std::vector<std::string> writer_features;
    /// Whether the action has the lists of the features: they are mandatory for the reader version 3 and the writer
    /// version 7, otherwise the features of the table, e.g. `catalogManaged`, would be lost.
    bool has_reader_features = true;
    bool has_writer_features = true;

    /// Throws if the versions and the features contradict each other.
    void validate() const;

    /// Throws if reading the table requires a feature that is not supported.
    void checkSupportedForRead() const;

    [[nodiscard]] bool hasReaderFeature(std::string_view feature) const;
    [[nodiscard]] bool hasWriterFeature(std::string_view feature) const;
};

/// The `metaData` action: the schema and the properties of the table.
struct Metadata
{
    std::string id;
    /// The schema in JSON (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#schema-serialization-format).
    std::string schema_string;
    DB::Names partition_columns;
    std::unordered_map<std::string, std::string> configuration;

    [[nodiscard]] bool isPropertyEnabled(const std::string & name) const;
};

/// Whether the data files use the physical names of the columns from the schema instead of their logical names
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#column-mapping).
bool isColumnMappingEnabled(const Protocol & protocol, const Metadata & metadata);

bool isChangeDataFeedEnabled(const Protocol & protocol, const Metadata & metadata);

/// Whether the commits record their timestamps in `commitInfo` instead of taking the modification times of their files.
bool isInCommitTimestampEnabled(const Protocol & protocol, const Metadata & metadata);

/// The schema of a table in the types of ClickHouse.
struct TableSchema
{
    /// The logical schema, with partition columns.
    DB::NamesAndTypesList table_schema;
    /// The columns of the data files: without partition columns, with physical names under column mapping.
    DB::NamesAndTypesList read_schema;
    /// Logical paths of the fields (see `appendToLogicalPath`) to their physical paths. Empty without column mapping.
    DB::NameToNameMap physical_names_map;
    DB::Names partition_columns;
    /// Dotted paths of the `timestamp_ntz` leaves, spelled as the Parquet writer spells a column path:
    /// a struct field's own name, `element` for an array child, `key`/`value` for a map's.
    std::unordered_set<String> timestamp_ntz_paths;
    /// The `fields` of the schema as they are in the log.
    Poco::JSON::Array::Ptr raw_fields;
};

TableSchema parseTableSchema(const Protocol & protocol, const Metadata & metadata);

}

#endif
