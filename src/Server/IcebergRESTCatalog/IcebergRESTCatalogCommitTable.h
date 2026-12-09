#pragma once

#include <base/types.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>

#include <expected>

namespace DB::IcebergRESTCatalog
{

bool isCreateCommit(const Poco::JSON::Array & requirements);

/// Updates of schema, partition spec and sort order change table structure, so they need DDL access.
bool hasStructureUpdates(const Poco::JSON::Array & updates);

/// Sets fields that Iceberg spec makes optional to their empty values, in place.
/// Metadata of a registered table comes from another writer, which may omit them or write null.
void fillOptionalTableMetadataFields(Poco::JSON::Object & metadata);

/// Checks CommitTableRequest `requirements`. Returns the reason of the first failed requirement, if any.
std::expected<void, String> checkTableRequirements(const Poco::JSON::Object & metadata, const Poco::JSON::Array & requirements);

/// Applies CommitTableRequest `updates` to `metadata` in place.
/// On exception, `metadata` may be partially updated.
void applyTableUpdatesToJSON(Poco::JSON::Object::Ptr metadata, const Poco::JSON::Array & updates, const String & current_metadata_location);

Poco::JSON::Object::Ptr buildMetadataFromStagedCreateCommit(const Poco::JSON::Array & updates);

/// Table location that the catalog assigned at create time: `metadata_location` without `/metadata/<file>`.
String tableLocationFromMetadataLocation(const String & metadata_location);

/// `<location>/metadata/v<N+1>-<random uuid><compression suffix>.metadata.json`, where N is parsed from the current file name.
String nextMetadataLocation(const String & current_metadata_location, const String & compression_suffix);

}
