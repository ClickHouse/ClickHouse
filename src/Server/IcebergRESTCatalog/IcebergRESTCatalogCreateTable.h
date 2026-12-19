#pragma once

#include <base/types.h>

#include <Poco/JSON/Object.h>

#include <map>
#include <set>

namespace DB::IcebergRESTCatalog
{

/// Catalog supports tables of format versions 2 and 3.
bool isSupportedFormatVersion(Int64 format_version);

/// Validates a table schema and sets its `type` to `struct`. Returns its field ids.
/// Some types need a table of format version 3.
std::set<Int64> validateSchema(Poco::JSON::Object::Ptr schema, Int64 format_version);

/// Builds the `metadata.json` of a new table from a CreateTableRequest. Throws `BAD_ARGUMENTS` for an invalid request.
/// `partition_spec` and `write_order` may be nullptr. Property `format-version` sets format version, 2 by default.
Poco::JSON::Object::Ptr buildInitialTableMetadata(
    const String & uuid,
    const String & location,
    Poco::JSON::Object::Ptr schema,
    Poco::JSON::Object::Ptr partition_spec,
    Poco::JSON::Object::Ptr write_order,
    std::map<String, String> properties);

}
