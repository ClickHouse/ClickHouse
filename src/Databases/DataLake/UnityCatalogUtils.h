#pragma once
#include "config.h"

#include <Core/Types.h>
#include <Poco/JSON/Object.h>

namespace DataLake
{

/// Databricks deletes the data of a dropped `MANAGED` table and keeps the data of an `EXTERNAL` one, whatever the client
/// asks for. Throws unless `unity_table`, the Unity `GET /tables/<full_name>` response, is one of them and agrees with `delete_data`.
void checkUnityTableDrop(const Poco::JSON::Object::Ptr & unity_table, const String & namespace_name, const String & table_name, bool delete_data);

}

#if USE_PARQUET

#include <unordered_set>
#include <Poco/JSON/Array.h>

namespace DataLake
{

/// Delta schema fields -> Unity `ColumnInfo` array; `type_json` must match what the read path parses back.
Poco::JSON::Array::Ptr buildUnityColumnsFromDeltaSchema(const Poco::JSON::Array::Ptr & fields);

/// Body of `POST /tables` registering an external Delta table.
Poco::JSON::Object::Ptr buildUnityCreateTableBody(
    const String & catalog_name,
    const String & schema_name,
    const String & table_name,
    const String & storage_location,
    Poco::JSON::Array::Ptr columns);

/// The key is present and its value is not null or empty.
bool hasValueAndItsNotNone(const std::string & value, const Poco::JSON::Object::Ptr & object);

/// `securable_kind` and `data_source_format` values that the Delta-only Unity catalog accepts.
inline const std::unordered_set<std::string> UNITY_DELTA_SECURABLE_KINDS = {"TABLE_DELTA", "TABLE_DELTA_EXTERNAL"};
inline constexpr auto UNITY_DELTA_DATA_SOURCE_FORMAT = "DELTA";

/// The rule of the Delta-only Unity catalog for a Delta table.
/// `securable_kind` and `data_source_format` must name Delta when present. At least one must be present.
bool isUnityDeltaTable(const Poco::JSON::Object::Ptr & table_json);

/// Whether a `GET /schemas` entry belongs to catalog `catalog_name`. Unity stores names in lowercase.
bool isUnitySchemaOfCatalog(const Poco::JSON::Object::Ptr & schema_info, const String & catalog_name);

/// Throws if a listing returns a `next_page_token` it already returned, which would repeat pages forever.
void checkUnityPageTokenIsNew(std::unordered_set<String> & seen_tokens, const String & token, const String & listing);

}

#endif
