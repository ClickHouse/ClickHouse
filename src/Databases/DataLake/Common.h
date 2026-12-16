#pragma once

#include <Core/NamesAndTypes.h>
#include <Core/SettingsEnums.h>
#include <Core/Types.h>
#include <Poco/Dynamic/Var.h>

#include <optional>
#include <string_view>

namespace DataLake
{

String trim(const String & str);

/// Returned views point into `type_str`.
std::vector<std::string_view> splitTypeArguments(std::string_view type_str);

DB::DataTypePtr getType(std::string_view type_name, bool nullable, const String & prefix = "");

/// Converts Iceberg types to Glue/Hive strings; ClickHouse reads exact types from `metadata.json`.
String icebergTypeToGlueType(const Poco::Dynamic::Var & type);

/// Parse a string, containing at least one dot, into a two substrings:
/// A.B.C.D.E -> A.B.C.D and E, where
/// `A.B.C.D` is a table "namespace".
/// `E` is a table name.
std::pair<std::string, std::string> parseTableName(const std::string & name);

String constructTableLocation(
    const String & location_scheme,
    const String & storage_endpoint,
    const String & namespace_name,
    const String & table_name,
    DB::S3UriStyle uri_style = DB::S3UriStyle::AUTO);
std::optional<std::pair<std::string, std::string>> tryParseTableName(const std::string & name);

}
