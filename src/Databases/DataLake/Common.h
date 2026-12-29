#pragma once

#include <Core/NamesAndTypes.h>
#include <Core/Types.h>
#include <Common/Logger.h>
#include <Parsers/IAST_fwd.h>
#include <Poco/Dynamic/Var.h>

#include <chrono>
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

std::optional<std::pair<std::string, std::string>> tryParseTableName(const std::string & name);

/// The expiration of vended credentials, in milliseconds since the epoch. An invalid one is logged and ignored: the credentials
/// are then refreshed only after the storage rejects them.
std::optional<std::chrono::system_clock::time_point> parseCredentialsExpiration(std::string_view milliseconds, const LoggerPtr & log);

/// Rewrites the S3 table arguments `url, user, password[, session_token]` of a database with `DB::addS3CredentialArguments`,
/// which writes the form that reads them as credentials,
/// and keeps the named arguments after them.
void rewriteS3CredentialArguments(DB::ASTs & engine_args);

}
