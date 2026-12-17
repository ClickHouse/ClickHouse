#pragma once

#include <Core/NamesAndTypes.h>
#include <Core/Types.h>

#include <string_view>

namespace DataLake
{

String trim(const String & str);

/// Returned views point into `type_str`.
std::vector<std::string_view> splitTypeArguments(std::string_view type_str);

DB::DataTypePtr getType(std::string_view type_name, bool nullable, const String & prefix = "");

/// Parse a string, containing at least one dot, into a two substrings:
/// A.B.C.D.E -> A.B.C.D and E, where
/// `A.B.C.D` is a table "namespace".
/// `E` is a table name.
std::pair<std::string, std::string> parseTableName(const std::string & name);

}
