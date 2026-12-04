#pragma once

#include <DataTypes/IDataType_fwd.h>

namespace DB
{

/// Validates that the data type is allowed in GROUP BY keys (and semantically equivalent
/// operations like window PARTITION BY). Throws ILLEGAL_COLUMN if Dynamic or Variant types
/// are found and allow_suspicious_types is false.
void validateGroupByKeyType(const DataTypePtr & key_type, bool allow_suspicious_types);

/// Additional validation for window PARTITION BY and ORDER BY keys only. GROUP BY keys must not
/// use it: aggregate function states are usable there, while a window is formed by sorting.
/// `clause` is interpolated into the error message.
void validateWindowKeyType(const DataTypePtr & key_type, std::string_view clause);

}
