#pragma once

#include <Columns/IColumn_fwd.h>
#include <base/types.h>

#include <optional>


namespace DB
{

class DataTypeVariant;

/// Resolves the constant type name passed as the second argument of `variantElement` or `tupleElement`
/// into the global discriminator of the corresponding alternative of `variant_type`.
/// Type names are normalized through `DataTypeFactory`, so aliases are accepted.
/// If the alternative does not exist, throws when `argument_size == 2` (no default value), otherwise returns `std::nullopt`.
std::optional<size_t> getVariantGlobalDiscriminator(
    const String & function_name, const ColumnPtr & index_column, const DataTypeVariant & variant_type, size_t argument_size);

}
