#pragma once

#include <DataTypes/IDataType.h>
#include <Interpreters/StorageID.h>
#include <Parsers/IAST_fwd.h>


namespace DB
{

/// The identifiers of time series: the type of the `id` column and the expression generating identifiers.
struct TimeSeriesID
{
    /// Returns the default type of the `id` column for a table of the specified version:
    /// a tuple of a hash of the metric name and a hash of all the tags.
    /// The versions before MIN_WITH_PLAIN_DEFAULT_ID keep the second component dictionary-encoded (see TimeSeriesVersion.h).
    /// `uuid_type_version` chooses the `UUID` type of the second component: `UUID2` under version 2 (the same way
    /// a bare `UUID` declared by the user is resolved), the historical `UUID` otherwise.
    static DataTypePtr getDefaultType(UInt64 version, UInt64 uuid_type_version);

    /// Builds the default expression generating identifiers of a given `id_type`
    /// (e.g. `reinterpretAsUUID(sipHash128(tags))` for `UUID`).
    /// Throws if there is no default expression for the type; `table_id` is used in the error message.
    static ASTPtr getDefaultExpression(const DataTypePtr & id_type, const StorageID & table_id);

    /// The same as `getDefaultExpression`, but returns null if there is no default expression for the type.
    static ASTPtr tryGetDefaultExpression(const DataTypePtr & id_type);

    /// Returns true if `id_generator` references the `all_tags` identifier
    /// (so that column needs to be populated at INSERT time).
    static bool expressionUsesAllTags(const ASTPtr & id_generator);
};

}
