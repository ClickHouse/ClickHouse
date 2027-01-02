#pragma once

#include <string>
#include <Core/Names.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/ColumnsDescription.h>


namespace DB
{

class Context;
struct Settings;

struct DataTypeValidationSettings
{
    DataTypeValidationSettings() = default;

    explicit DataTypeValidationSettings(const Settings & settings);

    bool allow_suspicious_low_cardinality_types = true;
    bool allow_suspicious_fixed_string_types = true;
    bool allow_suspicious_variant_types = true;
    bool allow_suspicious_aggregate_function_version_0 = true;
    bool validate_nested_types = true;
    bool enable_time_time64_type = true;
    bool enable_nullable_tuple_type = true;
    /// Refuse a type whose name `DataTypeFactory::get` would not read back because it is nested too deep.
    bool validate_type_name_depth = false;
};

void validateDataType(const DataTypePtr & type, const DataTypeValidationSettings & settings);

/// Throws if an `AggregateFunction` type inside `type` uses a function that `settings` forbid, see `IAggregateFunction::checkAllowedBySettings`.
/// For a type chosen for storage by a fresh definition (`CREATE`, `ALTER`), not for types of already stored data.
void validateAggregateFunctionTypes(const DataTypePtr & type, const Settings & settings);

/// Marks `context` as the context of a stored definition (a default, a projection, a TTL), which was checked against the settings of
/// the query that defined it, so that the aggregates in it are not checked against the settings of the current query
/// (`IAggregateFunction::checkAllowedBySettings`). The settings and the query context are kept: the expression may read them.
void markContextForStoredDefinition(const ContextMutablePtr & context);

/// A copy of `context` with `markContextForStoredDefinition` applied.
ContextMutablePtr createContextForStoredDefinition(const ContextPtr & context);

/// Parses a common argument for table functions such as table structure given in string
[[nodiscard]] ColumnsDescription parseColumnsListFromString(const std::string & structure, const ContextPtr & context);

bool tryParseColumnsListFromString(const std::string & structure, ColumnsDescription & columns, const ContextPtr & context, String & error);

/// Storage columns of `columns` read by the `DEFAULT` of `column`; a subcolumn read is a read of its storage column. The first
/// argument of `dictGet`/`joinGet` and the right operand of `IN` name a dictionary, table or set unless they are a column.
NameSet getStorageColumnsReadByDefault(const ColumnsDescription & columns, const ColumnDescription & column);

/// Replaces each read of a column of `insertion_columns` that is not in `written_columns`, in the `DEFAULT`s of
/// `structure_hint`, with the value the insertion table computes for that column. Nothing is replaced when these `DEFAULT`s
/// or the expressions of the read columns define an expression alias, when a lambda argument would capture a name in a value,
/// or when the values have more than `max_expanded_ast_elements` elements.
/// A `DEFAULT` that `removeMisboundDefaultsFromStructureHint` would remove because of a value is left as it is.
void inlineUnwrittenColumnsInStructureHint(
    ColumnsDescription & structure_hint, const NameToNameSetMap & insertion_columns_by_hint_column,
    const ColumnsDescription & insertion_columns, const Names & written_columns, const ContextPtr & context);

/// Removes the `DEFAULT` of each column of `structure_hint` that reads a column of `insertion_columns` by a name the hint
/// gives to other insertion table columns.
void removeMisboundDefaultsFromStructureHint(
    ColumnsDescription & structure_hint, const NameToNameSetMap & insertion_columns_by_hint_column, const ColumnsDescription & insertion_columns);

/// Names and types of `columns`, plus each `DEFAULT` without secret arguments that the nodes can evaluate from them.
String getStructureToSend(const ColumnsDescription & columns, const ColumnsDescription * insertion_columns);

}
