#pragma once

#include <string>
#include <Core/Names.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/ColumnsDescription.h>


namespace DB
{

class Context;
class IAST;
class ASTColumns;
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

/// Parses a common argument for table functions such as table structure given in string.
/// `validate_column_uuid_clauses` is set when this is a fresh table definition, so its user-written
/// `COLUMN_UUID` clauses are validated like outer column declarations; stored definitions skip it.
[[nodiscard]] ColumnsDescription parseColumnsListFromString(
    const std::string & structure, const ContextPtr & context, bool validate_column_uuid_clauses = false);

/// Parses only the declarations of a table-function structure string to validate its `COLUMN_UUID`
/// clauses, without resolving or validating column types.
void validateColumnUUIDClausesInStructure(const std::string & structure, const ContextPtr & context);

/// Removes `COLUMN_UUID` clauses from the structure argument of a table-function definition, evaluating
/// a constant-expression structure first. Other arguments, such as the data of `format`, are not modified.
void resetColumnUUIDsInTableFunctionStructure(IAST * ast_function, const ContextPtr & context);

/// Normalizes a specific positional structure argument of a fresh table-function definition whose schema
/// interpretation is already known from parsing. Removes `COLUMN_UUID` clauses and the ignored
/// `AUTO_INCREMENT` keyword so a reload under other settings keeps reading the argument as a schema.
void normalizeTableFunctionStructureArgument(
    IAST * ast_function, const ContextPtr & context, size_t argument_index);

/// Wraps a positional data argument of a fresh table-function definition that parses as a column declaration
/// list into a constant expression, so a reload under other settings cannot reinterpret the row as a schema.
void wrapTableFunctionDataArgumentIfSchemaLike(IAST * ast_function, size_t argument_index);

bool tryParseColumnsListFromString(
    const std::string & structure, ColumnsDescription & columns, const ContextPtr & context, String & error,
    bool validate_column_uuid_clauses = false);

/// Storage columns of `columns` read by the `DEFAULT` of `column`; a subcolumn read is a read of its storage column. The first
/// argument of `dictGet`/`joinGet` and the right operand of `IN` name a dictionary, table or set unless they are a column.
NameSet getStorageColumnsReadByDefault(const ColumnsDescription & columns, const ColumnDescription & column);

/// Removes the `DEFAULT` of each column of `structure_hint` that reads a column of `insertion_columns` by a name the hint
/// gives to other insertion table columns.
void removeMisboundDefaultsFromStructureHint(
    ColumnsDescription & structure_hint, const NameToNameSetMap & insertion_columns_by_hint_column, const ColumnsDescription & insertion_columns);

/// Names and types of `columns`, plus each `DEFAULT` without secret arguments that the nodes can evaluate from them.
String getStructureToSend(const ColumnsDescription & columns, const ColumnsDescription * insertion_columns);

}
