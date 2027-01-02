#pragma once

#include <Core/Names.h>
#include <DataTypes/IDataType_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Common/COW.h>
#include <Storages/ColumnDefault.h>

#include <functional>
#include <memory>
#include <optional>
#include <string_view>

namespace DB
{

class Block;
class NamesAndTypesList;
struct NameAndTypePair;
class ColumnsDescription;

class IColumn;
using ColumnPtr = COW<IColumn>::Ptr;
using Columns = std::vector<ColumnPtr>;

struct StorageSnapshot;
using StorageSnapshotPtr = std::shared_ptr<StorageSnapshot>;

class ActionsDAG;

/// The default expressions the reader has to evaluate for the `required_columns` that `header` does not provide (the
/// defaults of the columns a default reads included), resolved by the analyzer against a table of `header`'s columns,
/// exactly as `evaluateMissingDefaults` resolves them before building its actions. Every object a default refers to
/// (a dictionary, a `Join` table) is resolved on the way. Return nullptr if nothing has to be evaluated.
QueryTreeNodePtr resolveMissingDefaults(
    const Block & header,
    const NamesAndTypesList & required_columns,
    const ColumnsDescription & columns,
    ContextPtr context,
    bool null_as_default = false);

/// Create actions which adds missing defaults to block according to required_columns using columns description
/// or substitute NULL into DEFAULT value in case of INSERT SELECT query (null_as_default) if according setting is 1.
/// A missing member of a `Nested` structure in `nested_sizes_sources` takes the sizes from its source.
/// Return nullptr if no actions required.
std::optional<ActionsDAG> evaluateMissingDefaults(
    const Block & header,
    const NamesAndTypesList & required_columns,
    const ColumnsDescription & columns,
    ContextPtr context,
    bool save_unneeded_columns = true,
    bool null_as_default = false,
    const NameToNameMap & nested_sizes_sources = {});

/// Columns that the default of `column_name` reads: directly, through a subcolumn, or through columns absent from
/// `available_columns`, whose defaults are inlined into the evaluation.
NameSet getColumnsReadByDefault(
    const String & column_name, const ColumnsDescription & columns, const ColumnDefaults & column_defaults, const Block & available_columns);

/// For each `Nested` structure with no member in `block`, the member of `required_columns` with a `DEFAULT` or
/// `MATERIALIZED` expression whose array sizes its members without a default take. The source must not read the
/// missing members without a default, also through the default of a column in `block` that `null_as_default` evaluates.
/// A structure that any default reads as a whole gets no source.
NameToNameMap getNestedSizesSources(
    const Block & block, const NamesAndTypesList & required_columns, const ColumnsDescription & columns, bool null_as_default);

/// Adds a default to `Nested` members in `header` without one, sized by a member that has one, see `getNestedSizesSources`.
void addNestedSizesDefaults(ColumnsDescription & columns, const Block & header);

/// Whether the conversion of a column from `type_from` to `type_to` replaces its NULL values with the default.
bool conversionReplacesNullsWithDefault(const DataTypePtr & type_from, const DataTypePtr & type_to);

/// Whether the conversion of a column replaces NULL values of its subcolumn with the default, or fails on them.
bool conversionReplacesNullsWithDefault(const DataTypePtr & type_from, const DataTypePtr & type_to, std::string_view subcolumn_name);

/// The longest prefix of a subcolumn of a column of type `type_in_table`, stored as `type_in_part`, that can be read from the
/// part and converted to its type in the table with `CAST` on its own: the subcolumn then has the value it has in the whole
/// column converted by `performRequiredConversions`. The rest of the subcolumn is extracted from the converted prefix.
struct ConvertibleSubcolumnPrefix
{
    /// The prefix of the subcolumn name in the table. Empty: the whole column is read and converted.
    String in_table;
    /// The same prefix in the part; it differs for a `Tuple` element matched by position.
    String in_part;
    /// The subcolumn of the prefix. Empty: the prefix is the requested subcolumn.
    String rest;

    [[nodiscard]] bool isWholeSubcolumn(std::string_view subcolumn_name) const { return in_table == subcolumn_name; }
};

/// `max_prefix_size` limits the prefix to one not longer than it, to read the subcolumn of all parts from the same prefix.
ConvertibleSubcolumnPrefix getConvertibleSubcolumnPrefix(
    const DataTypePtr & type_in_part,
    const DataTypePtr & type_in_table,
    std::string_view subcolumn_name,
    std::optional<size_t> max_prefix_size = {});

/// Tries to convert columns in block to required_columns
void performRequiredConversions(Block & block, const NamesAndTypesList & required_columns, ContextPtr context,
    const ColumnsDescription & columns, bool forbid_default_defaults = false);

/// Of `column_names`, the ones a read can fill from a `DEFAULT` that calls a non-deterministic function, such as `rand64`,
/// itself or through the defaults of the columns it reads. Two reads of a part that lacks such a column fill it with
/// different values. A subcolumn is filled together with its column. A read fills a column from its default only in some
/// parts, such as the ones that lack it, which `is_filled_from_default_in_some_part` tells for a column of storage: the
/// defaults of the others are not looked at, so that a column that every part stores, such as one with
/// `DEFAULT generateUUIDv4()`, is not taken as one.
NameSet getNonDeterministicDefaults(
    const Names & column_names,
    const ColumnsDescription & columns,
    const std::function<bool(const String &)> & is_filled_from_default_in_some_part,
    ContextPtr context);

/// The arrays of `columns_without_sizes` take no sizes from the other arrays of the block.
void fillMissingColumns(
    Columns & res_columns,
    size_t num_rows,
    const NamesAndTypesList & requested_columns,
    const NamesAndTypesList & available_columns,
    const NameSet & partially_read_columns,
    StorageSnapshotPtr storage_snapshot,
    const NameSet & missing_columns = {},
    bool share_nested_offsets = true,
    const NameSet & additional_available_columns = {},
    const NameSet & columns_without_sizes = {},
    const NameSet & columns_extracted_from_source = {});

/// Whether `fillMissingColumns` may leave `column` unfilled for `evaluateMissingDefaults`.
bool mayLeaveColumnToMissingDefaults(const StorageSnapshotPtr & storage_snapshot, const NameAndTypePair & column);

}
