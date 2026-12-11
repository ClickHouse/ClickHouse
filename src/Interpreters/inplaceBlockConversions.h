#pragma once

#include <Core/Names.h>
#include <Interpreters/Context_fwd.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Common/COW.h>
#include <Storages/ColumnDefault.h>

#include <functional>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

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
/// Return nullptr if no actions required.
std::optional<ActionsDAG> evaluateMissingDefaults(
    const Block & header,
    const NamesAndTypesList & required_columns,
    const ColumnsDescription & columns,
    ContextPtr context,
    bool save_unneeded_columns = true,
    bool null_as_default = false);

/// Finds the column of `columns` that owns the subcolumn `name` (the shortest prefix of `name` naming a column whose
/// type has the rest of `name` as a subcolumn, as the analyzer resolves it), and the name of the subcolumn inside it.
/// `ALIAS` columns are considered as well. The column `defined_column` (whose default expression contains the reference)
/// is chosen only if no other column owns the subcolumn, because a default expression cannot depend on its own column.
std::optional<std::pair<String, String>> tryGetColumnOwningSubcolumn(
    const ColumnsDescription & columns, const String & name, const String & defined_column);

/// The references of the default expression of the column `defined_column` to subcolumns of the columns of `columns`,
/// as pairs of the referenced name and the column that owns it (see `tryGetColumnOwningSubcolumn`). Identifiers bound to
/// aliases or lambda parameters of the expression itself, and identifiers naming a column exactly, are not references
/// to subcolumns.
std::vector<std::pair<String, String>> getReferencesToSubcolumns(
    const ASTPtr & expression, const ColumnsDescription & columns, const String & defined_column);

/// Tries to convert columns in block to required_columns
void performRequiredConversions(Block & block, const NamesAndTypesList & required_columns, ContextPtr context,
    const ColumnDefaults & column_defaults, bool forbid_default_defaults = false);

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

void fillMissingColumns(
    Columns & res_columns,
    size_t num_rows,
    const NamesAndTypesList & requested_columns,
    const NamesAndTypesList & available_columns,
    const NameSet & partially_read_columns,
    StorageSnapshotPtr storage_snapshot,
    const NameSet & missing_columns = {},
    bool share_nested_offsets = true,
    const NameSet & additional_available_columns = {});

/// Whether `fillMissingColumns` may leave `column` unfilled for `evaluateMissingDefaults`.
bool mayLeaveColumnToMissingDefaults(const StorageSnapshotPtr & storage_snapshot, const NameAndTypePair & column);

}
