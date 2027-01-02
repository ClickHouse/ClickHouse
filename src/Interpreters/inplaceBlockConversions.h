#pragma once

#include <Core/Names.h>
#include <Interpreters/Context_fwd.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Common/COW.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Storages/ColumnDefault.h>

#include <functional>
#include <memory>

namespace DB
{

class Block;
class NamesAndTypesList;
struct NameAndTypePair;
class ColumnsDescription;
struct ColumnDescription;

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

/// Finds the physical columns that the default of a column can read, so that the header given to `evaluateMissingDefaults`
/// for it holds those instead of all columns of the table. Must not outlive `columns`.
class ColumnsReadByDefaults
{
public:
    explicit ColumnsReadByDefaults(const ColumnsDescription & columns_);

    /// Inserts into `header` the physical columns other than `column_name` that its default can read, directly or through
    /// the expressions of the `ALIAS` and `EPHEMERAL` columns it names. When there are none, inserts a placeholder that
    /// binds no identifier, because the analyzer needs a non-empty table.
    void addColumnsReadByDefault(Block & header, const String & column_name, const ContextPtr & context) const;

private:
    const ColumnsDescription & columns;
    /// The analyzer binds an identifier only to a column whose first name part is one of the identifier's parts.
    UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<const ColumnDescription *>> columns_by_first_part;
};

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
    const NameSet & columns_without_sizes = {});

/// Whether `fillMissingColumns` may leave `column` unfilled for `evaluateMissingDefaults`.
bool mayLeaveColumnToMissingDefaults(const StorageSnapshotPtr & storage_snapshot, const NameAndTypePair & column);

}
