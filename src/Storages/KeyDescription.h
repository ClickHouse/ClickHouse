#pragma once

#include <Core/Block.h>
#include <Core/Names.h>
#include <Common/SettingsChanges.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/VirtualColumnsDescription.h>

#include <optional>

namespace DB
{

class ColumnsDescription;
struct Settings;
class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

class IAST;
class ActionsDAG;

/// The result settings (see `FunctionResultSetting`) that apply to a subexpression of a key, with the values the key was built with.
struct ResultSettingsOfExpression
{
    /// The name of the subexpression in the key expression: the function that declares the settings, or, if it has no node there
    /// (folded into a constant, or inside a lambda), the closest expression around it that has one.
    String expression;
    SettingsChanges settings;
};

/// Adds the result settings that apply to the functions called in `ast`, the expression of `dag`, with their values in `settings`.
void collectResultSettings(
    const IAST & ast, const ActionsDAG & dag, const ContextPtr & context, std::vector<ResultSettingsOfExpression> & result_settings);

/// The same, merged for the whole expression.
void collectResultSettings(const IAST & ast, const ActionsDAG & dag, const ContextPtr & context, SettingsChanges & result_settings);

/// Whether `settings` sets any of `result_settings` to another value.
bool resultSettingsChanged(const SettingsChanges & result_settings, const Settings & settings);

/// Common structure for primary, partition and other storage keys
struct KeyDescription
{
    /// User defined AST in CREATE/ALTER query. This field may be empty, but key
    /// can exists because some of them maybe set implicitly (for example,
    /// primary key in merge tree can be part of sorting key)
    ASTPtr definition_ast;

    /// ASTExpressionList with key fields, example: (x DESC, toStartOfMonth(date))).
    ASTPtr expression_list_ast;

    /// Expression from expression_list_ast created by ExpressionAnalyzer. Useful,
    /// when you need to get required columns for key, example: a, date, b.
    ExpressionActionsPtr expression;

    /// Sample block with key columns (names, types, empty column)
    Block sample_block;

    /// Column names in key definition, example: x, toStartOfMonth(date), a * b.
    Names column_names;

    /// Indicator of key column being sorted reversely, example: x DESC, y -> {1, 0}.
    std::vector<bool> reverse_flags;

    /// Types from sample block ordered in columns order.
    DataTypes data_types;

    /// Additional key columns added by storage type. Never change after
    /// initialization with non empty value. Not stored in definition_ast,
    /// but added to expression_list_ast and all its derivatives.
    NamesAndTypesList additional_columns;

    /// The result settings of the subexpressions of the key, see `ResultSettingsOfExpression`. Null without any, to keep the
    /// metadata small.
    std::unique_ptr<std::vector<ResultSettingsOfExpression>> result_settings;

    /// ID of this specific order by key, make sense for engines which allow to change sorting key
    /// for example Iceberg.
    std::optional<Int32> sort_order_id;

    /// Parse key structure from key definition. Requires all columns available
    /// in storage. Can contain additional columns defined by storage type (like
    /// Version column in VersionedCollapsingMergeTree) or virtual columns
    /// (like `_block_number` for MergeTreeQueue).
    /// `hint_columns` restricts the `maybe you meant` suggestions for an unknown identifier in the key to
    /// these names, for a caller whose subsequent check accepts only a part of the columns (@sa
    /// `TreeRewriterResult::hint_columns`). Unset means every column, subcolumn and virtual column
    /// the key is analyzed over is a candidate.
    static KeyDescription getKeyFromAST(
        const ASTPtr & definition_ast,
        const ColumnsDescription & columns,
        const VirtualColumnsDescription & virtuals,
        const ContextPtr & context,
        const NamesAndTypesList & additional_columns = {},
        const std::optional<Names> & hint_columns = {});

    /// Build a primary key description from an explicit PRIMARY KEY. The PRIMARY KEY names a
    /// prefix of the sorting key but cannot express per-column directions (`DESC`); the physical
    /// order of the named columns is defined by ORDER BY, so the directions are inherited from the
    /// sorting key. An implicitly defined primary key is built from the ORDER BY AST itself and
    /// carries the directions naturally.
    static KeyDescription getPrimaryKeyFromAST(
        const ASTPtr & definition_ast,
        const KeyDescription & sorting_key,
        const ColumnsDescription & columns,
        const VirtualColumnsDescription & virtuals,
        const ContextPtr & context);

    /// Build an empty key description. It's different from the default constructor with some
    /// additional initializations.
    static KeyDescription buildEmptyKey();

    /// Throws BAD_ARGUMENTS if the definition has an alias at any depth outside a subquery.
    static void checkNoAlias(const IAST * definition_ast, std::string_view clause);

    /// Recalculate all expressions and fields for key with new columns without
    /// changes in constant fields. Just wrapper for static methods.
    void recalculateWithNewColumns(
        const ColumnsDescription & new_columns,
        const VirtualColumnsDescription & virtuals,
        const ContextPtr & context);

    /// Recalculate all expressions and fields for key with new ast without
    /// changes in constant fields. Just wrapper for static methods.
    void recalculateWithNewAST(
        const ASTPtr & new_ast,
        const ColumnsDescription & columns,
        const VirtualColumnsDescription & virtuals,
        const ContextPtr & context,
        const std::optional<Names> & hint_columns = {});

    [[nodiscard]] ASTPtr getOriginalExpressionList() const;

    /// The subexpressions of the key for which `settings` sets a result setting to another value than the key was built with, and
    /// the subexpressions computed from them. A query computes them differently than the stored values, so they must not be
    /// matched by name. Other subexpressions, e.g. `lower(s)` shared by another key column, stay usable.
    [[nodiscard]] NameSet getExpressionsWithChangedResultSettings(const Settings & settings) const;

    KeyDescription() = default;

    /// We need custom copy constructors because we don't want
    /// unintentionaly share AST variables and modify them.
    KeyDescription(const KeyDescription & other);
    KeyDescription & operator=(const KeyDescription & other);

    /// Substitute modulo with moduloLegacy. Used in KeyCondition to allow proper comparison with keys.
    static bool moduloToModuloLegacyRecursive(ASTPtr node_expr);

    /// Parse description from string
    static KeyDescription parse(
        const String & str,
        const ColumnsDescription & columns,
        const VirtualColumnsDescription & virtuals,
        const ContextPtr & context,
        bool allow_order);
};

}
