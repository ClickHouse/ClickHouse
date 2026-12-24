#pragma once

#include <Core/Block.h>
#include <Core/NamesAndTypes.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/ExpressionActionsSettings.h>
#include <Parsers/IAST_fwd.h>

#include <optional>
#include <vector>


namespace DB
{

class ActionsDAG;
class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;
class FutureSetFromSubquery;
using FutureSetFromSubqueryPtr = std::shared_ptr<FutureSetFromSubquery>;

/// Analyze a standalone expression AST into ActionsDAG using the Analyzer framework.
/// This is the Analyzer equivalent of:
///   TreeRewriter(context).analyze(ast, columns) + ExpressionAnalyzer(ast, ...).getActionsDAG(add_aliases)
///
/// When add_aliases is true and project_result is true (default), the DAG projects
/// to only the expression columns.  When add_aliases is true but project_result is
/// false, aliases are added but source columns are preserved in the output — matching
/// the old ExpressionAnalyzer::getActionsDAG(true, false) behavior.
///
/// When build_subquery_sets is true (default), `IN (subquery)` sets are executed
/// eagerly while the DAG is built, so the resulting actions can be evaluated
/// standalone.  Callers that build the sets later themselves (e.g. constraint checks
/// via `VirtualColumnUtils::buildSetsForDAG` at insert time) must pass false: eagerly
/// executing a subquery here would run a nested pipeline that reports progress on the
/// outer query's context, which breaks the INSERT protocol handshake (a stray
/// `Progress` packet arrives before the sample block).
///
/// When `build_subquery_sets` is false and `unbuilt_subquery_sets` is not null, it receives the
/// unbuilt sets, for a caller that plans a step to build them (see `addDelayedCreatingSetsStep`).
ActionsDAG analyzeExpressionToActionsDAG(
    const ASTPtr & expression_ast,
    const NamesAndTypesList & available_columns,
    const ContextPtr & context,
    bool add_aliases = false,
    bool project_result = true,
    bool build_subquery_sets = true,
    std::vector<FutureSetFromSubqueryPtr> * unbuilt_subquery_sets = nullptr);

/// Same but returns ExpressionActionsPtr (wraps ActionsDAG in ExpressionActions).
ExpressionActionsPtr analyzeExpressionToActions(
    const ASTPtr & expression_ast,
    const NamesAndTypesList & available_columns,
    const ContextPtr & context,
    bool add_aliases = false,
    CompileExpressions compile_expressions = CompileExpressions::no,
    bool build_subquery_sets = true);

struct AnalyzedExpressionWithSampleBlock
{
    /// Full ExpressionActions: source columns are preserved alongside the expression
    /// results in the output, so callers can run `expression->execute(block)` to add
    /// the expression columns to an input block.
    ExpressionActionsPtr expression;
    /// Sample block of just the projected expression result columns (no source columns).
    Block sample_block;
};

/// Analyze a standalone expression AST and return both an `ExpressionActions` (with
/// source columns preserved) and a sample block of just the expression result columns.
///
/// Equivalent to calling `analyzeExpressionToActions(expr, columns, context)` and
/// `analyzeExpressionToActions(expr, columns, context, /*add_aliases=*/true)->getSampleBlock()`,
/// but the underlying DAG is built only once.  Avoids running `IN (subquery)` sets
/// twice via `buildSetInplace`, which the analyzer executes eagerly when the DAG is built.
///
/// `identifier_typo_hint_columns` restricts the `maybe you meant` suggestions for an unknown
/// identifier to these names, for a caller that resolves the expression over every available column
/// but whose own subsequent check accepts only a part of them (@sa `QueryAnalyzer`).
AnalyzedExpressionWithSampleBlock analyzeExpressionToActionsAndSampleBlock(
    const ASTPtr & expression_ast,
    const NamesAndTypesList & available_columns,
    const ContextPtr & context,
    CompileExpressions compile_expressions = CompileExpressions::no,
    const std::optional<Names> & identifier_typo_hint_columns = {});

/// The AST-style name of a constant with the literal spelling `spelling` and the type `type`: the
/// spelling itself if a literal with this spelling has this type, e.g. `1` for `1_UInt8`. Otherwise
/// the spelling alone would not identify the constant - `toUInt128(1)` is printed as `'1'`, a
/// `String` - so name it as a `_CAST` of the spelling to its type, which keeps a key subexpression
/// over a constant of one type from matching a predicate over a constant of another type.
/// With `keep_non_literal_spelling`, a spelling that is not a literal (`tuple(1)`, `__array_<hash>`) is kept as is.
String getConstantASTName(const String & spelling, const DataTypePtr & type, bool keep_non_literal_spelling = false);

}
