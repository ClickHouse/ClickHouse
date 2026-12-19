#pragma once

#include <Common/DateLUT.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/DataDestinationType.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/KeyDescription.h>
#include <Interpreters/AggregateDescription.h>
#include <Storages/TTLMode.h>


namespace DB
{

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

/// Assignment expression in TTL with GROUP BY
struct TTLAggregateDescription
{
    /// Name of column in assignment
    /// x = sum(y)
    /// ^
    String column_name;

    /// Name of column on the right hand of the assignment
    /// x = sum(y)
    ///    ^~~~~~^
    String expression_result_column_name;

    /// Expressions to calculate the value of assignment expression
    ExpressionActionsPtr expression;

    /// The assignment expression before analysis and the columns it reads, to build the arguments of its aggregate functions
    ASTPtr expression_ast;
    NamesAndTypesList expression_source_columns;

    /// Calculates the arguments of the assignment's aggregate functions, e.g. `y * 2` in `x = sum(y * 2)`; nullptr if they have none.
    [[nodiscard]] ExpressionActionsPtr buildArgumentsExpression(const ContextPtr & context) const;

    TTLAggregateDescription() = default;
    TTLAggregateDescription(const TTLAggregateDescription & other);
    TTLAggregateDescription & operator=(const TTLAggregateDescription & other);
};

using TTLAggregateDescriptions = std::vector<TTLAggregateDescription>;

/// How a TTL expression parsed from an AST is validated, and which `variant_throw_on_type_mismatch` /
/// `dynamic_throw_on_type_mismatch` strictness the `Variant`/`Dynamic` function adaptors see while the
/// expression is *built* (with no compatible alternative at all, a strict build throws and a lenient one
/// resolves the result to constant NULL). The strictness is pinned per mode rather than taken from the
/// query context of the current thread, so the verdict on the stored metadata does not depend on which
/// caller happens to rebuild it.
enum class TTLValidationMode
{
    /// User DDL: full validation, and the expression builds strict - a lenient build produces a TTL whose
    /// result is a constant NULL and which therefore does nothing useful, and letting it through would only
    /// postpone the failure to the first strict rebuild (a default-settings INSERT, or a TTL merge under
    /// the background profile).
    Validate,

    /// User DDL with `allow_suspicious_ttl_expressions`: the validation is skipped and nothing is pinned -
    /// the escape hatch skips the TTL validator but does not override the session's mismatch policy, so the
    /// build reads the ambient settings exactly as any other expression build does.
    SkipValidation,

    /// Loading existing metadata (server start, ATTACH, metadata replicated from another replica): no
    /// validation, and the expression builds lenient, which is the superset - whatever a session managed
    /// to create must load again. Loading has no query context, so it would otherwise see the strict
    /// default and refuse to attach a table that was created leniently - i.e. the server would not start.
    Attach,
};

class PreparedSets;
using PreparedSetsPtr = std::shared_ptr<PreparedSets>;

struct ExpressionAndSets
{
    ExpressionActionsPtr expression;
    PreparedSetsPtr sets;
};

/// Common struct for TTL record in storage
struct TTLDescription
{
    TTLMode mode{};

    /// Expression part of TTL AST:
    /// TTL d + INTERVAL 1 DAY
    ///    ^~~~~~~~~~~~~~~~~~~^
    ASTPtr expression_ast;

    /// The columns the *built* expression reads at execution time. Constant folding can prune a column the
    /// AST refers to (`WHERE isNull(x)` over a non-`Nullable` `x` folds to `0`), so this list can be smaller
    /// than `expression_source_columns`. It is what the read planners (`MergeTask`, `getColumnDependencies`)
    /// must consume - reading the folded-out columns there would be wasted I/O.
    NamesAndTypesList expression_columns;

    /// The columns the stored AST refers to, taken from the syntax analysis *before* constant folding.
    /// Rebuilding the expression from the AST needs all of them to be available as source columns, even the
    /// ones the built expression no longer reads - so the rebuild must not use `expression_columns`.
    NamesAndTypesList expression_source_columns;

    /// Expression actions evaluated from AST
    [[nodiscard]] ExpressionAndSets buildExpression(const ContextPtr & context) const;

    /// Result column of this TTL expression
    String result_column;

    /// WHERE part in TTL expression
    /// TTL ... WHERE x % 10 == 0 and y > 5
    ///              ^~~~~~~~~~~~~~~~~~~~~~^
    ASTPtr where_expression_ast;

    /// Same split as `expression_columns` / `expression_source_columns`, for the WHERE part.
    NamesAndTypesList where_expression_columns;
    NamesAndTypesList where_expression_source_columns;

    [[nodiscard]] ExpressionAndSets buildWhereExpression(const ContextPtr & context) const;

    /// Name of result column from WHERE expression
    String where_result_column;

    /// Names of key columns in GROUP BY expression
    /// TTL ... GROUP BY toDate(d), x SET ...
    ///                  ^~~~~~~~~~~~^
    Names group_by_keys;

    /// SET parts of TTL expression
    TTLAggregateDescriptions set_parts;

    /// Aggregate descriptions for GROUP BY in TTL
    AggregateDescriptions aggregate_descriptions;

    /// The stored columns with the name of a part of this rule, so that evaluating the rule would use one in place of
    /// the other. Refused by `MergeTreeData::checkTTLExpressionNamesForCollision`.
    Names columns_named_like_expressions;

    /// Destination type, only valid for table TTLs.
    /// For example DISK or VOLUME
    DataDestinationType destination_type{};

    /// Name of destination disk or volume
    String destination_name;

    /// If true, do nothing if DISK or VOLUME doesn't exist .
    /// Only valid for table MOVE TTLs.
    bool if_exists = false;

    /// Codec name which will be used to recompress data
    ASTPtr recompression_codec;

    /// Parse TTL structure from definition. Able to parse both column and table TTLs.
    static TTLDescription getTTLFromAST(
        const ASTPtr & definition_ast,
        const ColumnsDescription & columns,
        ContextPtr context,
        const KeyDescription & primary_key,
        TTLValidationMode validation_mode,
        bool trust_recompression_codec = false);

    TTLDescription() = default;
    TTLDescription(const TTLDescription & other);
    TTLDescription & operator=(const TTLDescription & other);
};

/// Mapping from column name to column TTL
using TTLColumnsDescription = std::unordered_map<String, TTLDescription>;
using TTLDescriptions = std::vector<TTLDescription>;

/// Common TTL for all table. Specified after defining the table columns.
struct TTLTableDescription
{
    /// Definition. Include all parts of TTL:
    /// TTL d + INTERVAL 1 day TO VOLUME 'disk1'
    /// ^~~~~~~~~~~~~~~definition~~~~~~~~~~~~~~~^
    ASTPtr definition_ast;

    /// Unconditional main removing rows TTL. Can be only one for table.
    TTLDescription rows_ttl;

    /// Conditional removing rows TTLs.
    TTLDescriptions rows_where_ttl;

    /// Moving data TTL (to other disks or volumes)
    TTLDescriptions move_ttl;

    TTLDescriptions recompression_ttl;

    TTLDescriptions group_by_ttl;

    TTLTableDescription() = default;
    TTLTableDescription(const TTLTableDescription & other);
    TTLTableDescription & operator=(const TTLTableDescription & other);

    /// `trust_recompression_codec` keeps the checks of the expressions that `validation_mode` makes, but does not check the
    /// codec of `RECOMPRESS` against the settings of the query, for a stored TTL that an `ALTER` rebuilds without defining it
    /// again: the codec was accepted when the TTL was defined, as an unchanged column `CODEC` is not checked again.
    static TTLTableDescription getTTLForTableFromAST(
        const ASTPtr & definition_ast,
        const ColumnsDescription & columns,
        ContextPtr context,
        const KeyDescription & primary_key,
        TTLValidationMode validation_mode,
        bool trust_recompression_codec = false);

    /// Parse description from string
    static TTLTableDescription parse(
        const String & str,
        const ColumnsDescription & columns,
        ContextPtr context,
        const KeyDescription & primary_key,
        TTLValidationMode validation_mode);
};

/// Used by the fast path of `MATERIALIZE TTL` to decide whether a rows-TTL change can be applied by
/// merely shifting a part's stored TTL timestamps instead of rewriting the data. That is correct
/// only when the change adds the same constant number of seconds to every row's expiry time, i.e.
/// when `new_ttl(row) - old_ttl(row)` does not depend on the row.
///
/// The old rows TTL is given as its serialized expression string, as stored in the part's TTL info
/// fingerprint (see `getRowsTTLExpressionFingerprint`). It is parsed - a fingerprint that does not parse
/// means a corrupt `ttl.txt` and the exception propagates - but it is deliberately never resolved against
/// the table's columns nor evaluated: only its shape is compared with `new_ttl`. An expression naming a
/// column the table no longer has therefore yields `std::nullopt` (fall back) instead of an error.
///
/// This proves that condition structurally: both expressions must be the same single date/time column
/// shifted by constant fixed-length intervals (`col`, `col + INTERVAL N DAY`, `col - toIntervalHour(N)`,
/// ...), so each expression is exactly `column + constant seconds` and the delta is the difference of
/// the two constants. Day/week intervals are additionally accepted only when the relevant time zone
/// (the column's one for `DateTime`/`DateTime64`, the server's one for `Date`/`Date32`) has a fixed
/// offset from UTC, because `addDays` preserves the local wall-clock time across DST transitions and
/// is not a constant number of seconds otherwise.
///
/// `old_ttl_min` and `old_ttl_max` are the part's stored bounds of the old rows TTL. The arithmetic of the
/// date/time types is only a plain addition of seconds within their domain - `DateTime` and `Date` wrap
/// around, `DateTime64` ticks overflow, and day/week arithmetic saturates at the boundary of the calendar -
/// so the delta is accepted only when every intermediate result of both expressions provably stays within
/// that domain for every row of the part.
///
/// Returns the constant delta in seconds, or `std::nullopt` when the delta is not provably constant
/// (several referenced columns, calendar month/year intervals, non-literal intervals, arbitrary
/// functions, DST-sensitive day/week intervals, or an unsupported result type). A `std::nullopt` result
/// means the fast path must not be used and the caller must fall back to a regular `MATERIALIZE TTL`
/// rewrite. An input that is merely unoptimizable never throws - it yields `std::nullopt`; the one thing
/// that does throw is a fingerprint that does not parse, which is not an unoptimizable TTL but a corrupt
/// part.
std::optional<time_t> tryComputeConstantTTLDelta(
    const String & old_ttl_expression, const TTLDescription & new_ttl, const DateLUTImpl & date_lut,
    time_t old_ttl_min, time_t old_ttl_max);

/// The rows-TTL expression a part's stored TTL timestamps were computed under, as recorded next to them in
/// `ttl.txt` (see `MergeTreeDataPartTTLInfos::table_ttl_expression`). Since the only reader is the fast
/// `MATERIALIZE TTL` path, which parses it back to prove its shift, this records only what that path could
/// accept: an expression of the shape `tryComputeConstantTTLDelta` recognizes, formatted (rather than
/// `TTLDescription::result_column`, the expression's `getColumnName`, which writes identifiers raw and so
/// would not round-trip a column name that needs quoting). Returns an empty string - meaning "unknown", the
/// same as no fingerprint at all - for any other expression.
String getRowsTTLExpressionFingerprint(const TTLDescription & rows_ttl);

/// The name of the time zone whose semantics a part's stored rows-TTL timestamps depend on. It is the
/// column's time zone when the TTL reads a single `DateTime`/`DateTime64` column (`addDays` preserves the
/// local wall-clock time, so the shift it produces is a property of that zone) and the server time zone
/// otherwise (a `Date`/`Date32` TTL result is turned into a timestamp with the current `DateLUT` instance).
///
/// The fast `MATERIALIZE TTL` path records this next to the part's TTL expression fingerprint and requires it to
/// still match, because neither the expression text nor the part's column type pins the zone down:
/// `DataTypeDateTime::equals` ignores the time zone, `DataTypeDateTime64::equals` compares only the scale,
/// and the server time zone is not part of the table metadata at all. Without it, a part written under one
/// zone could be shifted by a delta proven under another one.
String getRowsTTLTimeZoneFingerprint(const TTLDescription & rows_ttl, const DateLUTImpl & date_lut);

}
