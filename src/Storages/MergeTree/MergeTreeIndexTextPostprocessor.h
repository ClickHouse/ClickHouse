#pragma once

#include <optional>
#include <string_view>
#include <absl/container/flat_hash_set.h>
#include <Columns/ColumnArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Columns/ColumnString.h>
#include <Core/NamesAndTypes.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>
#include <Parsers/IAST_fwd.h>

namespace DB
{

struct IndexDescription;

/// Drop set extracted from a filter-only `if(token IN/NOT IN (<string literals>), '', token)` postprocessor.
/// Lets the granule builder decide, once per distinct token, whether it is dropped - so dropped tokens never
/// build posting lists while each occurrence is still hashed only once.
struct MergeTreeIndexTextInlineFilter
{
    struct Hash { using is_transparent = void; size_t operator()(std::string_view s) const { return std::hash<std::string_view>{}(s); } };
    struct Eq   { using is_transparent = void; bool operator()(std::string_view a, std::string_view b) const { return a == b; } };
    absl::flat_hash_set<std::string, Hash, Eq> tokens;
    bool drop_on_match = true;
};

/// Postprocessor for text index tokens.
/// Applies a user-defined expression to each output token after tokenization.
/// Unlike the preprocessor which operates on entire column values before tokenization,
/// the postprocessor is always applied to output String tokens.
class MergeTreeIndexTextPostprocessor
{
public:
    MergeTreeIndexTextPostprocessor(ASTPtr expression_ast, const IndexDescription & index_description);

    /// Applies the postprocessor to all tokens in one batch execution.
    /// Tokens mapped to an empty string are removed.
    /// If no expression was provided, returns the tokens unchanged.
    [[nodiscard]] VectorWithMemoryTracking<String> processTokens(VectorWithMemoryTracking<String> tokens) const;

    /// Processes a flat ColumnString in which each row holds a single token
    /// (tokens of all documents are concatenated into one column, in order).
    /// The postprocessor expression is applied to the whole column in a single
    /// vectorized ExpressionActions execution. Returns a new ColumnString of
    /// transformed tokens, one per row, in the same order as the input.
    /// Preferred over processTokens because it amortizes expression-execution
    /// overhead over all tokens rather than paying it once per token.
    ColumnPtr processTokensBatch(const ColumnString * tokens) const;

    /// Processes a ColumnArray(String) where each row is an array of tokens for one document.
    /// The postprocessor expression is applied to all elements across the whole column in a
    /// single execution. Tokens mapped to an empty string by the postprocessor are dropped from
    /// their respective arrays. Returns a new ColumnArray(String) with updated offsets.
    ColumnPtr processTokensArrayBatch(const ColumnArray * tokens) const;

    [[nodiscard]] bool hasActions() const { return actions.has_value(); }

    /// The postprocessor is `lower`, `upper`, `lowerUTF8` or `upperUTF8` applied directly to the index column: every
    /// token survives it, only in another case.
    [[nodiscard]] bool isCaseConversion() const { return is_case_conversion; }

    /// Non-null when the postprocessor is an `if`/`multiIf(token IN/NOT IN (<string literals>), '', token)`
    /// filter, enabling the fast path (drop decided per distinct token, dropped tokens build no postings).
    [[nodiscard]] const MergeTreeIndexTextInlineFilter * getInlineFilter() const { return inline_filter ? &*inline_filter : nullptr; }

    /// Returns an ActionsDAG rewriting a haystack column into the Array(String) of postprocessed tokens
    /// the index stores: arrayMap(x -> postprocessor(x), tokens(col, '<tokenizer>')). Array(String)
    /// index columns are mapped directly (elements are already tokens). Only call when hasActions().
    /// `source_ast`, when set, is tokenized instead of `col_name`, so the caller can splice in the preprocessor expression.
    [[nodiscard]] ActionsDAG getOriginalActionsDAG(const String & col_name, const DataTypePtr & col_type, const String & tokenizer_description, const ASTPtr & source_ast = nullptr) const;

    /// __hasPhraseInTokenSequences(arrayMap(e -> arrayMap(x -> postprocessor(x), tokens(e, '<tokenizer>')), col), phrase_tokens).
    [[nodiscard]] ActionsDAG getPhraseActionsDAG(
        const String & col_name,
        const DataTypePtr & col_type,
        const String & tokenizer_description,
        const Array & phrase_tokens,
        const ASTPtr & source_ast = nullptr) const;

private:
    std::optional<ExpressionActions> actions;
    ASTPtr original_expression_ast;   ///< original AST before token-placeholder substitution
    Names index_expression_names;     ///< names of the index column in the original expression, see `getIndexExpressionNames`
    /// Cached to avoid repeated make_shared<DataTypeString>() allocations.
    DataTypePtr string_type;
    /// Set when the filter is an `IN`/`NOT IN` over string literals; enables the drop fast path.
    std::optional<MergeTreeIndexTextInlineFilter> inline_filter;
    bool is_case_conversion = false;
};

}
