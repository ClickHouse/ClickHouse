#pragma once

#include <Processors/Formats/Impl/ArrowIPC/SchemaConverter.h>
#include "config.h"

#if USE_VORTEX

#include <Core/Block.h>
#include <Formats/FormatSettings.h>
#include <Processors/Formats/Impl/Vortex/VortexFFIHelpers.h>

#include <optional>
#include <string_view>
#include <Formats/ColumnNameMaps.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{
class ActionsDAG;
class RPNBuilderTreeNode;
class RPNBuilderFunctionTreeNode;
struct FormatTopKFilterInfo;
}

namespace DB::Vortex
{

/// How the comparisons of `filter` parse a string constant (see `ComparisonParams`): the settings of the query each was written
/// in, which a view or a subquery with its own `SETTINGS` does not share with the scan. Null unless all of them agree.
const FormatSettings * getComparisonFormatSettings(const ActionsDAG & filter);

/// Translates nodes of the query's filter `ActionsDAG` into Vortex filter expressions. Passing the
/// result to the scan lets it skip whole statistics zones instead of decoding them.
///
/// The converter expects the DAG to have gone through `ActionsDAGWithInversionPushDown` first: NOTs
/// are pushed into the atoms (`NOT (a < 5)` arrives as `a >= 5`), aliases are stripped, and a `not`
/// node survives only over functions that have no inverse.
///
/// Not every predicate can be translated, and a failed subtree is not an error: `tryConvert`
/// returns null and the caller leaves that part of the filter for ClickHouse, which reapplies the
/// full WHERE to the scan's result in any case. Because of that, a translation may be *widened* -
/// made to keep more rows than the predicate - but must never lose a row the query needs. Widening
/// is only sound while the subtree is in a positive position; under a `not` every node has to
/// translate exactly, which `allow_widening = false` enforces.
///
/// An atom translates only when the comparison provably means the same thing on both sides: the
/// column's header type and file type must describe the same ordered set of values, and the
/// constant must fit the file type exactly. Adding support for one more function is one entry in
/// the dispatch table; adding one more literal type is one case in the type matching and literal
/// building switches (usually backed by a `vortex_ffi_expr_literal_*` FFI builder).
class VortexExpressionConverter
{
public:
    /// `file_column_names` translates the filter's column names into the names the file and the
    /// header use, when the two differ (data lake schema evolution, e.g. after an Iceberg
    /// `RENAME COLUMN`). A filter column that is not in it is not in the file either. Null means the
    /// filter uses the file's names. `comparison_format_settings` are the settings a comparison of
    /// the query parses a string constant with (see `getComparisonFormatSettings`); null when unknown,
    /// and then such a constant is not pushed.
    VortexExpressionConverter(
        const Block & header_,
        const ArrowIPC::ArrowSchema & file_schema_,
        const FormatSettings & format_settings_,
        const FormatSettings * comparison_format_settings_,
        const ColumnNameMap * file_column_names_ = nullptr);

    /// Translates the subtree rooted at `node`, exactly or - in the positions where
    /// `allow_widening` permits - keeping at least every matching row. Returns null when the
    /// subtree cannot be translated. Throws on logical errors and on a failure in the library.
    [[nodiscard]] VortexExpressionPtr tryConvert(const RPNBuilderTreeNode & node, bool allow_widening) const;

    /// `column <= threshold` (`>=` for a descending sort) with the running threshold of the query's
    /// top-K, which the scan reads anew each time it evaluates the comparison. Returns null when the
    /// scan cannot compare the sort column exactly as the sort does.
    [[nodiscard]] VortexExpressionPtr tryConvertTopKThreshold(const FormatTopKFilterInfo & top_k_filter) const;

private:
    /// A column reference that passed every pushdown gate: it exists in both the header and the
    /// file, its null-ness is not substituted away, and - unless the caller opted out - the two
    /// types describe the same set of values. `cmp_type` is the header type with `Nullable` and
    /// `LowCardinality` peeled off; constants are converted into it before becoming literals.
    struct ResolvedColumn
    {
        VortexExpressionPtr expr;
        const ArrowIPC::ArrowField * field = nullptr;
        DataTypePtr cmp_type;
    };
    enum class TypeMatch
    {
        Required,
        /// For null checks: `IS NULL` does not compare values, so the value sets do not have to
        /// match, but the conversion from the file type must not turn a non-null value into NULL.
        NullPreserving,
    };
    [[nodiscard]] std::optional<ResolvedColumn> resolveColumn(const RPNBuilderTreeNode & node, TypeMatch type_match) const;

    /// Whether reading a non-null value of `arrow_type` as `cmp_type` always yields a non-null
    /// value. Not so for a string read as a nullable number, for example: a malformed string is
    /// cast to NULL, while the scan still sees the original non-null string.
    [[nodiscard]] bool conversionPreservesNulls(const DataTypePtr & cmp_type, const ArrowIPC::ArrowType & arrow_type) const;

    /// Whether the two types describe the same set of values. Only then does a comparison mean the
    /// same thing on both sides. `UInt64` in the header against `I64` in the file is the trap: the
    /// same bits, but a different order.
    [[nodiscard]] bool typesMatchForFilterPushdown(const DataTypePtr & cmp_type, const ArrowIPC::ArrowType & arrow_type) const;

    /// Builds a literal in the file column's own type. `value` is converted into `cmp_type` first,
    /// exactly or not at all. Returns null when the value does not fit, and the atom is then not
    /// pushed down. A floating-point zero always becomes `+0.0`, and `is_float_zero`, when given,
    /// tells whether the literal is such a zero.
    static VortexExpressionPtr makeLiteral(
        const ArrowIPC::ArrowType & file_type,
        const DataTypePtr & cmp_type,
        const Field & value,
        const DataTypePtr & value_type,
        bool * is_float_zero = nullptr);

    /// Vortex compares floating-point values in their total order, and equal only when the bits
    /// are: `-0.0` is less than `+0.0`, and `NaN` is greater (or, negative, less) than every
    /// number. ClickHouse compares them as IEEE 754 does: the zeros are equal, and every comparison
    /// with `NaN` but `notEquals` is false. Builds `column op literal` so that it keeps at least
    /// every row the ClickHouse comparison keeps: an equality with zero matches both zeros, a range
    /// bound at zero is taken on the side that includes both. A range comparison still lets `NaN`
    /// through, which is only a widening, so it is not pushed where `allow_widening` is false.
    [[nodiscard]] VortexExpressionPtr makeFloatComparison(
        const ResolvedColumn & column,
        FFI_VortexComparisonOperator op,
        VortexExpressionPtr literal,
        bool literal_is_zero,
        bool allow_widening) const;

    /// `column >= prefix AND column < firstStringThatIsGreaterThanAllStringsWithPrefix(prefix)`:
    /// exactly the strings starting with `prefix`. When the right bound does not exist or cannot
    /// become a literal, the range degrades to its left half - a widening, so it needs
    /// `allow_widening` unless the right bound is absent because no string is greater than the
    /// prefix (then the left half alone is still exact).
    [[nodiscard]] VortexExpressionPtr makePrefixRange(const ResolvedColumn & column, const String & prefix, bool allow_widening) const;

    /// The decoder throws `VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE` for a `DATE32` day number that does not
    /// fit the header type, and an atom on that column must not hide such a row by filtering it out
    /// before it is decoded. So the atom is widened to also keep every day outside the decodable
    /// range: those rows reach the decoder and throw as without the pushdown, while the zones that
    /// hold only decodable days are pruned as before. The same for the seconds of a timestamp that
    /// a `DateTime` header does not read as they are. Returns `atom` unchanged when the decoder
    /// cannot throw, and null when the widening is not allowed or the range is not known.
    [[nodiscard]] VortexExpressionPtr keepUndecodableRows(const ResolvedColumn & column, VortexExpressionPtr atom, bool allow_widening) const;

    using Handler = VortexExpressionPtr (VortexExpressionConverter::*)(const RPNBuilderFunctionTreeNode &, bool allow_widening) const;
    static const UnorderedMapWithMemoryTracking<std::string_view, Handler> & handlers();

    [[nodiscard]] VortexExpressionPtr convertAnd(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const;
    [[nodiscard]] VortexExpressionPtr convertOr(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const;
    [[nodiscard]] VortexExpressionPtr convertNot(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const;
    [[nodiscard]] VortexExpressionPtr convertComparison(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const;
    /// `empty(s)` and `notEmpty(s)` of a `String` column: `s = ''` and `s != ''`.
    [[nodiscard]] VortexExpressionPtr convertEmpty(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const;
    [[nodiscard]] VortexExpressionPtr convertIsNull(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const;
    [[nodiscard]] VortexExpressionPtr convertIsNotNull(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const;
    [[nodiscard]] VortexExpressionPtr convertIn(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const;
    [[nodiscard]] VortexExpressionPtr convertLike(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const;
    [[nodiscard]] VortexExpressionPtr convertNotLike(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const;
    [[nodiscard]] VortexExpressionPtr convertStartsWith(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const;

    /// A column standing on its own as the predicate, `WHERE flag`. Only a boolean file column may
    /// be handed to the scan as a filter of its own.
    [[nodiscard]] VortexExpressionPtr convertBareBooleanColumn(const RPNBuilderTreeNode & node) const;

    const Block & header;
    const ArrowIPC::ArrowSchema & file_schema;
    const FormatSettings & format_settings;
    const FormatSettings * comparison_format_settings;
    const ColumnNameMap * file_column_names;
};

}

#endif
