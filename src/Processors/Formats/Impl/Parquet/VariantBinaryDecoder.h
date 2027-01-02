#pragma once

#include <Columns/IColumn.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Exception.h>
#include <Common/checkStackSize.h>
#include <DataTypes/IDataType.h>
#include <Formats/FormatSettings.h>

#include <array>
#include <map>
#include <memory>
#include <optional>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace DB::ErrorCodes
{
    extern const int TOO_DEEP_RECURSION;
}

namespace DB::Parquet::VariantReader
{

inline void checkVariantReadDepth(const FormatSettings & format_settings, size_t depth)
{
    /// `max_parser_depth` == 0 means unlimited (matching the SQL parser). A large `max_parser_depth`
    /// does not bound the recursion by the stack size either, so `checkStackSize` is always checked.
    checkStackSize();

    if (format_settings.max_parser_depth == 0)
        return;

    if (depth > format_settings.max_parser_depth)
    {
        throw Exception(
            ErrorCodes::TOO_DEEP_RECURSION,
            "Maximum parse depth ({}) exceeded while decoding `Parquet` `VARIANT`. Consider raising `max_parser_depth` setting.",
            format_settings.max_parser_depth);
    }
}

struct VariantMetadata
{
    VectorWithMemoryTracking<std::string_view> strings;
    bool strings_sorted = false;
    /// An unsorted dictionary may repeat a string. Then this maps every field id to the first id of
    /// the same string, so that field ids are compared by name. Empty when all strings are unique.
    VectorWithMemoryTracking<UInt64> canonical_field_ids;

    [[nodiscard]] UInt64 canonicalFieldId(UInt64 field_id) const
    {
        return canonical_field_ids.empty() ? field_id : canonical_field_ids[field_id];
    }
};

VariantMetadata decodeMetadata(std::string_view metadata_blob, const FormatSettings & format_settings);

struct VariantMetadataCache
{
    const VariantMetadata & get(std::string_view metadata_blob, const FormatSettings & format_settings);

    UnorderedMapWithMemoryTracking<String, VariantMetadata> cache;
};

struct ParsedVariantPathStep
{
    /// The unescaped object key of this path component.
    String key;
};

struct ParsedVariantPath
{
    VectorWithMemoryTracking<ParsedVariantPathStep> steps;

    [[nodiscard]] bool empty() const
    {
        return steps.empty();
    }
};

/// Field ids of the unescaped key of one path component, as returned by `tryFindMetadataFieldId`
/// (the canonical id of the key). `exact_match_field_id` is set for the last component, whose value
/// is the result; `nested_key_field_id` is set for the other components, which are descended into.
struct ResolvedVariantPathStep
{
    std::optional<UInt64> exact_match_field_id;
    std::optional<UInt64> nested_key_field_id;
};

struct ResolvedVariantPath
{
    ParsedVariantPath parsed_path;
    VectorWithMemoryTracking<ResolvedVariantPathStep> steps;
};

struct ScalarExactValue
{
    enum class PrimitiveKind
    {
        None,
        UInt8,
        Int8,
        Int16,
        Int32,
        Int64,
        Float32,
        Float64,
        Date32,
        DateTime64,
        Time64,
        Decimal32,
        Decimal64,
    };

    DataTypePtr exact_type;
    ColumnPtr exact_column;
    size_t exact_row_num = 0;
    std::optional<std::string_view> exact_string_view;
    PrimitiveKind primitive_kind = PrimitiveKind::None;
    UInt64 primitive_bits = 0;
};

enum class ScalarExactPathStatus
{
    Missing,
    Null,
    Exact,
    Unsupported,
};

struct VariantValue
{
    enum class Kind
    {
        Null,
        ExactValue,
        Array,
        Object,
        Tuple,
    };

    Kind kind = Kind::Null;
    DataTypePtr exact_type;
    ColumnPtr exact_column;
    size_t exact_row_num = 0;
    std::optional<std::string_view> exact_string_view;
    ScalarExactValue::PrimitiveKind exact_primitive_kind = ScalarExactValue::PrimitiveKind::None;
    UInt64 exact_primitive_bits = 0;
    VectorWithMemoryTracking<VariantValue> array_elements;
    MapWithMemoryTracking<String, VariantValue> object_fields;
    VectorWithMemoryTracking<std::pair<String, VariantValue>> tuple_elements;

    [[nodiscard]] bool isNull() const { return kind == Kind::Null; }
    [[nodiscard]] bool isExactValue() const { return kind == Kind::ExactValue; }
    [[nodiscard]] bool isArray() const { return kind == Kind::Array; }
    [[nodiscard]] bool isObject() const { return kind == Kind::Object; }
    [[nodiscard]] bool isTuple() const { return kind == Kind::Tuple; }
    [[nodiscard]] bool isObjectLike() const { return isObject() || isTuple(); }

    void clear()
    {
        kind = Kind::Null;
        exact_type.reset();
        exact_column.reset();
        exact_row_num = 0;
        exact_string_view.reset();
        exact_primitive_kind = ScalarExactValue::PrimitiveKind::None;
        exact_primitive_bits = 0;
        array_elements.clear();
        object_fields.clear();
        tuple_elements.clear();
    }
};

struct DecodedVariantValue
{
    VariantValue value;
};

struct MetadataState
{
    bool metadata_is_shared_across_rows = true;
    /// False when the `metadata` column is inside an array, so its rows are array elements rather
    /// than rows of the row subgroup, and the `PREWHERE` row filter does not apply to them.
    bool rows_are_subgroup_rows = true;

    ColumnPtr metadata_column_holder;
    VectorWithMemoryTracking<std::optional<std::string_view>> metadata_values;
    std::optional<VariantMetadata> shared_metadata_storage;
    VariantMetadataCache metadata_cache;
    VectorWithMemoryTracking<const VariantMetadata *> metadata_by_row;
};

struct ConvertedTypedValue
{
    bool present = false;
    bool is_empty_container = false;
    VariantValue value;
};

struct SourceState
{
    struct PerTypedOutputState
    {
        std::array<bool, 2> typed_value_rows_prepared {false, false};
        std::array<VectorWithMemoryTracking<ConvertedTypedValue>, 2> typed_value_rows_by_preserve;
    };

    std::shared_ptr<MetadataState> metadata_state;
    /// False when the rows of this source are array elements rather than rows of the row subgroup.
    bool rows_are_subgroup_rows = true;
    bool value_column_is_all_null = true;
    ColumnPtr value_column_holder;
    VectorWithMemoryTracking<std::optional<std::string_view>> value_values;

    /// Only for a nested `VARIANT` whose rows are elements of an enclosing repeated group and
    /// therefore do not line up 1:1 with `MetadataState::metadata_by_row`: the `metadata`
    /// dictionary of the top-level row that owns each of this source's rows. Empty when the rows
    /// map 1:1, or when the dictionary is shared across all rows (then it is resolved directly).
    VectorWithMemoryTracking<const VariantMetadata *> nested_metadata_by_row;

    UnorderedMapWithMemoryTracking<size_t, PerTypedOutputState> per_typed_output_state;
};

DecodedVariantValue decodeValue(const VariantMetadata & metadata, std::string_view value_blob, const FormatSettings & format_settings);
ParsedVariantPath parseVariantPath(std::string_view path, bool escape_dots_in_json_keys = true);
ResolvedVariantPath resolveVariantPath(const VariantMetadata & metadata, const ParsedVariantPath & path);
bool tryDecodeValueByPath(const VariantMetadata & metadata, std::string_view value_blob, const ParsedVariantPath & path, VariantValue & result, const FormatSettings & format_settings, size_t depth = 1);
bool tryDecodeValueByPath(const VariantMetadata & metadata, std::string_view value_blob, const ResolvedVariantPath & path, VariantValue & result, const FormatSettings & format_settings, size_t depth = 1);
/// Decode the value at `path` (following an already-resolved field-id path) but only when it
/// resolves to a plain scalar leaf. Returns `Exact`/`Null` and fills `result` (carrying the scalar
/// as a POD in `VariantValue::exact_primitive_kind` / `exact_primitive_bits`), `Missing` when the
/// path is absent, or `Unsupported` when the leaf is an object/array that the caller must decode
/// through the full tree path. Shares the generic `tryDecodeValueByPathGeneric` traversal; it merely
/// fast-exits at the leaf without materializing array/object members.
ScalarExactPathStatus tryDecodeScalarLeafByPath(
    const VariantMetadata & metadata,
    std::string_view value_blob,
    const ResolvedVariantPath & path,
    VariantValue & result,
    const FormatSettings & format_settings,
    size_t depth = 1);
/// Same as above with an empty path: decode `value_blob` directly when it is a plain scalar leaf.
ScalarExactPathStatus tryDecodeScalarLeaf(
    const VariantMetadata & metadata,
    std::string_view value_blob,
    VariantValue & result,
    const FormatSettings & format_settings,
    size_t depth = 1);
/// Collects the values of the fields `field_ids` of the object `value_blob`. Returns false when the value is not an
/// object: then no field is found, although a path can still go through the value (a path through an array is
/// projected to its elements).
bool collectObjectFieldSlicesByResolvedIds(
    const VariantMetadata & metadata,
    std::string_view value_blob,
    const VectorWithMemoryTracking<UInt64> & field_ids,
    VectorWithMemoryTracking<std::optional<std::string_view>> & result_slices,
    const FormatSettings & format_settings,
    size_t depth = 1);
std::optional<VariantValue> extractSubcolumnValue(const VariantValue & value, const ParsedVariantPath & path, const FormatSettings & format_settings, size_t depth = 1);
void fillVariantValueJSON(const VariantValue & value, String & out, const FormatSettings & format_settings);
VariantValue mergeValues(VariantValue base, const VariantValue & patch, const FormatSettings & format_settings);
MutableColumnPtr materializeExactValueColumn(const VariantValue & value, const FormatSettings & format_settings);
/// Insert one decoded scalar `VariantValue` directly into `column` (whose type must match
/// `value.exact_type`): a string view, a primitive POD, or a materialized/borrowed 1-row column.
void insertExactValueIntoColumn(IColumn & column, const VariantValue & value, const FormatSettings & format_settings);
bool isTypedArrayDefaultFiller(const ConvertedTypedValue & typed_value);
VariantValue mergeResidualValueWithTypedValue(
    DecodedVariantValue residual_value,
    const ConvertedTypedValue & typed_value,
    const FormatSettings & format_settings);

VectorWithMemoryTracking<ConvertedTypedValue> convertTypedColumnRange(
    const IColumn & column,
    const DataTypePtr & type,
    const VariantMetadata * const * metadata_by_row,
    size_t num_rows,
    size_t row_offset,
    const FormatSettings & format_settings,
    bool metadata_is_shared_across_rows,
    bool preserve_empty_containers_in_shared_metadata,
    std::optional<std::string_view> field_name,
    size_t depth = 1);

void insertValueIntoOutput(
    IColumn & output_column,
    const DataTypePtr & output_type,
    const VariantValue & value,
    const FormatSettings & format_settings);

void filterMetadataState(MetadataState & state, IColumnFilterView filter, size_t result_size_hint, const FormatSettings & format_settings);
void filterSourceState(SourceState & state, IColumnFilterView filter, size_t result_size_hint, const FormatSettings & format_settings);

}
