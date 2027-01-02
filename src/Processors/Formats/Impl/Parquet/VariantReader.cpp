#include <Processors/Formats/Impl/Parquet/VariantReader.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/Formats/Impl/Parquet/VariantUtils.h>

#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnsCommon.h>
#include <Common/Exception.h>
#include <Common/iota.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeVariant.h>
#include <Interpreters/castColumn.h>
#include <IO/ReadBufferFromString.h>


namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

namespace DB::Parquet::VariantReader
{

namespace
{

enum class OutputMode
{
    NullableString,
    Generic,
    Dynamic,
    Object,
};

std::optional<std::string_view> getNullableStringValue(const IColumn & column, size_t row_num);

class SequentialNullableStringAccessor
{
public:
    explicit SequentialNullableStringAccessor(const Reader::ColumnSubchunk & subchunk_)
        : subchunk(subchunk_)
    {
    }

    std::optional<std::string_view> get(size_t logical_row)
    {
        if (!subchunk.column)
            return std::nullopt;

        if (!subchunk.null_map)
            return getNullableStringValue(*subchunk.column, logical_row);

        const auto & null_map = assert_cast<const ColumnUInt8 &>(*subchunk.null_map).getData();
        if (null_map[logical_row])
            return std::nullopt;

        const auto & string_column = assert_cast<const ColumnString &>(*subchunk.column);
        auto data = string_column.getDataAt(physical_row);
        ++physical_row;
        return std::string_view(data.data(), data.size());
    }

private:
    const Reader::ColumnSubchunk & subchunk;
    size_t physical_row = 0;
};

bool nestedColumnHasDefaultsAtNulls(const ColumnNullable & nullable_column, const DataTypePtr & output_type)
{
    /// A column without a null map has no NULLs.
    const auto null_map = nullable_column.tryGetNullMapData();
    if (!null_map || memoryIsZero(null_map->data(), 0, null_map->size()))
        return true;

    auto default_column = output_type->createColumn();
    default_column->insertDefault();

    const auto & nested = nullable_column.getNestedColumn();
    for (size_t row = 0; row < null_map->size(); ++row)
    {
        if ((*null_map)[row] && nested.compareAt(row, 0, *default_column, 1) != 0)
            return false;
    }

    return true;
}

MutableColumnPtr materializeTypedValueFastPath(
    const ColumnPtr & typed_value_column,
    const DataTypePtr & typed_value_output_type,
    const DataTypePtr & output_type)
{
    if (typed_value_output_type->equals(*output_type))
        return IColumn::mutate(typed_value_column);

    const auto * nullable_type = typeid_cast<const DataTypeNullable *>(typed_value_output_type.get());
    const auto * nullable_column = typeid_cast<const ColumnNullable *>(typed_value_column.get());
    if (!nullable_type || !nullable_column || !nullable_type->getNestedType()->equals(*output_type))
        return {};

    if (nestedColumnHasDefaultsAtNulls(*nullable_column, output_type))
        return IColumn::mutate(nullable_column->getNestedColumnPtr());

    MutableColumnPtr result = output_type->createColumn();
    const auto & nested = nullable_column->getNestedColumn();
    for (size_t row = 0; row < typed_value_column->size(); ++row)
    {
        if (nullable_column->isNullAt(row))
            result->insertDefault();
        else
            result->insertFrom(nested, row);
    }

    return result;
}

MutableColumnPtr materializeNullableTypedValueAsLowCardinality(
    const ColumnPtr & typed_value_column,
    const DataTypePtr & typed_value_input_type,
    const DataTypePtr & output_type)
{
    const auto * output_low_cardinality = typeid_cast<const DataTypeLowCardinality *>(output_type.get());
    const auto * input_low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(typed_value_input_type.get());
    const auto * input_low_cardinality_column = typeid_cast<const ColumnLowCardinality *>(typed_value_column.get());
    if (output_low_cardinality && input_low_cardinality_type && input_low_cardinality_column)
    {
        const auto * input_nullable_dictionary = typeid_cast<const DataTypeNullable *>(input_low_cardinality_type->getDictionaryType().get());
        if (input_nullable_dictionary && input_nullable_dictionary->getNestedType()->equals(*output_low_cardinality->getDictionaryType()))
        {
            auto result = input_low_cardinality_column->cloneWithDefaultOnNull();
            return IColumn::mutate(std::move(result));
        }
    }

    const auto * input_nullable_type = typeid_cast<const DataTypeNullable *>(typed_value_input_type.get());
    const auto * nullable_column = typeid_cast<const ColumnNullable *>(typed_value_column.get());
    if (!output_low_cardinality || !input_nullable_type || !nullable_column)
        return {};

    if (!input_nullable_type->getNestedType()->equals(*output_low_cardinality->getDictionaryType()))
        return {};

    if (!nestedColumnHasDefaultsAtNulls(*nullable_column, output_low_cardinality->getDictionaryType()))
        return {};

    auto result = output_type->createColumn();
    auto & low_cardinality_column = assert_cast<ColumnLowCardinality &>(*result);
    low_cardinality_column.insertRangeFromFullColumn(nullable_column->getNestedColumn(), 0, nullable_column->size());
    return result;
}

MutableColumnPtr materializeDecodedNullableTypedValueFastPath(
    const ColumnPtr & typed_value_column,
    const DataTypePtr & typed_value_input_type,
    const DataTypePtr & output_type)
{
    const auto * nullable_type = typeid_cast<const DataTypeNullable *>(typed_value_input_type.get());
    const auto * nullable_column = typeid_cast<const ColumnNullable *>(typed_value_column.get());
    if (!nullable_type || !nullable_column || !nullable_type->getNestedType()->equals(*output_type))
        return {};

    /// The `Parquet` decoder expanded nullable primitives with defaults in nested null positions.
    return IColumn::mutate(nullable_column->getNestedColumnPtr());
}

std::optional<std::string_view> getNullableStringValue(const IColumn & column, size_t row_num)
{
    if (const auto * column_const = typeid_cast<const ColumnConst *>(&column))
        return getNullableStringValue(column_const->getDataColumn(), column_const->getDataColumn().size() == 1 ? 0 : row_num);

    if (const auto * nullable = typeid_cast<const ColumnNullable *>(&column))
    {
        if (nullable->isNullAt(row_num))
            return std::nullopt;

        const auto & nested = assert_cast<const ColumnString &>(nullable->getNestedColumn());
        auto data = nested.getDataAt(row_num);
        return std::string_view(data.data(), data.size());
    }

    const auto & string_column = assert_cast<const ColumnString &>(column);
    auto data = string_column.getDataAt(row_num);
    return std::string_view(data.data(), data.size());
}

size_t preserveModeIndex(bool preserve_empty_containers)
{
    return preserve_empty_containers ? 1 : 0;
}

size_t typedOutputCacheKey(const Reader::VariantSourceInfo & source_info)
{
    return source_info.typed_value_output_idx;
}

template <typename T>
void filterVectorInPlace(VectorWithMemoryTracking<T> & values, IColumnFilterView filter, size_t result_size_hint)
{
    if (values.empty())
        return;

    chassert(values.size() == filter.size());

    VectorWithMemoryTracking<T> filtered;
    filtered.reserve(result_size_hint);
    for (size_t row = 0; row < filter.size(); ++row)
    {
        if (filter[row])
            filtered.push_back(std::move(values[row]));
    }

    values = std::move(filtered);
}

void rebuildMetadataByRow(MetadataState & state, const FormatSettings & format_settings)
{
    state.shared_metadata_storage.reset();
    state.metadata_by_row.assign(state.metadata_values.size(), nullptr);
    state.metadata_is_shared_across_rows = true;

    std::optional<std::string_view> first_metadata;
    bool first_row = true;
    for (size_t row = 0; row < state.metadata_values.size(); ++row)
    {
        const auto & metadata = state.metadata_values[row];

        if (first_row)
        {
            first_metadata = metadata;
            first_row = false;
            continue;
        }

        if (metadata != first_metadata)
            state.metadata_is_shared_across_rows = false;
    }

    if (state.metadata_is_shared_across_rows)
    {
        if (first_metadata.has_value())
        {
            state.shared_metadata_storage.emplace(decodeMetadata(*first_metadata, format_settings));
            const VariantMetadata * shared_metadata = &*state.shared_metadata_storage;
            std::fill(state.metadata_by_row.begin(), state.metadata_by_row.end(), shared_metadata);
        }

        return;
    }

    for (size_t row = 0; row < state.metadata_values.size(); ++row)
    {
        if (state.metadata_values[row].has_value())
            state.metadata_by_row[row] = &state.metadata_cache.get(*state.metadata_values[row], format_settings);
    }
}

/// Map each of `num_rows` nested rows back to the `metadata` dictionary of the top-level row that
/// owns it. Nested `VARIANT` values (elements of a shredded array, and the values of a shredded
/// object inside one) share their enclosing top-level row's dictionary, so composing the array
/// offsets of every repeated level that `Reader::formOutputColumn` is currently inside, below the
/// repetition level of the `metadata` column, yields the element-to-top-level-row mapping. All of
/// these levels are composed even when an intermediate level happens to have as many rows as the
/// result: equal cardinality does not mean the rows map to themselves. Returns an empty vector when
/// the levels do not line up, in which case the caller reports malformed data rather than indexing
/// the wrong row's dictionary.
VectorWithMemoryTracking<const VariantMetadata *> buildNestedMetadataByRow(
    const Reader & reader,
    const Reader::RowSubgroup & row_subgroup,
    const Reader::VariantSourceInfo & source_info,
    const MetadataState & metadata_state,
    size_t num_rows)
{
    const auto & metadata_levels = reader.primitive_columns.at(source_info.metadata_primitive_idx).levels;
    const size_t metadata_rep = metadata_levels.empty() ? 0 : metadata_levels.back().rep;

    VectorWithMemoryTracking<size_t> owner_row(metadata_state.metadata_by_row.size());
    iota(owner_row.data(), owner_row.size(), size_t{0});

    for (const auto & level : row_subgroup.nested_array_offsets)
    {
        /// Skip the levels the `metadata` column itself repeats at.
        if (level.rep <= metadata_rep)
            continue;

        const auto & offsets = *level.offsets;
        if (offsets.size() != owner_row.size())
            return {};

        VectorWithMemoryTracking<size_t> element_owner_row(offsets.empty() ? 0 : offsets.back());
        size_t element = 0;
        for (size_t row = 0; row < offsets.size(); ++row)
            for (; element < offsets[row]; ++element)
                element_owner_row[element] = owner_row[row];

        owner_row = std::move(element_owner_row);
    }

    if (owner_row.size() != num_rows)
        return {};

    VectorWithMemoryTracking<const VariantMetadata *> result(num_rows);
    for (size_t row = 0; row < num_rows; ++row)
        result[row] = metadata_state.metadata_by_row[owner_row[row]];

    return result;
}

/// Resolve the `metadata` dictionary for a given output row. Nested values (e.g. array elements)
/// reuse their enclosing value's dictionary, so a consuming output can have more rows than
/// `metadata_by_row` (which is sized per top-level row). When the dictionary is shared across rows
/// it is identical for every nested row; otherwise `SourceState::nested_metadata_by_row` carries
/// the parent-row mapping built above.
const VariantMetadata * getRowMetadata(
    const MetadataState & state, const VectorWithMemoryTracking<const VariantMetadata *> & nested_metadata_by_row, size_t row)
{
    if (state.metadata_is_shared_across_rows)
        return state.shared_metadata_storage ? &*state.shared_metadata_storage : nullptr;
    if (row < nested_metadata_by_row.size())
        return nested_metadata_by_row[row];
    if (row >= state.metadata_by_row.size())
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Malformed `Parquet` `VARIANT`: nested row {} has no parent-row metadata mapping for non-shared `metadata`",
            row);
    return state.metadata_by_row[row];
}

const VariantMetadata * getRowMetadata(const SourceState & source_state, size_t row)
{
    return getRowMetadata(*source_state.metadata_state, source_state.nested_metadata_by_row, row);
}

const Reader::OutputColumnInfo * getTypedValueOutputInfo(const Reader & reader, const Reader::VariantSourceInfo & source_info)
{
    if (source_info.typed_value_output_idx == UINT64_MAX)
        return nullptr;

    return &reader.output_columns.at(source_info.typed_value_output_idx);
}

ColumnPtr getTypedValueColumn(
    Reader & reader,
    Reader::RowSubgroup & row_subgroup,
    const Reader::VariantSourceInfo & source_info,
    size_t num_rows)
{
    if (source_info.typed_value_output_idx == UINT64_MAX)
        return {};

    return reader.formOutputColumn(
        row_subgroup,
        source_info.typed_value_output_idx,
        num_rows,
        /*skip_cast=*/ true);
}

bool shouldPreserveEmptyContainers(
    const MetadataState & metadata_state,
    const Reader::OutputColumnInfo & output_info,
    const Reader::OutputColumnInfo * typed_value_output_info)
{
    return (metadata_state.metadata_is_shared_across_rows && metadata_state.metadata_by_row.size() == 1)
        || output_info.variant_preserve_empty_typed_fields
        || (typed_value_output_info && typed_value_output_info->variant_preserve_empty_typed_fields);
}

/// True when every one of the first `num_rows` rows has a resolved metadata dictionary. The columnar
/// fast paths require this: a null-metadata row with a non-null payload is malformed (the per-row
/// path reports it), so they only run when no row is missing metadata.
bool allRowsHaveMetadata(const SourceState & state, size_t num_rows)
{
    if (!state.metadata_state)
        return false;

    const auto & metadata_by_row
        = state.nested_metadata_by_row.size() == num_rows ? state.nested_metadata_by_row : state.metadata_state->metadata_by_row;
    if (metadata_by_row.size() < num_rows)
        return false;
    for (size_t row = 0; row < num_rows; ++row)
        if (!metadata_by_row[row])
            return false;
    return true;
}

/// True when the output should be produced as a per-row JSON string (the only output that needs the
/// `VariantValue` tree). Everything else (`Dynamic`, exact `Nullable`/scalar, etc.) is columnar.
/// A `String` read of a whole `VARIANT` column is its JSON text. A `String` read of a field (a subcolumn or
/// a shredded field wrapper) keeps a string value as is, like a `String` typed path of `JSON` does.
bool useJSONStringOutput(const Reader::OutputColumnInfo & output_info, const Reader::VariantSourceInfo & source_info)
{
    return isNullableStringType(output_info.output_type.get()) && source_info.string_output_uses_json;
}

struct PreparedRowValue
{
    const VariantValue * borrowed_value = nullptr;
    std::optional<VariantValue> storage;
    std::optional<VariantValue> projected_storage;

    [[nodiscard]] const VariantValue * getValue() const
    {
        if (projected_storage)
            return &*projected_storage;

        if (storage)
            return &*storage;

        return borrowed_value;
    }
};

PreparedRowValue prepareRowValue(
    const SourceState & state,
    const VectorWithMemoryTracking<ConvertedTypedValue> * typed_value_rows,
    size_t row,
    const FormatSettings & format_settings)
{
    PreparedRowValue prepared;
    const auto & row_value = state.value_values[row];
    chassert(state.metadata_state);
    const VariantMetadata * row_metadata = getRowMetadata(state, row);
    const ConvertedTypedValue * prepared_typed_row = typed_value_rows ? &typed_value_rows->at(row) : nullptr;
    const bool typed_value_present = prepared_typed_row && prepared_typed_row->present;

    if (!row_value.has_value() && !typed_value_present)
        return prepared;

    if (!row_metadata)
    {
        if (!row_value.has_value() && typed_value_present && prepared_typed_row->is_empty_container)
            return prepared;

        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: row {} has `NULL` `metadata` but non-`NULL` payload", row);
    }

    if (row_value.has_value())
    {
        auto residual_value = decodeValue(*row_metadata, *row_value, format_settings);
        if (typed_value_present)
            prepared.storage = mergeResidualValueWithTypedValue(std::move(residual_value), *prepared_typed_row, format_settings);
        else
            prepared.storage = std::move(residual_value.value);
        return prepared;
    }

    if (typed_value_present)
        prepared.borrowed_value = &prepared_typed_row->value;

    return prepared;
}

VectorWithMemoryTracking<ConvertedTypedValue> & getOrPrepareTypedValueRows(
    SourceState & state,
    Reader & reader,
    Reader::RowSubgroup & row_subgroup,
    const Reader::OutputColumnInfo & output_info,
    const Reader::VariantSourceInfo & source_info,
    size_t num_rows)
{
    const auto * typed_value_output_info = getTypedValueOutputInfo(reader, source_info);
    if (!typed_value_output_info)
    {
        static VectorWithMemoryTracking<ConvertedTypedValue> empty;
        return empty;
    }

    chassert(state.metadata_state);
    const bool preserve_empty_containers = shouldPreserveEmptyContainers(*state.metadata_state, output_info, typed_value_output_info);
    const size_t preserve_idx = preserveModeIndex(preserve_empty_containers);
    auto & per_output_state = state.per_typed_output_state[typedOutputCacheKey(source_info)];
    if (per_output_state.typed_value_rows_prepared[preserve_idx])
        return per_output_state.typed_value_rows_by_preserve[preserve_idx];

    auto & typed_value_rows = per_output_state.typed_value_rows_by_preserve[preserve_idx];
    ColumnPtr typed_value_column = getTypedValueColumn(reader, row_subgroup, source_info, num_rows);
    if (typed_value_column)
    {
        const VariantMetadata * const * metadata_by_row = state.metadata_state->metadata_by_row.data();
        VectorWithMemoryTracking<const VariantMetadata *> replicated_metadata;
        /// Nested `typed_value` rows are elements of a repeated level, so they do not line up 1:1
        /// with `metadata_by_row` (which is sized per top-level row). When the dictionary is shared,
        /// every element reuses the same one; otherwise each element takes the dictionary of the
        /// top-level row that owns it, resolved into `SourceState::nested_metadata_by_row`.
        if (source_info.typed_value_requires_parent_metadata_mapping || num_rows > state.metadata_state->metadata_by_row.size())
        {
            if (state.metadata_state->metadata_is_shared_across_rows)
            {
                const VariantMetadata * shared
                    = state.metadata_state->shared_metadata_storage ? &*state.metadata_state->shared_metadata_storage : nullptr;
                replicated_metadata.assign(num_rows, shared);
                metadata_by_row = replicated_metadata.data();
            }
            else if (state.nested_metadata_by_row.size() == num_rows)
            {
                metadata_by_row = state.nested_metadata_by_row.data();
            }
            else if (num_rows != 0)
            {
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Cannot decode nested `Parquet` `VARIANT` typed values with non-shared `metadata` without parent-row metadata mapping");
            }
        }

        typed_value_rows = convertTypedColumnRange(
            *typed_value_column,
            typed_value_output_info->input_type,
            metadata_by_row,
            num_rows,
            0,
            reader.options.format,
            state.metadata_state->metadata_is_shared_across_rows,
            preserve_empty_containers,
            std::nullopt,
            1);
    }

    per_output_state.typed_value_rows_prepared[preserve_idx] = true;
    return typed_value_rows;
}

/// Casts `column` to `to_type` like `castColumn`, but converts only the rows that are not `NULL`. A `CAST` to
/// `Nullable` turns a value that does not convert (e.g. the string `abc` to `Int64`) into `NULL`, which would
/// hide the error, and the default nested value of a `NULL` row may not convert either.
ColumnPtr castColumnOfPresentRows(const ColumnPtr & column, const DataTypePtr & from_type, const DataTypePtr & to_type, const String & name)
{
    const auto * nullable_column = typeid_cast<const ColumnNullable *>(column.get());
    const auto * nullable_from_type = typeid_cast<const DataTypeNullable *>(from_type.get());
    const auto * nullable_to_type = typeid_cast<const DataTypeNullable *>(to_type.get());
    if (!nullable_column || !nullable_from_type || !nullable_to_type)
        return castColumn({column, from_type, name}, to_type);

    /// A column without a null map has no NULLs: all its rows are present.
    const auto null_map = nullable_column->tryGetNullMapData();
    if (!null_map)
        return ColumnNullable::create(
            castColumn({nullable_column->getNestedColumnPtr(), nullable_from_type->getNestedType(), name}, nullable_to_type->getNestedType())
                ->convertToFullColumnIfConst());

    IColumn::Filter present_rows(null_map->size());
    for (size_t row = 0; row < null_map->size(); ++row)
        present_rows[row] = !(*null_map)[row];

    auto present_values = nullable_column->getNestedColumn().filter(present_rows, -1);
    auto casted = IColumn::mutate(castColumn(
        {present_values, nullable_from_type->getNestedType(), name}, nullable_to_type->getNestedType())->convertToFullColumnIfConst());
    casted->expand(*null_map, /* inverted = */ true);
    return ColumnNullable::create(std::move(casted), nullable_column->tryGetNullMapColumnPtr());
}

MutableColumnPtr tryFormTypedValueFastPath(
    SourceState & state,
    Reader & reader,
    Reader::RowSubgroup & row_subgroup,
    const Reader::OutputColumnInfo & output_info,
    const Reader::VariantSourceInfo & source_info,
    size_t num_rows)
{
    /// The typed value is of the whole source: a path of it is projected by the per-row path.
    if (!output_info.source_subcolumn_name.empty())
        return {};

    const bool use_exact_typed_value_output
        = !source_info.string_output_uses_json && !isComplexVariantExactOutputType(output_info.output_type);
    if (!use_exact_typed_value_output)
        return {};

    const auto * typed_value_output_info = getTypedValueOutputInfo(reader, source_info);
    if (!typed_value_output_info)
        return {};

    ColumnPtr typed_value_column = getTypedValueColumn(reader, row_subgroup, source_info, num_rows);
    if (!typed_value_column)
        return {};

    DataTypePtr typed_value_input_type = typed_value_output_info->input_type;
    DataTypePtr typed_value_output_type = typed_value_input_type;

    if (state.value_column_is_all_null && typed_value_input_type)
    {
        chassert(state.metadata_state);
        if (!allRowsHaveMetadata(state, num_rows))
            return {};

        if (auto result = materializeNullableTypedValueAsLowCardinality(typed_value_column, typed_value_input_type, output_info.output_type))
            return result;

        if (auto result = materializeDecodedNullableTypedValueFastPath(typed_value_column, typed_value_input_type, output_info.output_type))
            return result;
    }

    if (typed_value_input_type)
    {
        DataTypePtr exact_typed_value_type = output_info.output_type;
        if (typeid_cast<const ColumnNullable *>(typed_value_column.get())
            && !typeid_cast<const DataTypeNullable *>(exact_typed_value_type.get()))
        {
            exact_typed_value_type = makeVariantExactOutputTypeNullable(exact_typed_value_type);
        }

        if (!typed_value_input_type->equals(*exact_typed_value_type))
        {
            auto casted_typed_value_column = castColumnOfPresentRows(
                typed_value_column, typed_value_input_type, exact_typed_value_type, output_info.name + ".__typed_value");
            typed_value_column = std::move(casted_typed_value_column);
            typed_value_output_type = exact_typed_value_type;
        }
    }

    if (state.value_column_is_all_null && typed_value_output_type)
        return materializeTypedValueFastPath(typed_value_column, typed_value_output_type, output_info.output_type);

    return {};
}

}

static MetadataState & getOrPrepareMetadataState(
    Reader & reader,
    Reader::RowSubgroup & row_subgroup,
    const Reader::OutputColumnInfo & output_info,
    const Reader::VariantSourceInfo & source_info)
{
    const size_t metadata_state_idx = source_info.metadata_state_slot_idx;
    if (metadata_state_idx >= row_subgroup.variant_metadata_states.size())
    {
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Invalid shared `Parquet` `VARIANT` metadata state slot {} for output {}",
            metadata_state_idx,
            output_info.name);
    }

    auto & metadata_state_ptr = row_subgroup.variant_metadata_states[metadata_state_idx];
    if (metadata_state_ptr)
        return *metadata_state_ptr;

    const auto & metadata_subchunk = row_subgroup.columns.at(source_info.metadata_primitive_idx);
    if (!metadata_subchunk.column)
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "`Parquet` `VARIANT` metadata primitive {} for output {} was unavailable while preparing shared metadata state "
            "(value primitive: {}, typed output: {}, source idx: {}, idx_in_output_block: {}, primitive dependency count: {})",
            source_info.metadata_primitive_idx,
            output_info.name,
            source_info.value_primitive_idx,
            source_info.typed_value_output_idx,
            output_info.source_idx,
            output_info.idx_in_output_block.has_value() ? std::to_string(*output_info.idx_in_output_block) : String("none"),
            output_info.primitive_dependencies.size());
    }

    /// The rows of the `metadata` column are its own (top-level) rows, which can differ from the rows
    /// of the consuming output: a nested `VARIANT` inside an array has a row per array element. The
    /// parent-to-element mapping is applied later (see `buildNestedMetadataByRow`).
    const size_t num_rows = metadata_subchunk.null_map ? metadata_subchunk.null_map->size() : metadata_subchunk.column->size();

    auto metadata_state = std::make_shared<MetadataState>();
    metadata_state->rows_are_subgroup_rows = reader.primitive_columns.at(source_info.metadata_primitive_idx).levels.back().rep == 0;
    metadata_state->metadata_values.resize(num_rows);
    metadata_state->metadata_column_holder = metadata_subchunk.column->getPtr();

    SequentialNullableStringAccessor metadata_accessor(metadata_subchunk);
    for (size_t row = 0; row < num_rows; ++row)
    {
        if (auto metadata = metadata_accessor.get(row); metadata.has_value())
            metadata_state->metadata_values[row] = *metadata;
    }

    rebuildMetadataByRow(*metadata_state, reader.options.format);

    row_subgroup.columns.at(source_info.metadata_primitive_idx).column.reset();
    row_subgroup.columns.at(source_info.metadata_primitive_idx).null_map.reset();

    metadata_state_ptr = std::move(metadata_state);
    return *metadata_state_ptr;
}

SourceState & getOrPrepareSourceState(
    Reader & reader,
    Reader::RowSubgroup & row_subgroup,
    const Reader::OutputColumnInfo & output_info,
    const Reader::VariantSourceInfo & source_info,
    size_t num_rows)
{
    const size_t state_idx = source_info.state_slot_idx;
    if (state_idx >= row_subgroup.variant_source_states.size())
    {
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Invalid shared `Parquet` `VARIANT` source state slot {} for output {}",
            state_idx,
            output_info.name);
    }

    auto & state_ptr = row_subgroup.variant_source_states[state_idx];
    if (state_ptr)
        return *state_ptr;

    auto state = std::make_shared<SourceState>();
    state->metadata_state = row_subgroup.variant_metadata_states[source_info.metadata_state_slot_idx];
    if (!state->metadata_state)
    {
        getOrPrepareMetadataState(reader, row_subgroup, output_info, source_info);
        state->metadata_state = row_subgroup.variant_metadata_states[source_info.metadata_state_slot_idx];
    }
    state->rows_are_subgroup_rows = state->metadata_state->rows_are_subgroup_rows && !source_info.rows_deeper_than_metadata;
    state->value_values.resize(num_rows);

    /// A nested `VARIANT` reuses an enclosing row's dictionary, so its rows do not line up 1:1 with
    /// `metadata_by_row`. Resolve the owning top-level row of each of them while the enclosing
    /// `formOutputColumn` frames still publish their array offsets.
    if (!state->metadata_state->metadata_is_shared_across_rows
        && (source_info.rows_deeper_than_metadata || num_rows != state->metadata_state->metadata_by_row.size()))
    {
        state->nested_metadata_by_row = buildNestedMetadataByRow(reader, row_subgroup, source_info, *state->metadata_state, num_rows);
    }

    if (source_info.value_primitive_idx != UINT64_MAX)
    {
        Reader::ColumnSubchunk & value_subchunk = row_subgroup.columns.at(source_info.value_primitive_idx);
        if (value_subchunk.column)
        {
            state->value_column_holder = value_subchunk.column->getPtr();
            state->value_column_is_all_null = true;
            SequentialNullableStringAccessor value_accessor(value_subchunk);
            for (size_t row = 0; row < num_rows; ++row)
            {
                if (auto value = value_accessor.get(row); value.has_value())
                {
                    state->value_values[row] = *value;
                    state->value_column_is_all_null = false;
                }
            }
        }
    }
    if (source_info.value_primitive_idx != UINT64_MAX)
        row_subgroup.columns.at(source_info.value_primitive_idx).column.reset();

    state_ptr = std::move(state);
    return *state_ptr;
}

void filterMetadataState(MetadataState & state, IColumnFilterView filter, size_t result_size_hint, const FormatSettings & format_settings)
{
    filterVectorInPlace(state.metadata_values, filter, result_size_hint);
    rebuildMetadataByRow(state, format_settings);
}

void filterSourceState(SourceState & state, IColumnFilterView filter, size_t result_size_hint, const FormatSettings & /*format_settings*/)
{
    filterVectorInPlace(state.value_values, filter, result_size_hint);
    /// The mapping is indexed by unfiltered nested row; it is rebuilt on the next read.
    state.nested_metadata_by_row.clear();

    state.value_column_is_all_null = true;
    for (const auto & value : state.value_values)
    {
        if (value.has_value())
        {
            state.value_column_is_all_null = false;
            break;
        }
    }

    state.per_typed_output_state.clear();
}

static const VariantValue * getOutputValue(
    PreparedRowValue & prepared_row_value,
    const ParsedVariantPath * parsed_subcolumn_path,
    const FormatSettings & format_settings)
{
    const VariantValue * value = prepared_row_value.getValue();
    if (!value)
        return nullptr;

    if (parsed_subcolumn_path)
    {
        /// A projected path that is absent in this row reads as missing. Do not go through
        /// `getValue` here: with an empty projection it would fall back to the whole parent value.
        prepared_row_value.projected_storage = extractSubcolumnValue(*value, *parsed_subcolumn_path, format_settings);
        return prepared_row_value.projected_storage ? &*prepared_row_value.projected_storage : nullptr;
    }

    return value;
}

static MutableColumnPtr materializeDynamicExactColumn(
    MutableColumnPtr materialized_column,
    const DataTypePtr & common_exact_type,
    const PaddedPODArray<UInt8> & null_rows,
    size_t num_rows,
    const DataTypeDynamic & dynamic_type)
{
    DataTypes variant_types{common_exact_type, ColumnDynamic::getSharedVariantDataType()};
    auto variant_type = make_intrusive<DataTypeVariant>(variant_types);
    auto variant_discr_opt = variant_type->tryGetVariantDiscriminator(common_exact_type->getName());
    if (!variant_discr_opt)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find `Parquet` `VARIANT` exact type {} inside `Dynamic` helper variant {}", common_exact_type->getName(), variant_type->getName());

    auto variant_discr = *variant_discr_opt;
    auto discriminators = ColumnVariant::ColumnDiscriminators::create();
    auto & discriminators_data = discriminators->getData();
    discriminators_data.resize_fill(num_rows, variant_discr);
    if (!memoryIsZero(null_rows.data(), 0, null_rows.size()))
    {
        for (size_t row = 0; row < num_rows; ++row)
        {
            if (null_rows[row])
                discriminators_data[row] = ColumnVariant::NULL_DISCRIMINATOR;
        }
    }

    Columns variant_columns;
    variant_columns.reserve(variant_type->getVariants().size());
    for (const auto & type : variant_type->getVariants())
        variant_columns.emplace_back(type->createColumn());

    variant_columns[variant_discr] = std::move(materialized_column);

    auto variant_column = ColumnVariant::create(std::move(discriminators), variant_columns);

    const size_t max_dynamic_types = dynamic_type.getMaxDynamicTypes();
    if (max_dynamic_types != 0)
        return ColumnDynamic::create(IColumn::mutate(std::move(variant_column)), variant_type, max_dynamic_types, max_dynamic_types);

    /// `Dynamic(max_types=0)` has no room for a regular variant and keeps every value in its shared
    /// variant. Build the helper with room for the exact type, then insert it into a column of the
    /// requested type, which moves the values into the shared variant, like the per-row insertion does.
    auto helper_column = ColumnDynamic::create(IColumn::mutate(std::move(variant_column)), variant_type, 1, 1);
    auto result = dynamic_type.createColumn();
    result->insertRangeFrom(*helper_column, 0, num_rows);
    return result;
}

static MutableColumnPtr materializeNullableExactColumn(
    MutableColumnPtr materialized_column,
    const PaddedPODArray<UInt8> & null_rows)
{
    materialized_column->expand(null_rows, /* inverted = */ true);

    auto null_map = ColumnUInt8::create();
    null_map->getData().assign(null_rows.begin(), null_rows.end());
    return ColumnNullable::create(std::move(materialized_column), std::move(null_map));
}

/// A `Variant` destination gets what the per-row insertion (`insertValueIntoOutput`) produces: `NULL`
/// for an absent row and, for a present one, the arm of the exact type or, when the carrier has no such
/// arm, a wider signed or an unsigned integer arm that holds the value (see `tryCastToIntegerVariantArm`).
/// A whole-column `CAST` requires an arm of the exact type and turns absent rows into the default of that arm.
static MutableColumnPtr materializeVariantExactColumn(
    MutableColumnPtr materialized_column,
    const DataTypePtr & common_exact_type,
    const PaddedPODArray<UInt8> & null_rows,
    size_t num_rows,
    const DataTypePtr & output_type,
    const FormatSettings & format_settings)
{
    const auto & variant_type = assert_cast<const DataTypeVariant &>(*output_type);
    if (auto variant_discr = variant_type.tryGetVariantDiscriminator(common_exact_type->getName()))
    {
        auto discriminators = ColumnVariant::ColumnDiscriminators::create();
        auto & discriminators_data = discriminators->getData();
        discriminators_data.resize(num_rows);
        for (size_t row = 0; row < num_rows; ++row)
            discriminators_data[row] = null_rows[row] ? ColumnVariant::NULL_DISCRIMINATOR : *variant_discr;

        MutableColumns variant_columns;
        variant_columns.reserve(variant_type.getVariants().size());
        for (const auto & type : variant_type.getVariants())
            variant_columns.emplace_back(type->createColumn());

        variant_columns[*variant_discr] = std::move(materialized_column);
        return ColumnVariant::create(std::move(discriminators), std::move(variant_columns));
    }

    ColumnPtr exact_column = std::move(materialized_column);
    auto result = output_type->createColumn();
    result->reserve(num_rows);
    VariantValue value;
    size_t exact_row = 0;
    for (size_t row = 0; row < num_rows; ++row)
    {
        value.clear();
        if (!null_rows[row])
        {
            value.kind = VariantValue::Kind::ExactValue;
            value.exact_type = common_exact_type;
            value.exact_column = exact_column;
            value.exact_row_num = exact_row;
            ++exact_row;
        }

        insertValueIntoOutput(*result, output_type, value, format_settings);
    }

    return result;
}

static MutableColumnPtr finalizeExactOutputColumn(
    MutableColumnPtr materialized_column,
    const DataTypePtr & common_exact_type,
    const PaddedPODArray<UInt8> & null_rows,
    size_t num_rows,
    const Reader::OutputColumnInfo & output_info,
    const FormatSettings & format_settings)
{
    if (!common_exact_type)
    {
        auto result = output_info.output_type->createColumn();
        result->insertManyDefaults(num_rows);
        return result;
    }

    const auto * dynamic_type = typeid_cast<const DataTypeDynamic *>(output_info.output_type.get());
    if (dynamic_type)
        return materializeDynamicExactColumn(std::move(materialized_column), common_exact_type, null_rows, num_rows, *dynamic_type);

    if (typeid_cast<const DataTypeVariant *>(output_info.output_type.get()))
        return materializeVariantExactColumn(std::move(materialized_column), common_exact_type, null_rows, num_rows, output_info.output_type, format_settings);

    const bool has_null_rows = !memoryIsZero(null_rows.data(), 0, null_rows.size());
    if (has_null_rows && output_info.output_type->isNullable())
    {
        /// Convert the present values before adding the `NULL` rows, see `castColumnOfPresentRows`.
        const auto & nested_output_type = assert_cast<const DataTypeNullable &>(*output_info.output_type).getNestedType();
        if (!common_exact_type->equals(*nested_output_type))
            materialized_column = IColumn::mutate(castColumn(
                {std::move(materialized_column), common_exact_type, output_info.name}, nested_output_type)->convertToFullColumnIfConst());
        return materializeNullableExactColumn(std::move(materialized_column), null_rows);
    }

    if (has_null_rows && isNullableOrLowCardinalityNullable(output_info.output_type))
    {
        auto nullable_column = materializeNullableExactColumn(std::move(materialized_column), null_rows);
        auto nullable_exact_type = makeNullable(common_exact_type);
        if (nullable_exact_type->equals(*output_info.output_type))
            return nullable_column;

        auto casted = castColumn({std::move(nullable_column), nullable_exact_type, output_info.name}, output_info.output_type);
        return IColumn::mutate(casted->convertToFullColumnIfConst());
    }

    /// Convert the present values before adding the missing rows, so that a missing row gets the default of the
    /// output type, as in the row-wise path, not the converted default of the exact type (e.g. `"0"` for a `String`).
    if (!common_exact_type->equals(*output_info.output_type))
        materialized_column = IColumn::mutate(castColumn(
            {std::move(materialized_column), common_exact_type, output_info.name}, output_info.output_type)->convertToFullColumnIfConst());

    if (has_null_rows)
        materialized_column->expand(null_rows, /* inverted = */ true);

    return materialized_column;
}

/// Returns the normalized plain scalar exact type for `type` (peeling `Nullable`), but only when it
/// is a genuine scalar leaf (number/string/temporal/decimal/bool/etc.) — i.e. not a container,
/// `Dynamic`, `Variant`, or `LowCardinality`. Returns nullptr otherwise. This is the set of typed
/// values that `convertTypedColumnRange` turns into a plain `makeExactValue` with no empty-container
/// dropping or per-row merge, so the whole columnar `typed_value` column maps directly to the
/// output without the per-row loop.
static DataTypePtr tryGetScalarLeafExactType(const DataTypePtr & type)
{
    const IDataType * normalized = type.get();
    if (const auto * nullable = typeid_cast<const DataTypeNullable *>(normalized))
        normalized = nullable->getNestedType().get();

    if (isComplexVariantExactOutputType(normalized->getPtr())
        || typeid_cast<const DataTypeLowCardinality *>(normalized)
        || typeid_cast<const DataTypeNullable *>(normalized))
        return {};

    return normalized->getPtr();
}

/// All-null-residual columnar fast path for a scalar-leaf typed value.
///
/// When the residual `value` blob is null for every row, the merged value for each row is exactly the
/// shredded typed value (no `mergeValues`). When that typed value is a plain scalar leaf, the whole
/// columnar `typed_value` Parquet column maps directly to the output: split out the non-null rows
/// (compacted) and the `null_rows` mask, then reuse the same `finalizeExactOutputColumn` machinery
/// that the direct-subcolumn exact path uses (`Dynamic` wrap / `Nullable` / cast). This replaces a
/// per-row `insertValueIntoOutput` loop with whole-column operations and is value-identical to it for
/// scalar leaves.
static MutableColumnPtr tryFormAllNullResidualScalarTypedValue(
    SourceState & state,
    Reader & reader,
    Reader::RowSubgroup & row_subgroup,
    const Reader::OutputColumnInfo & output_info,
    const Reader::VariantSourceInfo & source_info,
    size_t num_rows)
{
    if (!state.value_column_is_all_null)
        return {};

    /// A null-metadata row with a non-null payload is malformed; a null-metadata row with no payload
    /// produces a default/null output. The per-row loop reports the malformed case as an exception,
    /// so only take this path when every row has metadata (matching the existing typed-value path).
    chassert(state.metadata_state);
    if (!allRowsHaveMetadata(state, num_rows))
        return {};

    /// Only the JSON-string output path needs the per-row `VariantValue` tree; everything else
    /// (`Dynamic`, exact `Nullable`/scalar, etc.) is produced columnar here.
    if (useJSONStringOutput(output_info, source_info))
        return {};

    /// Subcolumn projection through the typed value is handled by the per-row path.
    if (!output_info.source_subcolumn_name.empty())
        return {};

    const auto * typed_value_output_info = getTypedValueOutputInfo(reader, source_info);
    if (!typed_value_output_info || !typed_value_output_info->input_type)
        return {};

    DataTypePtr scalar_exact_type = tryGetScalarLeafExactType(typed_value_output_info->input_type);
    if (!scalar_exact_type)
        return {};

    ColumnPtr typed_value_column = getTypedValueColumn(reader, row_subgroup, source_info, num_rows);
    if (!typed_value_column || typed_value_column->size() != num_rows)
        return {};

    PaddedPODArray<UInt8> null_rows;
    null_rows.resize_fill(num_rows, UInt8(0));

    MutableColumnPtr materialized_column;
    if (const auto * nullable_column = typeid_cast<const ColumnNullable *>(typed_value_column.get()))
    {
        /// A column without a null map has no NULLs.
        const auto null_map = nullable_column->tryGetNullMapData();
        const bool has_nulls = null_map && !memoryIsZero(null_map->data(), 0, null_map->size());
        if (!has_nulls)
        {
            materialized_column = IColumn::mutate(nullable_column->getNestedColumnPtr());
        }
        else
        {
            /// Compact to the non-null rows in order (the `ColumnVariant`/exact builders expect the
            /// materialized column to contain only the present rows).
            IColumn::Filter non_null_filter(num_rows);
            for (size_t row = 0; row < num_rows; ++row)
            {
                null_rows[row] = (*null_map)[row];
                non_null_filter[row] = (*null_map)[row] ? UInt8(0) : UInt8(1);
            }
            materialized_column = IColumn::mutate(nullable_column->getNestedColumn().filter(non_null_filter, -1));
        }
    }
    else
    {
        materialized_column = IColumn::mutate(typed_value_column);
    }

    return finalizeExactOutputColumn(
        std::move(materialized_column),
        scalar_exact_type,
        null_rows,
        num_rows,
        output_info,
        reader.options.format);
}

struct DirectExactOutputCandidate
{
    size_t output_idx = UINT64_MAX;
    const Reader::OutputColumnInfo * output_info = nullptr;
    ParsedVariantPath parsed_path;
    std::optional<ResolvedVariantPath> resolved_path;
    std::optional<size_t> exact_root_field_slice_idx;
    std::optional<size_t> nested_root_field_slice_idx;
    std::optional<ResolvedVariantPath> nested_root_tail_path;
    std::optional<size_t> nested_root_batch_group_idx;
    std::optional<size_t> nested_root_batch_field_slice_idx;
    DataTypePtr common_exact_type;
    MutableColumnPtr materialized_column;
    PaddedPODArray<UInt8> null_rows;
};

static bool isDirectExactOutputCandidate(const Reader::OutputColumnInfo & output_info, const Reader::VariantSourceInfo & source_info)
{
    return !output_info.source_subcolumn_name.empty()
        && source_info.typed_value_output_idx == UINT64_MAX;
}

static VectorWithMemoryTracking<DirectExactOutputCandidate> collectDirectExactOutputCandidates(
    Reader & reader,
    Reader::RowSubgroup & row_subgroup,
    const Reader::OutputColumnInfo & output_info)
{
    if (output_info.source_idx >= reader.variant_sources.size())
        return {};

    const size_t shared_state_idx = reader.variant_sources[output_info.source_idx].state_slot_idx;
    if (shared_state_idx >= reader.variant_output_indices_by_state_slot.size())
        return {};

    VectorWithMemoryTracking<DirectExactOutputCandidate> candidates;
    for (size_t output_idx : reader.variant_output_indices_by_state_slot[shared_state_idx])
    {
        if (output_idx >= reader.output_columns.size() || output_idx >= row_subgroup.formed_output_columns.size())
            continue;
        if (row_subgroup.formed_output_columns[output_idx])
            continue;

        const auto & sibling_output_info = reader.output_columns[output_idx];
        if (sibling_output_info.source_kind != Reader::OutputColumnInfo::SourceKind::Variant)
            continue;
        if (sibling_output_info.source_idx >= reader.variant_sources.size())
            continue;
        if (sibling_output_info.step_idx != output_info.step_idx)
            continue;

        const auto & sibling_source_info = reader.variant_sources[sibling_output_info.source_idx];
        if (!isDirectExactOutputCandidate(sibling_output_info, sibling_source_info))
            continue;
        DirectExactOutputCandidate & candidate = candidates.emplace_back();
        candidate.output_idx = output_idx;
        candidate.output_info = &sibling_output_info;
        candidate.parsed_path = parseVariantPath(sibling_output_info.source_subcolumn_name, reader.options.format.json.json_type_escape_dots_in_keys);
    }

    return candidates;
}

/// Whether the whole-column conversion of `finalizeExactOutputColumn` can turn a column of `exact_type`
/// into `output_type`. `CAST` from `JSON` exists only to `JSON`, `Dynamic`, `String` and `Variant` (the
/// latter is converted per row when it has no `JSON` arm), so an object (possibly inside an array) for
/// e.g. a declared `Tuple` or `Map` path of a requested `JSON` type is left to the per-row insertion.
static bool canFinalizeExactOutputColumn(const DataTypePtr & exact_type, const DataTypePtr & output_type)
{
    if (!exact_type->hasDynamicSubcolumns() || exact_type->equals(*output_type))
        return true;

    const DataTypePtr normalized = removeNullable(removeLowCardinality(output_type));
    return typeid_cast<const DataTypeObject *>(normalized.get())
        || typeid_cast<const DataTypeDynamic *>(normalized.get())
        || typeid_cast<const DataTypeString *>(normalized.get())
        || typeid_cast<const DataTypeVariant *>(normalized.get());
}

static MutableColumnPtr tryFormDirectSubcolumnExactFastPaths(
    Reader & reader,
    Reader::RowSubgroup & row_subgroup,
    const Reader::OutputColumnInfo & output_info,
    const FormatSettings & format_settings,
    size_t num_rows)
{
    if (output_info.source_idx >= reader.variant_sources.size())
        return {};

    const auto & source_info = reader.variant_sources[output_info.source_idx];
    if (!isDirectExactOutputCandidate(output_info, source_info))
        return {};
    if (source_info.value_primitive_idx == UINT64_MAX)
        return {};

    MetadataState & metadata_state = getOrPrepareMetadataState(reader, row_subgroup, output_info, source_info);
    const Reader::ColumnSubchunk & value_subchunk = row_subgroup.columns.at(source_info.value_primitive_idx);
    if (!value_subchunk.column)
        return {};

    auto candidates = collectDirectExactOutputCandidates(reader, row_subgroup, output_info);
    if (candidates.empty())
        return {};

    /// A nested `VARIANT` reusing an enclosing row's dictionary needs the parent-row mapping; bail
    /// out to the general path (which reports malformed data) when it cannot be built.
    VectorWithMemoryTracking<const VariantMetadata *> nested_metadata_by_row;
    if (!metadata_state.metadata_is_shared_across_rows
        && (source_info.rows_deeper_than_metadata || num_rows != metadata_state.metadata_by_row.size()))
    {
        nested_metadata_by_row = buildNestedMetadataByRow(reader, row_subgroup, source_info, metadata_state, num_rows);
        if (nested_metadata_by_row.size() != num_rows)
            return {};
    }

    const size_t requested_output_idx = static_cast<size_t>(&output_info - reader.output_columns.data());

    const VariantMetadata * shared_metadata = metadata_state.shared_metadata_storage ? &*metadata_state.shared_metadata_storage : nullptr;
    VectorWithMemoryTracking<UInt64> shared_root_field_ids;
    VectorWithMemoryTracking<std::optional<std::string_view>> shared_root_field_slices;
    struct NestedRootSliceBatchGroup
    {
        size_t root_field_slice_idx = UINT64_MAX;
        VectorWithMemoryTracking<UInt64> field_ids;
        VectorWithMemoryTracking<std::optional<std::string_view>> field_slices;
        /// Whether the root field of the current row is an object. Otherwise, an absent field slice does not
        /// mean that the path is missing: a path through an array is projected to its elements.
        bool root_is_object = false;
    };
    VectorWithMemoryTracking<NestedRootSliceBatchGroup> nested_root_slice_batch_groups;
    if (shared_metadata)
    {
        auto get_or_add_shared_root_field_idx = [&](UInt64 field_id)
        {
            auto it = std::find(shared_root_field_ids.begin(), shared_root_field_ids.end(), field_id);
            if (it != shared_root_field_ids.end())
                return static_cast<size_t>(it - shared_root_field_ids.begin());

            shared_root_field_ids.push_back(field_id);
            return shared_root_field_ids.size() - 1;
        };

        for (auto & candidate : candidates)
        {
            candidate.resolved_path = resolveVariantPath(*shared_metadata, candidate.parsed_path);

            if (candidate.resolved_path->steps.empty())
                continue;

            const auto & root_step = candidate.resolved_path->steps.front();
            if (root_step.exact_match_field_id.has_value())
                candidate.exact_root_field_slice_idx = get_or_add_shared_root_field_idx(*root_step.exact_match_field_id);

            if (candidate.parsed_path.steps.size() > 1 && root_step.nested_key_field_id.has_value())
            {
                candidate.nested_root_field_slice_idx = get_or_add_shared_root_field_idx(*root_step.nested_key_field_id);

                ResolvedVariantPath tail_path;
                tail_path.parsed_path.steps.assign(candidate.resolved_path->parsed_path.steps.begin() + 1, candidate.resolved_path->parsed_path.steps.end());
                tail_path.steps.assign(candidate.resolved_path->steps.begin() + 1, candidate.resolved_path->steps.end());
                candidate.nested_root_tail_path = std::move(tail_path);

                if (candidate.nested_root_tail_path->steps.size() == 1
                    && candidate.nested_root_tail_path->steps.front().exact_match_field_id.has_value())
                {
                    const size_t root_field_slice_idx = *candidate.nested_root_field_slice_idx;
                    auto group_it = std::find_if(
                        nested_root_slice_batch_groups.begin(),
                        nested_root_slice_batch_groups.end(),
                        [&](const NestedRootSliceBatchGroup & group)
                        {
                            return group.root_field_slice_idx == root_field_slice_idx;
                        });

                    if (group_it == nested_root_slice_batch_groups.end())
                    {
                        NestedRootSliceBatchGroup group;
                        group.root_field_slice_idx = root_field_slice_idx;
                        group_it = nested_root_slice_batch_groups.emplace(nested_root_slice_batch_groups.end(), std::move(group));
                    }

                    candidate.nested_root_batch_group_idx = static_cast<size_t>(group_it - nested_root_slice_batch_groups.begin());

                    const UInt64 field_id = *candidate.nested_root_tail_path->steps.front().exact_match_field_id;
                    auto field_it = std::find(group_it->field_ids.begin(), group_it->field_ids.end(), field_id);
                    if (field_it == group_it->field_ids.end())
                    {
                        group_it->field_ids.push_back(field_id);
                        group_it->field_slices.emplace_back();
                        field_it = std::prev(group_it->field_ids.end());
                    }

                    candidate.nested_root_batch_field_slice_idx = static_cast<size_t>(field_it - group_it->field_ids.begin());
                }
            }
        }

        shared_root_field_slices.resize(shared_root_field_ids.size());
    }

    for (auto & candidate : candidates)
        candidate.null_rows.reserve(num_rows);

    SequentialNullableStringAccessor value_accessor(value_subchunk);
    /// One scalar `VariantValue` reused across rows and candidates: each scalar-leaf decode
    /// `.clear()`s and refills it, so no per-row allocation is paid for plain scalar leaves.
    VariantValue scalar_value;
    for (size_t row = 0; row < num_rows; ++row)
    {
        auto value_blob = value_accessor.get(row);
        const VariantMetadata * row_metadata = getRowMetadata(metadata_state, nested_metadata_by_row, row);
        if (!row_metadata || !value_blob.has_value())
        {
            if (!row_metadata && value_blob.has_value())
                return {};

            for (auto & candidate : candidates)
                candidate.null_rows.push_back(UInt8(1));
            continue;
        }

        const VariantMetadata & metadata = *row_metadata;

        /// Whether the batched field slices of this row decide the status of a path: an absent field of an object
        /// is a missing path, but a value that is not an object (e.g. an array) needs the generic path traversal.
        bool use_batched_slices = false;
        if (shared_metadata && !shared_root_field_ids.empty())
        {
            use_batched_slices = collectObjectFieldSlicesByResolvedIds(
                metadata, *value_blob, shared_root_field_ids, shared_root_field_slices, format_settings, /* depth */ 0);

            for (auto & group : nested_root_slice_batch_groups)
            {
                if (group.root_field_slice_idx >= shared_root_field_slices.size())
                    continue;

                const auto & nested_root_slice = shared_root_field_slices[group.root_field_slice_idx];
                if (!nested_root_slice.has_value())
                {
                    group.field_slices.assign(group.field_ids.size(), std::nullopt);
                    group.root_is_object = false;
                    continue;
                }

                group.root_is_object = collectObjectFieldSlicesByResolvedIds(
                    metadata, *nested_root_slice, group.field_ids, group.field_slices, format_settings, 2);
            }
        }

        for (auto & candidate : candidates)
        {
            if (use_batched_slices)
            {
                std::optional<ScalarExactPathStatus> batched_scalar_status;

                if (candidate.exact_root_field_slice_idx.has_value())
                {
                    const auto & root_slice = shared_root_field_slices[*candidate.exact_root_field_slice_idx];
                    if (root_slice.has_value())
                    {
                        scalar_value.clear();
                        batched_scalar_status = tryDecodeScalarLeaf(metadata, *root_slice, scalar_value, format_settings, 2);
                    }
                }

                if (!batched_scalar_status.has_value() && candidate.nested_root_batch_group_idx.has_value() && candidate.nested_root_batch_field_slice_idx.has_value())
                {
                    const auto & group = nested_root_slice_batch_groups[*candidate.nested_root_batch_group_idx];
                    if (*candidate.nested_root_batch_field_slice_idx < group.field_slices.size())
                    {
                        const auto & nested_field_slice = group.field_slices[*candidate.nested_root_batch_field_slice_idx];
                        if (nested_field_slice.has_value())
                        {
                            scalar_value.clear();
                            batched_scalar_status = tryDecodeScalarLeaf(metadata, *nested_field_slice, scalar_value, format_settings, 3);
                        }
                        else if (group.root_is_object)
                        {
                            batched_scalar_status = ScalarExactPathStatus::Missing;
                        }
                    }
                }

                if (!batched_scalar_status.has_value() && candidate.nested_root_field_slice_idx.has_value() && candidate.nested_root_tail_path.has_value())
                {
                    const auto & nested_root_slice = shared_root_field_slices[*candidate.nested_root_field_slice_idx];
                    if (nested_root_slice.has_value())
                    {
                        scalar_value.clear();
                        batched_scalar_status = tryDecodeScalarLeafByPath(metadata, *nested_root_slice, *candidate.nested_root_tail_path, scalar_value, format_settings, 2);
                    }
                }

                if (!batched_scalar_status.has_value() && (candidate.exact_root_field_slice_idx.has_value() || candidate.nested_root_field_slice_idx.has_value()))
                    batched_scalar_status = ScalarExactPathStatus::Missing;

                if (batched_scalar_status == ScalarExactPathStatus::Exact)
                {
                    if (!candidate.common_exact_type)
                    {
                        candidate.common_exact_type = scalar_value.exact_type;
                        candidate.materialized_column = candidate.common_exact_type->createColumn();
                        candidate.materialized_column->reserve(num_rows);
                    }
                    else if (!candidate.common_exact_type->equals(*scalar_value.exact_type))
                    {
                        return {};
                    }

                    insertExactValueIntoColumn(*candidate.materialized_column, scalar_value, format_settings);
                    candidate.null_rows.push_back(UInt8(0));
                    continue;
                }

                if (batched_scalar_status == ScalarExactPathStatus::Missing || batched_scalar_status == ScalarExactPathStatus::Null)
                {
                    candidate.null_rows.push_back(UInt8(1));
                    continue;
                }
            }

            if (candidate.resolved_path)
            {
                scalar_value.clear();
                auto scalar_status = tryDecodeScalarLeafByPath(metadata, *value_blob, *candidate.resolved_path, scalar_value, format_settings);
                if (scalar_status == ScalarExactPathStatus::Exact)
                {
                    if (!candidate.common_exact_type)
                    {
                        candidate.common_exact_type = scalar_value.exact_type;
                        candidate.materialized_column = candidate.common_exact_type->createColumn();
                        candidate.materialized_column->reserve(num_rows);
                    }
                    else if (!candidate.common_exact_type->equals(*scalar_value.exact_type))
                    {
                        return {};
                    }

                    insertExactValueIntoColumn(*candidate.materialized_column, scalar_value, format_settings);
                    candidate.null_rows.push_back(UInt8(0));
                    continue;
                }
                if (scalar_status == ScalarExactPathStatus::Missing || scalar_status == ScalarExactPathStatus::Null)
                {
                    candidate.null_rows.push_back(UInt8(1));
                    continue;
                }
            }

            VariantValue value;
            bool decoded = candidate.resolved_path
                ? tryDecodeValueByPath(metadata, *value_blob, *candidate.resolved_path, value, format_settings)
                : tryDecodeValueByPath(metadata, *value_blob, candidate.parsed_path, value, format_settings);
            if (!decoded || value.isNull())
            {
                candidate.null_rows.push_back(UInt8(1));
                continue;
            }

            if (!value.exact_type || !canFinalizeExactOutputColumn(value.exact_type, candidate.output_info->output_type))
                return {};

            if (!candidate.common_exact_type)
            {
                candidate.common_exact_type = value.exact_type;
                candidate.materialized_column = candidate.common_exact_type->createColumn();
                candidate.materialized_column->reserve(num_rows);
            }
            else if (!candidate.common_exact_type->equals(*value.exact_type))
            {
                return {};
            }

            insertExactValueIntoColumn(*candidate.materialized_column, value, format_settings);
            candidate.null_rows.push_back(UInt8(0));
        }
    }

    MutableColumnPtr requested_output;
    for (auto & candidate : candidates)
    {
        auto finalized_column = finalizeExactOutputColumn(
            std::move(candidate.materialized_column),
            candidate.common_exact_type,
            candidate.null_rows,
            num_rows,
            *candidate.output_info,
            format_settings);

        ColumnPtr finalized_column_ptr = finalized_column->getPtr();
        reader.cacheOutputColumn(row_subgroup, candidate.output_idx, finalized_column_ptr);

        if (candidate.output_idx == requested_output_idx)
            requested_output = std::move(finalized_column);
    }

    return requested_output;
}

MutableColumnPtr formOutputColumn(
    Reader & reader,
    Reader::RowSubgroup & row_subgroup,
    const Reader::OutputColumnInfo & output_info,
    const Reader::VariantSourceInfo & source_info,
    size_t num_rows)
{
    std::optional<ParsedVariantPath> parsed_subcolumn_path;

    if (!output_info.source_subcolumn_name.empty())
        parsed_subcolumn_path = parseVariantPath(output_info.source_subcolumn_name, reader.options.format.json.json_type_escape_dots_in_keys);

    if (auto result = tryFormDirectSubcolumnExactFastPaths(
            reader,
            row_subgroup,
            output_info,
            reader.options.format,
            num_rows))
        return result;

    SourceState & state = getOrPrepareSourceState(reader, row_subgroup, output_info, source_info, num_rows);

    if (auto result = tryFormTypedValueFastPath(state, reader, row_subgroup, output_info, source_info, num_rows))
        return result;

    if (auto result = tryFormAllNullResidualScalarTypedValue(state, reader, row_subgroup, output_info, source_info, num_rows))
        return result;
    const auto & typed_value_rows = getOrPrepareTypedValueRows(state, reader, row_subgroup, output_info, source_info, num_rows);
    const VectorWithMemoryTracking<ConvertedTypedValue> * typed_value_rows_ptr = typed_value_rows.empty() ? nullptr : &typed_value_rows;

    MutableColumnPtr result = output_info.output_type->createColumn();
    auto serialization = output_info.output_type->getDefaultSerialization();
    const bool use_json_string_output = useJSONStringOutput(output_info, source_info);
    const OutputMode output_mode
        = use_json_string_output ? OutputMode::NullableString
        : isDynamicLikeVariantOutputType(output_info.output_type.get()) ? OutputMode::Dynamic
        : isObjectLikeVariantOutputType(output_info.output_type.get()) ? OutputMode::Object
        : OutputMode::Generic;
    const bool is_nullable_output = typeid_cast<const DataTypeNullable *>(output_info.output_type.get());
    constexpr std::string_view null_json = "null";
    String json_buffer;
    ColumnString * string_output = nullptr;
    ColumnNullable * nullable_string_output = nullptr;

    if (output_mode == OutputMode::NullableString)
    {
        if (is_nullable_output)
        {
            nullable_string_output = &assert_cast<ColumnNullable &>(*result);
            string_output = &assert_cast<ColumnString &>(nullable_string_output->getNestedColumn());
            nullable_string_output->getNullMapData().reserve(num_rows);
        }
        else
        {
            string_output = &assert_cast<ColumnString &>(*result);
        }

        string_output->reserve(num_rows);
    }
    else
    {
        result->reserve(num_rows);
    }

    for (size_t row = 0; row < num_rows; ++row)
    {
        PreparedRowValue prepared_row_value = prepareRowValue(state, typed_value_rows_ptr, row, reader.options.format);
        const VariantValue * output_value = getOutputValue(
            prepared_row_value,
            parsed_subcolumn_path ? &*parsed_subcolumn_path : nullptr,
            reader.options.format);

        if (output_mode == OutputMode::NullableString)
        {
            if (nullable_string_output && (!output_value || output_value->isNull()))
            {
                string_output->insertDefault();
                nullable_string_output->getNullMapData().push_back(UInt8(1));
                continue;
            }

            if (!output_value)
                json_buffer = "null";
            else
                fillVariantValueJSON(*output_value, json_buffer, reader.options.format);
            string_output->insertData(json_buffer.data(), json_buffer.size());
            if (nullable_string_output)
                nullable_string_output->getNullMapData().push_back(UInt8(0));
            continue;
        }

        if (!output_value || output_value->isNull())
        {
            if (!source_info.string_output_uses_json || output_mode != OutputMode::Generic || !output_info.source_subcolumn_name.empty())
            {
                result->insertDefault();
                continue;
            }

            ReadBufferFromString buf(null_json);
            serialization->deserializeTextJSON(*result, buf, reader.options.format);
            continue;
        }

        if (output_mode == OutputMode::Dynamic || output_mode == OutputMode::Object || output_value->exact_type)
        {
            insertValueIntoOutput(*result, output_info.output_type, *output_value, reader.options.format);
            continue;
        }

        fillVariantValueJSON(*output_value, json_buffer, reader.options.format);
        if ((output_mode == OutputMode::Dynamic || is_nullable_output) && json_buffer == "null")
        {
            result->insertDefault();
            continue;
        }

        ReadBufferFromString buf(json_buffer);
        serialization->deserializeTextJSON(*result, buf, reader.options.format);
    }

    return result;
}

}
