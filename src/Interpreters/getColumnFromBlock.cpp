#include <Columns/ColumnArray.h>
#include <Columns/ColumnCompressed.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/IColumn.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeMapHelpers.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/NullableUtils.h>
#include <DataTypes/Serializations/SerializationArray.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/getColumnFromBlock.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_FOUND_COLUMN_IN_BLOCK;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int QUERY_WAS_CANCELLED;
    extern const int QUERY_WAS_CANCELLED_BY_CLIENT;
    extern const int TIMEOUT_EXCEEDED;
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
    extern const int RESOURCE_LIMIT_EXCEEDED;
}

namespace
{

bool isResourceOrCancellationError(const Exception & e)
{
    const int code = e.code();
    return code == ErrorCodes::MEMORY_LIMIT_EXCEEDED
        || code == ErrorCodes::CANNOT_ALLOCATE_MEMORY
        || code == ErrorCodes::QUERY_WAS_CANCELLED
        || code == ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT
        || code == ErrorCodes::TIMEOUT_EXCEEDED
        || code == ErrorCodes::ABORTED
        || code == ErrorCodes::LOGICAL_ERROR
        || code == ErrorCodes::RESOURCE_LIMIT_EXCEEDED;
}

const Columns * getCompressedParts(const IColumn & column, size_t expected)
{
    const auto * compressed = typeid_cast<const ColumnCompressed *>(&column);
    if (!compressed || compressed->getParts().size() != expected)
        return nullptr;
    return &compressed->getParts();
}

/// Returns what `type.tryGetSubcolumn(subcolumn_name, column.decompress())` would, decompressing only the parts of
/// `column` that the subcolumn consists of, or nullptr if that needs the whole column.
ColumnPtr tryDecompressSubcolumn(const IDataType & type, const IColumn & column, std::string_view subcolumn_name)
{
    switch (type.getTypeId())
    {
        case TypeIndex::String:
        {
            const auto * parts = getCompressedParts(column, 1);
            if (parts && subcolumn_name == "size")
                return arrayOffsetsToSizes(*(*parts)[0]->decompress());
            return nullptr;
        }
        case TypeIndex::Array:
        {
            const auto * parts = getCompressedParts(column, 2);
            if (!parts || subcolumn_name != "size0")
                return nullptr;
            /// `size0` names this array's sizes only when nothing nested claims it, e.g. not for
            /// Array(JSON) or Array(Tuple(size0 ...)) where it resolves to the element instead.
            auto info = type.tryGetSubcolumnInfo(subcolumn_name);
            if (info && SerializationArray::isArraySizesSubcolumn(info->substreams_path))
                return arrayOffsetsToSizes(*(*parts)[1]->decompress());
            return nullptr;
        }
        case TypeIndex::Nullable:
        {
            /// The null map is hidden when the nested type resolves `null` itself, as a JSON does with a path,
            /// see `isHiddenByDynamicSubcolumn` in `subcolumnResolution.cpp`.
            const auto * parts = getCompressedParts(column, 2);
            if (parts && subcolumn_name == "null" && !assert_cast<const DataTypeNullable &>(type).getNestedType()->hasSubcolumn("null"))
                return (*parts)[1]->decompress();
            return nullptr;
        }
        case TypeIndex::Tuple:
        {
            /// A name without a dot can only be an element, not a subcolumn of one.
            if (subcolumn_name.contains('.'))
                return nullptr;
            const auto & names = assert_cast<const DataTypeTuple &>(type).getElementNames();
            const auto * parts = getCompressedParts(column, names.size());
            if (!parts)
                return nullptr;
            for (size_t i = 0; i < names.size(); ++i)
            {
                if (names[i] == subcolumn_name)
                    return (*parts)[i]->decompress();
            }
            return nullptr;
        }
        case TypeIndex::Map:
        {
            const auto * map_parts = getCompressedParts(column, 1);
            const auto * array_parts = map_parts ? getCompressedParts(*(*map_parts)[0], 2) : nullptr;
            if (!array_parts)
                return nullptr;
            const auto & offsets = (*array_parts)[1];
            if (subcolumn_name == "size0")
                return arrayOffsetsToSizes(*offsets->decompress());
            const auto * tuple_parts = getCompressedParts(*(*array_parts)[0], 2);
            if (!tuple_parts)
                return nullptr;
            if (subcolumn_name == "keys")
                return ColumnArray::create((*tuple_parts)[0]->decompress(), offsets->decompress());
            if (subcolumn_name == "values")
                return ColumnArray::create((*tuple_parts)[1]->decompress(), offsets->decompress());
            return nullptr;
        }
        default:
            return nullptr;
    }
}

/// The element `subcolumn_name` of a `Tuple` column and its type, or nullptr if `subcolumn_name` is not an element.
std::pair<ColumnPtr, DataTypePtr> tryGetTupleElement(const IDataType & type, const IColumn & column, std::string_view subcolumn_name)
{
    /// A name without a dot can only be an element, not a subcolumn of one.
    if (type.getTypeId() != TypeIndex::Tuple || subcolumn_name.contains('.'))
        return {};
    const auto * column_tuple = typeid_cast<const ColumnTuple *>(&column);
    if (!column_tuple)
        return {};
    const auto & type_tuple = assert_cast<const DataTypeTuple &>(type);
    const auto & names = type_tuple.getElementNames();
    for (size_t i = 0; i < names.size(); ++i)
    {
        if (names[i] == subcolumn_name)
            return {column_tuple->getColumnPtr(i), type_tuple.getElement(i)};
    }
    return {};
}

}

ColumnPtr tryDecompressArrayOffsets(const IDataType & type, const IColumn & column)
{
    if (!isArray(type))
        return nullptr;
    const auto * parts = getCompressedParts(column, 2);
    return parts ? (*parts)[1]->decompress() : nullptr;
}

ColumnPtr tryGetColumnFromBlock(const Block & block, const NameAndTypePair & requested_column)
{
    const auto * elem = block.findByName(requested_column.getNameInStorage());
    if (!elem)
        return nullptr;

    auto elem_type = elem->type;

    if (!elem->column)
        return nullptr;

    auto elem_column = elem->column->decompress();

    if (requested_column.isSubcolumn())
    {
        auto subcolumn_name = requested_column.getSubcolumnName();
        elem_column = elem_type->tryGetSubcolumn(subcolumn_name, elem_column);
        elem_type = elem_type->tryGetSubcolumnType(subcolumn_name);

        if (!elem_type || !elem_column)
            return nullptr;
    }

    return castColumn({elem_column, elem_type, ""}, requested_column.type);
}

ColumnPtr tryGetSubcolumnFromBlock(const Block & block, const DataTypePtr & requested_column_type, const NameAndTypePair & requested_subcolumn)
{
    const auto * elem = block.findByName(requested_subcolumn.getNameInStorage());
    if (!elem)
        return nullptr;

    auto subcolumn_name = requested_subcolumn.getSubcolumnName();
    if (auto [element_column, element_type] = tryGetTupleElement(*elem->type, *elem->column, subcolumn_name);
        element_column && elem->type->equals(*requested_column_type))
        return castColumn({element_column, element_type, ""}, requested_subcolumn.type);

    bool is_dynamic = elem->type->hasDynamicStructure() || requested_column_type->hasDynamicStructure();

    /// Cast the parent to the requested type first, then extract, when the block's type lacks the subcolumn
    /// (an older type after a metadata-only `ALTER MODIFY COLUMN T -> Nullable(T)`, or a type without the
    /// serialization of the column's codec), or when the types differ and the subcolumn is dynamic (its data
    /// can change after cast). Otherwise extract it from the block directly, without casting the whole parent.
    bool block_type_has_subcolumn = elem->type->tryGetSubcolumnType(subcolumn_name) != nullptr;
    if (isCrossTypeMapKeySubcolumn(elem->type, requested_column_type, subcolumn_name))
    {
        auto source_column = elem->column->decompress()->convertToFullColumnIfConst();
        auto elem_column = extractCrossTypeMapSubcolumn(source_column, elem->type, requested_column_type, subcolumn_name);
        auto elem_type = requested_column_type->tryGetSubcolumnType(subcolumn_name);
        if (!elem_type || !elem_column)
            return nullptr;
        return castColumn({elem_column, elem_type, ""}, requested_subcolumn.type);
    }
    if (!block_type_has_subcolumn || (!elem->type->equals(*requested_column_type) && is_dynamic))
    {
        auto source_column = elem->column->decompress()->convertToFullColumnIfConst();
        auto cast_column = castColumn({source_column, elem->type, ""}, requested_column_type);
        auto elem_column = requested_column_type->tryGetSubcolumn(subcolumn_name, cast_column);
        auto elem_type = requested_column_type->tryGetSubcolumnType(subcolumn_name);

        if (!elem_type || !elem_column)
            return nullptr;

        /// Dynamic subcolumn data already matches after the cast; an extra cast could alter it.
        if (is_dynamic)
            return elem_column;

        return castColumn({elem_column, elem_type, ""}, requested_subcolumn.type);
    }

    auto elem_column = tryDecompressSubcolumn(*elem->type, *elem->column, subcolumn_name);
    if (!elem_column)
        elem_column = elem->type->tryGetSubcolumn(subcolumn_name, elem->column->decompress()->convertToFullColumnIfConst());
    auto elem_type = elem->type->tryGetSubcolumnType(subcolumn_name);

    if (!elem_type || !elem_column)
        return nullptr;

    return castColumn({elem_column, elem_type, ""}, requested_subcolumn.type);
}

ColumnPtr extractCrossTypeMapSubcolumn(
    const ColumnPtr & source_column,
    const DataTypePtr & source_type,
    const DataTypePtr & target_type,
    std::string_view subcolumn_name)
{
    if (const auto * column_const = checkAndGetColumn<ColumnConst>(source_column.get()))
    {
        auto res = extractCrossTypeMapSubcolumn(column_const->getDataColumnPtr(), source_type, target_type, subcolumn_name);
        return res ? ColumnConst::create(std::move(res), column_const->size()) : nullptr;
    }

    auto target_info = target_type->tryGetSubcolumnInfo(subcolumn_name);
    if (!target_info || target_info->substreams_path.empty()
        || target_info->substreams_path.back().type != ISerialization::Substream::MapKeyValue)
    {
        auto full_source = source_column->decompress()->convertToFullColumnIfConst();
        auto converted = castColumn({full_source, source_type, ""}, target_type);
        return target_type->getSubcolumn(subcolumn_name, converted);
    }

    const auto & path = target_info->substreams_path;

    auto extract_map_leaf = [](
        const ColumnPtr & cur_src_col,
        const DataTypeMap & src_map,
        const DataTypeMap & tgt_map,
        std::string_view leaf_name) -> std::pair<ColumnPtr, DataTypePtr>
    {
        const bool exists_only = leaf_name.starts_with(DataTypeMap::EXISTS_SUBCOLUMN_PREFIX);
        const DataTypePtr result_type = exists_only
            ? DataTypePtr(make_intrusive<DataTypeUInt8>())
            : tgt_map.getValueType();

        auto target_key_col = tgt_map.tryParseSubcolumnKey(leaf_name);
        if (!target_key_col)
            return {nullptr, nullptr};

        const auto full_map_col = cur_src_col->decompress()->convertToFullIfWrapped();
        const auto & col_map = assert_cast<const ColumnMap &>(*full_map_col);
        const auto & col_array = col_map.getNestedColumn();
        const auto & offsets = col_array.getOffsets();
        const auto & col_tuple = col_map.getNestedData();
        const ColumnPtr & keys_k1_col = col_tuple.getColumnPtr(0);
        const ColumnPtr & vals_v1_col = col_tuple.getColumnPtr(1);
        const size_t num_rows = offsets.size();

        const DataTypePtr & k1 = src_map.getKeyType();
        const DataTypePtr & v1 = src_map.getValueType();
        const DataTypePtr & k2 = tgt_map.getKeyType();
        const DataTypePtr & v2 = tgt_map.getValueType();

        ColumnPtr converted_keys;
        ColumnPtr converted_keys_null_holder;
        const UInt8 * converted_keys_null_map = nullptr;

        if (keys_k1_col->empty())
        {
            converted_keys = k2->createColumn();
        }
        else if (k1->equals(*k2) && k1->getName() == k2->getName())
        {
            converted_keys = keys_k1_col;
        }
        else
        {
            try
            {
                converted_keys = castColumn({keys_k1_col, k1, ""}, k2)->convertToFullColumnIfConst();
            }
            catch (const Exception & e)
            {
                if (isResourceOrCancellationError(e))
                    throw;

                /// An unconvertible sibling key must not disclose its value in an exception AND must not
                /// change the conversion semantics of other keys in the same block (e.g. `'257' -> UInt8(1)`
                /// under ordinary `castColumn` vs `NULL` under `castColumnAccurateOrNull`). Cast each key
                /// individually with ordinary `castColumn` and treat only throwing keys as non-matching.
                /// Propagate resource / cancellation / logical errors instead of silently dropping valid keys.
                const size_t total_keys = keys_k1_col->size();
                auto fallback_keys = k2->createColumn();
                fallback_keys->reserve(total_keys);
                auto fallback_nulls = ColumnUInt8::create(total_keys, static_cast<UInt8>(0));
                auto & fallback_null_data = fallback_nulls->getData();
                for (size_t j = 0; j < total_keys; ++j)
                {
                    auto single_k1 = keys_k1_col->cloneEmpty();
                    single_k1->insertFrom(*keys_k1_col, j);
                    ColumnPtr single_k2;
                    bool converted_ok = false;
                    try
                    {
                        single_k2 = castColumn({ColumnPtr(std::move(single_k1)), k1, ""}, k2)->convertToFullColumnIfConst();
                        converted_ok = true;
                    }
                    catch (const Exception & elem_e)
                    {
                        if (isResourceOrCancellationError(elem_e))
                            throw;
                    }
                    if (converted_ok)
                    {
                        fallback_keys->insertFrom(*single_k2, 0);
                    }
                    else
                    {
                        fallback_keys->insertDefault();
                        fallback_null_data[j] = 1;
                    }
                }
                converted_keys = std::move(fallback_keys);
                converted_keys_null_holder = std::move(fallback_nulls);
                converted_keys_null_map = fallback_null_data.data();
            }
        }

        const ColumnPtr cmp_keys = converted_keys->convertToFullColumnIfLowCardinality();
        const ColumnPtr cmp_target = target_key_col->convertToFullColumnIfLowCardinality();

        if (exists_only)
        {
            auto res = ColumnUInt8::create(num_rows, static_cast<UInt8>(0));
            auto & res_data = res->getData();
            size_t prev_offset = 0;
            for (size_t row = 0; row < num_rows; ++row)
            {
                const size_t cur_offset = offsets[row];
                for (size_t j = prev_offset; j < cur_offset; ++j)
                {
                    if (converted_keys_null_map && converted_keys_null_map[j])
                        continue;
                    if (cmp_keys->compareAt(j, 0, *cmp_target, /*nan_direction_hint=*/1) == 0)
                    {
                        res_data[row] = 1;
                        break;
                    }
                }
                prev_offset = cur_offset;
            }
            return {std::move(res), result_type};
        }

        auto matched_v1 = vals_v1_col->cloneEmpty();
        std::vector<size_t> matched_rows;
        matched_rows.reserve(num_rows);
        size_t prev_offset = 0;
        for (size_t row = 0; row < num_rows; ++row)
        {
            const size_t cur_offset = offsets[row];
            for (size_t j = prev_offset; j < cur_offset; ++j)
            {
                if (converted_keys_null_map && converted_keys_null_map[j])
                    continue;
                if (cmp_keys->compareAt(j, 0, *cmp_target, /*nan_direction_hint=*/1) == 0)
                {
                    matched_v1->insertFrom(*vals_v1_col, j);
                    matched_rows.push_back(row);
                    break;
                }
            }
            prev_offset = cur_offset;
        }

        if (matched_rows.empty())
        {
            auto res = v2->createColumn();
            res->insertManyDefaults(num_rows);
            return {std::move(res), result_type};
        }

        ColumnPtr converted_matched_v2 = (v1->equals(*v2) && v1->getName() == v2->getName())
            ? ColumnPtr(std::move(matched_v1))
            : castColumn({ColumnPtr(std::move(matched_v1)), v1, ""}, v2)->convertToFullColumnIfConst();

        if (matched_rows.size() == num_rows)
            return {std::move(converted_matched_v2), result_type};

        auto res = v2->createColumn();
        res->reserve(num_rows);
        size_t next_match = 0;
        for (size_t row = 0; row < num_rows; ++row)
        {
            if (next_match < matched_rows.size() && matched_rows[next_match] == row)
            {
                res->insertFrom(*converted_matched_v2, next_match);
                ++next_match;
            }
            else
            {
                res->insertDefault();
            }
        }
        return {std::move(res), result_type};
    };

    auto compute_subpath_type = [&](size_t start_idx, const DataTypePtr & cur_tgt_type) -> DataTypePtr
    {
        std::function<DataTypePtr(size_t, const DataTypePtr &)> walk = [&](size_t idx, const DataTypePtr & tgt) -> DataTypePtr
        {
            const auto & step = path[idx];
            if (idx + 1 == path.size())
            {
                const auto * tgt_map = typeid_cast<const DataTypeMap *>(tgt.get());
                if (!tgt_map)
                    return nullptr;
                return step.name_of_substream.starts_with(DataTypeMap::EXISTS_SUBCOLUMN_PREFIX)
                    ? DataTypePtr(make_intrusive<DataTypeUInt8>())
                    : tgt_map->getValueType();
            }
            if (const auto * tgt_map = typeid_cast<const DataTypeMap *>(tgt.get()))
                return walk(idx, tgt_map->getNestedType());
            switch (step.type)
            {
                case ISerialization::Substream::ArrayElements:
                {
                    const auto * arr = typeid_cast<const DataTypeArray *>(tgt.get());
                    if (!arr)
                        return nullptr;
                    auto inner = walk(idx + 1, arr->getNestedType());
                    return inner ? make_intrusive<DataTypeArray>(std::move(inner)) : nullptr;
                }
                case ISerialization::Substream::NullableElements:
                {
                    const auto * nul = typeid_cast<const DataTypeNullable *>(tgt.get());
                    if (!nul)
                        return nullptr;
                    auto inner = walk(idx + 1, nul->getNestedType());
                    return inner ? NullableSubcolumnCreator(nullptr).create(inner) : nullptr;
                }
                case ISerialization::Substream::TupleElement:
                {
                    const auto * tup = typeid_cast<const DataTypeTuple *>(tgt.get());
                    if (!tup)
                        return nullptr;
                    auto pos = tup->tryGetPositionByName(step.name_of_substream);
                    return pos ? walk(idx + 1, tup->getElement(*pos)) : nullptr;
                }
                default:
                    return nullptr;
            }
        };
        return walk(start_idx, cur_tgt_type);
    };

    std::function<std::pair<ColumnPtr, DataTypePtr>(ColumnPtr, const DataTypePtr &, const DataTypePtr &, size_t)> descend
        = [&](ColumnPtr cur_src_col, const DataTypePtr & cur_src_type, const DataTypePtr & cur_tgt_type, size_t idx)
        -> std::pair<ColumnPtr, DataTypePtr>
    {
        cur_src_col = cur_src_col->decompress()->convertToFullIfWrapped();
        const auto & step = path[idx];

        /// Unwrap a source `Nullable` when the target at this level is non-`Nullable` so NULL rows
        /// get defaults without triggering conversion errors on hidden nested data.
        if (step.type != ISerialization::Substream::NullableElements && cur_src_type->isNullable() && !cur_tgt_type->isNullable())
        {
            const auto & src_null_type = assert_cast<const DataTypeNullable &>(*cur_src_type);
            const auto & col_null = assert_cast<const ColumnNullable &>(*cur_src_col);
            const auto null_map = col_null.tryGetNullMapData();
            const size_t n = col_null.size();
            if (!null_map)
                return descend(col_null.getNestedColumnPtr(), src_null_type.getNestedType(), cur_tgt_type, idx);

            IColumn::Filter filter(n);
            size_t non_null_count = 0;
            for (size_t i = 0; i < n; ++i)
            {
                const UInt8 valid = (*null_map)[i] == 0 ? 1 : 0;
                filter[i] = valid;
                non_null_count += valid;
            }
            if (non_null_count == n)
                return descend(col_null.getNestedColumnPtr(), src_null_type.getNestedType(), cur_tgt_type, idx);
            if (non_null_count == 0)
            {
                auto res_type = compute_subpath_type(idx, cur_tgt_type);
                if (!res_type)
                    return {nullptr, nullptr};
                auto res = res_type->createColumn();
                res->insertManyDefaults(n);
                return {std::move(res), std::move(res_type)};
            }
            auto filtered_nested = col_null.getNestedColumnPtr()->filter(filter, non_null_count);
            auto [filtered_res, res_type] = descend(std::move(filtered_nested), src_null_type.getNestedType(), cur_tgt_type, idx);
            if (!filtered_res || !res_type)
                return {nullptr, nullptr};
            auto full_res = res_type->createColumn();
            full_res->reserve(n);
            size_t valid_idx = 0;
            for (size_t i = 0; i < n; ++i)
            {
                if (filter[i])
                    full_res->insertFrom(*filtered_res, valid_idx++);
                else
                    full_res->insertDefault();
            }
            return {std::move(full_res), std::move(res_type)};
        }

        if (idx + 1 == path.size())
        {
            const auto * src_map = typeid_cast<const DataTypeMap *>(cur_src_type.get());
            const auto * tgt_map = typeid_cast<const DataTypeMap *>(cur_tgt_type.get());
            if (!src_map || !tgt_map)
                return {nullptr, nullptr};
            return extract_map_leaf(cur_src_col, *src_map, *tgt_map, step.name_of_substream);
        }

        /// Outer `Map` on the path (e.g. `nm.values.exists_01` for `Map(K, Map(K2, V2))`):
        /// unwrap both `ColumnMap`s to their `Array(Tuple(keys, values))` representation.
        if (const auto * src_map = typeid_cast<const DataTypeMap *>(cur_src_type.get());
            src_map && isMap(*cur_tgt_type))
        {
            const auto & tgt_map = assert_cast<const DataTypeMap &>(*cur_tgt_type);
            const auto & col_map = assert_cast<const ColumnMap &>(*cur_src_col);
            return descend(col_map.getNestedColumnPtr(), src_map->getNestedType(), tgt_map.getNestedType(), idx);
        }

        switch (step.type)
        {
            case ISerialization::Substream::ArrayElements:
            {
                const auto * src_arr = typeid_cast<const DataTypeArray *>(cur_src_type.get());
                const auto * tgt_arr = typeid_cast<const DataTypeArray *>(cur_tgt_type.get());
                if (!src_arr || !tgt_arr)
                    return {nullptr, nullptr};
                const auto & col_arr = assert_cast<const ColumnArray &>(*cur_src_col);
                auto [nested_res, nested_type] = descend(col_arr.getDataPtr(), src_arr->getNestedType(), tgt_arr->getNestedType(), idx + 1);
                if (!nested_res || !nested_type)
                    return {nullptr, nullptr};
                return {ColumnArray::create(nested_res, col_arr.getOffsetsPtr()), make_intrusive<DataTypeArray>(std::move(nested_type))};
            }
            case ISerialization::Substream::NullableElements:
            {
                const auto * tgt_null = typeid_cast<const DataTypeNullable *>(cur_tgt_type.get());
                if (!tgt_null)
                    return {nullptr, nullptr};
                if (const auto * src_null = typeid_cast<const DataTypeNullable *>(cur_src_type.get()))
                {
                    const auto & col_null = assert_cast<const ColumnNullable &>(*cur_src_col);
                    const auto null_map = col_null.tryGetNullMapData();
                    const size_t n = col_null.size();
                    NullableSubcolumnCreator creator(col_null.tryGetNullMapColumnPtr());
                    if (!null_map)
                    {
                        auto [nested_res, nested_type] = descend(col_null.getNestedColumnPtr(), src_null->getNestedType(), tgt_null->getNestedType(), idx + 1);
                        if (!nested_res || !nested_type)
                            return {nullptr, nullptr};
                        return {creator.create(nested_res, nested_type), creator.create(nested_type)};
                    }

                    IColumn::Filter filter(n);
                    size_t non_null_count = 0;
                    for (size_t i = 0; i < n; ++i)
                    {
                        const UInt8 valid = (*null_map)[i] == 0 ? 1 : 0;
                        filter[i] = valid;
                        non_null_count += valid;
                    }
                    if (non_null_count == n)
                    {
                        auto [nested_res, nested_type] = descend(col_null.getNestedColumnPtr(), src_null->getNestedType(), tgt_null->getNestedType(), idx + 1);
                        if (!nested_res || !nested_type)
                            return {nullptr, nullptr};
                        return {creator.create(nested_res, nested_type), creator.create(nested_type)};
                    }
                    if (non_null_count == 0)
                    {
                        auto nested_type = compute_subpath_type(idx + 1, tgt_null->getNestedType());
                        if (!nested_type)
                            return {nullptr, nullptr};
                        auto nested_res = nested_type->createColumn();
                        nested_res->insertManyDefaults(n);
                        return {creator.create(std::move(nested_res), nested_type), creator.create(nested_type)};
                    }
                    auto filtered_nested = col_null.getNestedColumnPtr()->filter(filter, non_null_count);
                    auto [filtered_res, nested_type] = descend(std::move(filtered_nested), src_null->getNestedType(), tgt_null->getNestedType(), idx + 1);
                    if (!filtered_res || !nested_type)
                        return {nullptr, nullptr};
                    auto full_nested_res = nested_type->createColumn();
                    full_nested_res->reserve(n);
                    size_t valid_idx = 0;
                    for (size_t i = 0; i < n; ++i)
                    {
                        if (filter[i])
                            full_nested_res->insertFrom(*filtered_res, valid_idx++);
                        else
                            full_nested_res->insertDefault();
                    }
                    return {creator.create(std::move(full_nested_res), nested_type), creator.create(nested_type)};
                }

                auto [nested_res, nested_type] = descend(cur_src_col, cur_src_type, tgt_null->getNestedType(), idx + 1);
                if (!nested_res || !nested_type)
                    return {nullptr, nullptr};
                NullableSubcolumnCreator creator(ColumnUInt8::create(nested_res->size(), static_cast<UInt8>(0)));
                return {creator.create(nested_res, nested_type), creator.create(nested_type)};
            }
            case ISerialization::Substream::TupleElement:
            {
                const auto * src_tuple = typeid_cast<const DataTypeTuple *>(cur_src_type.get());
                const auto * tgt_tuple = typeid_cast<const DataTypeTuple *>(cur_tgt_type.get());
                if (!src_tuple || !tgt_tuple || src_tuple->getCustomSerialization() || tgt_tuple->getCustomSerialization())
                    return {nullptr, nullptr};
                const auto tgt_pos = tgt_tuple->tryGetPositionByName(step.name_of_substream);
                if (!tgt_pos)
                    return {nullptr, nullptr};
                std::optional<size_t> src_pos;
                if (src_tuple->hasExplicitNames() && tgt_tuple->hasExplicitNames())
                {
                    const bool by_name = std::ranges::any_of(tgt_tuple->getElementNames(), [&](const String & n)
                    {
                        return src_tuple->tryGetPositionByName(n).has_value();
                    });
                    if (by_name)
                    {
                        src_pos = src_tuple->tryGetPositionByName(step.name_of_substream);
                        if (!src_pos)
                        {
                            auto res_type = compute_subpath_type(idx + 1, tgt_tuple->getElement(*tgt_pos));
                            if (!res_type)
                                return {nullptr, nullptr};
                            auto res = res_type->createColumn();
                            res->insertManyDefaults(cur_src_col->size());
                            return {std::move(res), std::move(res_type)};
                        }
                    }
                    else if (*tgt_pos < src_tuple->getElements().size())
                    {
                        src_pos = tgt_pos;
                    }
                }
                else if (*tgt_pos < src_tuple->getElements().size())
                {
                    src_pos = tgt_pos;
                }
                if (!src_pos)
                {
                    /// Missing trailing positional element (e.g. `Tuple(Map(UInt32, UInt8))` read through
                    /// `Merge` as `Tuple(Map(String, UInt8), Map(String, UInt8))`): fill with default values,
                    /// matching `addCastWithTupleElementsByPosition`.
                    auto res_type = compute_subpath_type(idx + 1, tgt_tuple->getElement(*tgt_pos));
                    if (!res_type)
                        return {nullptr, nullptr};
                    auto res = res_type->createColumn();
                    res->insertManyDefaults(cur_src_col->size());
                    return {std::move(res), std::move(res_type)};
                }
                const auto & col_tuple = assert_cast<const ColumnTuple &>(*cur_src_col);
                return descend(col_tuple.getColumnPtr(*src_pos), src_tuple->getElement(*src_pos), tgt_tuple->getElement(*tgt_pos), idx + 1);
            }
            default:
                return {nullptr, nullptr};
        }
    };

    if (auto [extracted, _] = descend(source_column, source_type, target_type, 0); extracted)
        return extracted;

    /// Fallback for non-matching outer container kinds (e.g. `Variant` / `Dynamic` / `String` -> `Map`).
    auto full_source = source_column->decompress()->convertToFullColumnIfConst();
    auto converted = castColumn({full_source, source_type, ""}, target_type);
    return target_type->getSubcolumn(subcolumn_name, converted);
}

ColumnPtr getColumnFromBlock(const Block & block, const NameAndTypePair & requested_column)
{
    auto result_column = tryGetColumnFromBlock(block, requested_column);
    if (!result_column)
        throw Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK,
            "Not found column or subcolumn {} in block. There are only columns: {}",
                requested_column.name, block.dumpNames());

    return result_column;
}

}
