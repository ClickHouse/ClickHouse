#include <Columns/ColumnArray.h>
#include <Columns/ColumnCompressed.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnTuple.h>
#include <Columns/IColumn.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeMapHelpers.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Serializations/SerializationArray.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/getColumnFromBlock.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_FOUND_COLUMN_IN_BLOCK;
}

namespace
{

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

ColumnPtr tryExtractAlteredMapKeySubcolumn(
    const ColumnPtr & source_owner_col,
    const DataTypePtr & source_owner_type,
    const DataTypePtr & target_owner_type,
    std::string_view key_subcolumn_name)
{
    if (!source_owner_col || !source_owner_type || !target_owner_type)
        return nullptr;

    ColumnPtr cur_col = removeSpecialRepresentations(source_owner_col->convertToFullColumnIfConst())->convertToFullColumnIfConst();
    DataTypePtr cur_src_type = source_owner_type;
    DataTypePtr cur_dst_type = target_owner_type;

    std::vector<ColumnPtr> outer_array_offsets;
    while (const auto * src_arr_type = typeid_cast<const DataTypeArray *>(cur_src_type.get()))
    {
        const auto * dst_arr_type = typeid_cast<const DataTypeArray *>(cur_dst_type.get());
        if (!dst_arr_type)
            return nullptr;
        const auto * arr_col = typeid_cast<const ColumnArray *>(cur_col.get());
        if (!arr_col)
            return nullptr;
        outer_array_offsets.push_back(arr_col->getOffsetsPtr());
        cur_col = removeSpecialRepresentations(arr_col->getDataPtr()->convertToFullColumnIfConst())->convertToFullColumnIfConst();
        cur_src_type = src_arr_type->getNestedType();
        cur_dst_type = dst_arr_type->getNestedType();
    }

    const auto * src_map_type = typeid_cast<const DataTypeMap *>(cur_src_type.get());
    const auto * dst_map_type = typeid_cast<const DataTypeMap *>(cur_dst_type.get());
    const auto * map_col = typeid_cast<const ColumnMap *>(cur_col.get());
    if (!src_map_type || !dst_map_type || !map_col)
        return nullptr;

    auto target_key_col = dst_map_type->tryParseSubcolumnKey(key_subcolumn_name);
    if (!target_key_col)
        return nullptr;

    const auto & nested_array = map_col->getNestedColumn();
    const auto & nested_data = map_col->getNestedData();
    const size_t num_rows = map_col->size();

    ColumnPtr keys_col = nested_data.getColumnPtr(0);
    const ColumnPtr & values_col = nested_data.getColumnPtr(1);
    const DataTypePtr & src_key_type = src_map_type->getKeyType();
    const DataTypePtr & dst_key_type = dst_map_type->getKeyType();
    const DataTypePtr & src_val_type = src_map_type->getValueType();
    const DataTypePtr & dst_val_type = dst_map_type->getValueType();

    if (!src_key_type->equals(*dst_key_type))
        keys_col = removeSpecialRepresentations(
            castColumn({keys_col, src_key_type, ""}, dst_key_type)->convertToFullColumnIfConst())->convertToFullColumnIfConst();
    else
        keys_col = removeSpecialRepresentations(keys_col->convertToFullColumnIfConst())->convertToFullColumnIfConst();

    MutableColumnPtr result_col = dst_val_type->createColumn();
    if (num_rows > 0)
    {
        PaddedPODArray<size_t> matched_positions;
        findKeyPositionsInMap(*keys_col, nested_array.getOffsets(), *target_key_col, 0, num_rows, matched_positions);

        if (src_val_type->equals(*dst_val_type))
        {
            result_col->reserve(num_rows);
            for (size_t i = 0; i < num_rows; ++i)
            {
                if (matched_positions[i] != MAP_KEY_NOT_FOUND)
                    result_col->insertFrom(*values_col, matched_positions[i]);
                else
                    result_col->insertDefault();
            }
        }
        else
        {
            MutableColumnPtr matched_old_values = src_val_type->createColumn();
            for (size_t i = 0; i < num_rows; ++i)
            {
                if (matched_positions[i] != MAP_KEY_NOT_FOUND)
                    matched_old_values->insertFrom(*values_col, matched_positions[i]);
            }

            if (matched_old_values->empty())
            {
                result_col->insertManyDefaults(num_rows);
            }
            else
            {
                ColumnPtr matched_new_values = removeSpecialRepresentations(
                    castColumn({std::move(matched_old_values), src_val_type, ""}, dst_val_type)->convertToFullColumnIfConst())
                    ->convertToFullColumnIfConst();
                result_col->reserve(num_rows);
                size_t dense_idx = 0;
                for (size_t i = 0; i < num_rows; ++i)
                {
                    if (matched_positions[i] != MAP_KEY_NOT_FOUND)
                        result_col->insertFrom(*matched_new_values, dense_idx++);
                    else
                        result_col->insertDefault();
                }
            }
        }
    }

    ColumnPtr wrapped = std::move(result_col);
    for (auto it = outer_array_offsets.rbegin(); it != outer_array_offsets.rend(); ++it)
        wrapped = ColumnArray::create(std::move(wrapped), *it);

    return wrapped;
}

ColumnPtr tryGetSubcolumnFromBlock(const Block & block, const DataTypePtr & requested_column_type, const NameAndTypePair & requested_subcolumn)
{
    auto subcolumn_name = requested_subcolumn.getSubcolumnName();
    const auto * elem = block.findByName(requested_subcolumn.getNameInStorage());
    if (!elem)
    {
        /// For a nested `Map` key subcolumn (e.g. `t.m.key_a` inside `Tuple(m Map(...), ...)`),
        /// `MergeTree` may inject only the enclosing `Map` subcolumn (`t.m`) to avoid reading or
        /// converting unrelated sibling elements of `t`.
        if (auto split = trySplitMapKeyValueSubcolumn(*requested_column_type, subcolumn_name);
            split && !split->owner_subcolumn_name.empty())
        {
            auto owner_column_name = Nested::concatenateName(requested_subcolumn.getNameInStorage(), split->owner_subcolumn_name);
            if (block.has(owner_column_name))
            {
                return tryGetSubcolumnFromBlock(
                    block,
                    split->owner_type,
                    NameAndTypePair{owner_column_name, split->key_subcolumn_name, split->owner_type, requested_subcolumn.type});
            }
        }
        return nullptr;
    }

    if (auto [element_column, element_type] = tryGetTupleElement(*elem->type, *elem->column, subcolumn_name);
        element_column && elem->type->equals(*requested_column_type))
        return castColumn({element_column, element_type, ""}, requested_subcolumn.type);

    const bool types_differ = !elem->type->equals(*requested_column_type);
    const bool is_dynamic = elem->type->hasDynamicStructure() || requested_column_type->hasDynamicStructure();
    const bool is_map_key_subcolumn = isAlteredMapKeyValueSubcolumn(*elem->type, *requested_column_type, subcolumn_name);

    /// For an altered `Map` key subcolumn (top-level or nested inside a container such as `Tuple`),
    /// extract and cast only the enclosing `Map` owner's keys (if the key type changed) and only the
    /// values matching the requested key so neither unread sibling `Tuple` members nor unrequested
    /// `Map` entries with unconvertible values are cast.
    if (is_map_key_subcolumn)
    {
        if (auto split = trySplitMapKeyValueSubcolumn(*requested_column_type, subcolumn_name))
        {
            if (split->owner_subcolumn_name.empty())
            {
                if (auto extracted = tryExtractAlteredMapKeySubcolumn(
                        elem->column->decompress(), elem->type, split->owner_type, split->key_subcolumn_name))
                {
                    auto elem_type = split->owner_type->tryGetSubcolumnType(split->key_subcolumn_name);
                    if (!elem_type)
                        return nullptr;
                    return castColumn({std::move(extracted), elem_type, ""}, requested_subcolumn.type);
                }
            }
            else if (auto owner_type_in_block = elem->type->tryGetSubcolumnType(split->owner_subcolumn_name))
            {
                auto owner_col = tryDecompressSubcolumn(*elem->type, *elem->column, split->owner_subcolumn_name);
                if (!owner_col)
                    owner_col = elem->type->tryGetSubcolumn(
                        split->owner_subcolumn_name, elem->column->decompress()->convertToFullColumnIfConst());
                if (owner_col)
                {
                    auto elem_type = split->owner_type->tryGetSubcolumnType(split->key_subcolumn_name);
                    if (!elem_type)
                        return nullptr;

                    if (auto extracted = tryExtractAlteredMapKeySubcolumn(
                            owner_col, owner_type_in_block, split->owner_type, split->key_subcolumn_name))
                        return castColumn({std::move(extracted), elem_type, ""}, requested_subcolumn.type);

                    auto cast_owner = castColumn({owner_col->convertToFullColumnIfConst(), owner_type_in_block, ""}, split->owner_type);
                    auto elem_column = split->owner_type->tryGetSubcolumn(split->key_subcolumn_name, cast_owner);
                    if (!elem_column)
                        return nullptr;
                    return castColumn({elem_column, elem_type, ""}, requested_subcolumn.type);
                }
            }
        }
    }

    /// Cast the parent to the requested type first, then extract, when the block's type lacks the subcolumn
    /// (an older type after a metadata-only `ALTER MODIFY COLUMN T -> Nullable(T)`, or a type without the
    /// serialization of the column's codec), or when the types differ and the subcolumn is dynamic or a `Map`
    /// key lookup (both key matching and missing-key defaults can change after cast). Otherwise extract it
    /// from the block directly, without casting the whole parent.
    bool block_type_has_subcolumn = elem->type->tryGetSubcolumnType(subcolumn_name) != nullptr;
    if (!block_type_has_subcolumn || (types_differ && (is_dynamic || is_map_key_subcolumn)))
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
