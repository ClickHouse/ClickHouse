#pragma once

#include <functional>

#include <Core/Block.h>
#include <DataTypes/DataTypePtr_fwd.h>
#include <Formats/FormatSettings.h>
#include <Core/Field.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Interpreters/PreparedSets.h>
#include <Processors/Chunk.h>
#include <Storages/SelectQueryInfo.h>

namespace DB
{

using FieldVectorPtr = std::shared_ptr<FieldVector>;

class IDataType;

/** Retrieve from the query a condition of the form `key = 'key'`, `key in ('xxx_'), from conjunctions in the WHERE clause.
  * TODO support key like search
  */
std::pair<FieldVectorPtr, bool> getFilterKeys(
    const String & primary_key, const DataTypePtr & primary_key_type, const ActionsDAG * filter_actions_dag, const ContextPtr & context);

std::pair<FieldVectorPtr, bool> getFilterKeys(
    const Names & primary_keys, const DataTypes & primary_key_types, const ActionsDAG * filter_actions_dag, const ContextPtr & context);

template <typename K, typename V>
void fillColumns(const K & key, const V & value, size_t key_pos, const Block & header, MutableColumns & columns)
{
    ReadBufferFromString key_buffer(key);
    ReadBufferFromString value_buffer(value);

    FormatSettings format_settings;
    for (size_t i = 0; i < header.columns(); ++i)
    {
        const auto & serialization = header.getByPosition(i).type->getDefaultSerialization();
        serialization->deserializeBinary(*columns[i], i == key_pos ? key_buffer : value_buffer, format_settings);
    }
}

template <typename S>
void fillColumns(const S & slice, const std::vector<size_t> & pos, const Block & header, MutableColumns & columns)
{
    ReadBufferFromString buffer(slice);
    for (const auto col : pos)
    {
        const auto & serialization = header.getByPosition(col).type->getDefaultSerialization();
        serialization->deserializeBinary(*columns[col], buffer, getDefaultFormatSettings());
    }
}

std::vector<std::string> serializeKeysToRawString(
    FieldVector::const_iterator & it, FieldVector::const_iterator end, DataTypePtr key_column_type, size_t max_block_size);

std::vector<std::string> serializeKeysToRawString(
    FieldVector::const_iterator & it, FieldVector::const_iterator end, const DataTypes & key_column_types, size_t max_block_size);

std::vector<std::string> serializeKeysToRawString(const ColumnWithTypeAndName & keys);

std::vector<std::string> serializeKeysToRawString(
    const ColumnWithTypeAndName & keys, const DataTypePtr & serialization_type, PaddedPODArray<UInt8> * null_map);

/// `-0.` and `0.` are equal but are stored as different keys, so a floating-point zero is looked up with both signs.
/// `raw_keys` and `null_map` have one element for each row of `keys`. `lookup` returns one row for each raw key and
/// updates `null_map`. If a zero was looked up, the result is described by `out_offsets`, as in `IKeyValueEntity::getByKeys`.
Chunk lookupKeysWithBothZeros(
    const ColumnWithTypeAndName & keys,
    const DataTypePtr & serialization_type,
    std::vector<std::string> raw_keys,
    PaddedPODArray<UInt8> & null_map,
    IColumn::Offsets & out_offsets,
    const std::function<Chunk(std::vector<std::string> &)> & lookup);

/// In current implementation redis / keeper can have key with only one column.
size_t getPrimaryKeyPos(const Block & header, const Names & primary_key);

}
