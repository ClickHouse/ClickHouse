#include <DataTypes/Serializations/SerializationMap.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/SerializationArray.h>
#include <DataTypes/Serializations/SerializationBool.h>
#include <DataTypes/Serializations/SerializationMapKeysOrValues.h>
#include <DataTypes/Serializations/SerializationMapSize.h>
#include <DataTypes/Serializations/SerializationNamed.h>
#include <DataTypes/Serializations/SerializationNumber.h>
#include <DataTypes/Serializations/SerializationNullable.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Core/Field.h>
#include <Formats/FormatSettings.h>
#include <Formats/JSONUtils.h>
#include <Formats/ParseError.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Common/SipHash.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/assert_cast.h>

#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int CANNOT_READ_MAP_FROM_TEXT;
    extern const int LOGICAL_ERROR;
    extern const int TOO_LARGE_ARRAY_SIZE;
    extern const int INCORRECT_DATA;
}

UInt128 SerializationMap::getHash(const SerializationPtr & nested_, MergeTreeMapSerializationVersion serialization_version_)
{
    SipHash hash;
    hash.update("Map");
    hash.update(nested_->getHash());
    hash.update(static_cast<UInt8>(serialization_version_));
    return hash.get128();
}

namespace
{

/// The JSON value of these types is not a string, so `deserializeTextJSON` cannot read a key of such a type from a JSON string.
bool isJSONKeyReadAsText(const DataTypePtr & key_type)
{
    auto type = removeLowCardinality(key_type);
    WhichDataType which(type);
    return which.isArray() || which.isTuple() || which.isMap() || which.isObject() || which.isQBit()
        || (which.isUInt8() && typeid_cast<const SerializationBool *>(type->getCustomSerialization()));
}

}

SerializationMap::SerializationMap(
    const SerializationPtr & key_serialization_,
    const SerializationPtr & value_serialization_,
    const DataTypePtr & key_type_,
    const DataTypePtr & value_type_,
    const SerializationPtr & nested_serialization_,
    MergeTreeMapSerializationVersion serialization_version_)
    : key_serialization(key_serialization_)
    , value_serialization(value_serialization_)
    , key_type(key_type_)
    , value_type(value_type_)
    , nested_serialization(nested_serialization_)
    , serialization_version(serialization_version_)
    , json_key_is_text(isJSONKeyReadAsText(key_type_))
{
}

static const IColumn & extractNestedColumn(const IColumn & column)
{
    return assert_cast<const ColumnMap &>(column).getNestedColumn();
}

static IColumn & extractNestedColumn(IColumn & column)
{
    return assert_cast<ColumnMap &>(column).getNestedColumn();
}

void SerializationMap::serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const auto & map = field.safeGet<Map>();
    writeVarUInt(map.size(), ostr);
    for (const auto & elem : map)
    {
        const auto & tuple = elem.safeGet<Tuple>();
        chassert(tuple.size() == 2);
        key_serialization->serializeBinary(tuple[0], ostr, settings);
        value_serialization->serializeBinary(tuple[1], ostr, settings);
    }
}

void SerializationMap::deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings & settings) const
{
    size_t size = 0;
    readVarUInt(size, istr);
    if (settings.binary.max_binary_array_size && size > settings.binary.max_binary_array_size)
        throw Exception(
            ErrorCodes::TOO_LARGE_ARRAY_SIZE,
            "Too large map size: {}. The maximum is: {}. To increase the maximum, use setting "
            "format_binary_max_array_size",
            size,
            settings.binary.max_binary_array_size);
    field = Map();
    Map & map = field.safeGet<Map>();
    map.reserve(size);
    for (size_t i = 0; i < size; ++i)
    {
        Tuple tuple(2);
        key_serialization->deserializeBinary(tuple[0], istr, settings);
        value_serialization->deserializeBinary(tuple[1], istr, settings);
        map.push_back(std::move(tuple));
    }
}

void SerializationMap::serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    nested_serialization->serializeBinary(extractNestedColumn(column), row_num, ostr, settings);
}

void SerializationMap::deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    nested_serialization->deserializeBinary(extractNestedColumn(column), istr, settings);
}

void SerializationMap::serializeForHashCalculation(const IColumn & column, size_t row_num, WriteBuffer & ostr) const
{
    nested_serialization->serializeForHashCalculation(extractNestedColumn(column), row_num, ostr);
}

void SerializationMap::readMapSafe(DB::IColumn & column, absl::FunctionRef<void()> read_func)
{
    size_t initial_size = column.size();
    try
    {
        read_func();
    }
    catch (...)
    {
        ColumnMap & column_map = assert_cast<ColumnMap &>(column);
        ColumnArray & column_array = column_map.getNestedColumn();
        ColumnArray::Offsets & offsets = column_array.getOffsets();
        ColumnTuple & nested_columns = column_map.getNestedData();
        IColumn & keys_column = nested_columns.getColumn(0);
        IColumn & values_column = nested_columns.getColumn(1);

        if (offsets.size() > initial_size)
        {
            chassert(offsets.size() - initial_size == 1);
            offsets.pop_back();
        }

        if (keys_column.size() > offsets.back())
            keys_column.popBack(keys_column.size() - offsets.back());

        if (values_column.size() > offsets.back())
            values_column.popBack(values_column.size() - offsets.back());

        throw;
    }
}

SerializationPtr SerializationMap::create(
    const SerializationPtr & key_serialization_,
    const SerializationPtr & value_serialization_,
    const DataTypePtr & key_type_,
    const DataTypePtr & value_type_,
    const SerializationPtr & nested_serialization_,
    MergeTreeMapSerializationVersion serialization_version_)
{
    if (!nested_serialization_->supportsPooling())
        return std::shared_ptr<ISerialization>(
            new SerializationMap(key_serialization_, value_serialization_, key_type_, value_type_, nested_serialization_, serialization_version_));
    return ISerialization::pooled(
        getHash(nested_serialization_, serialization_version_),
        [&] { return new SerializationMap(key_serialization_, value_serialization_, key_type_, value_type_, nested_serialization_, serialization_version_); });
}

namespace
{

bool isMapNestedTupleElementSubcolumn(const ISerialization::SubstreamPath & path, std::string_view element_name)
{
    using Substream = ISerialization::Substream;
    return path.size() >= 2
        && path[path.size() - 2].type == Substream::ArrayElements
        && path.back().type == Substream::TupleElement
        && path.back().name_of_substream == element_name;
}

}

bool SerializationMap::isKeysSubcolumn(const SubstreamPath & path)
{
    return isMapNestedTupleElementSubcolumn(path, "keys");
}

bool SerializationMap::isValuesSubcolumn(const SubstreamPath & path)
{
    return isMapNestedTupleElementSubcolumn(path, "values");
}

bool SerializationMap::isKeyValueSubcolumn(const SubstreamPath & path)
{
    return !path.empty() && path.back().type == Substream::MapKeyValue;
}

template <typename KeyWriter, typename ValueWriter>
void SerializationMap::serializeTextImpl(
    const IColumn & column,
    size_t row_num,
    WriteBuffer & ostr,
    KeyWriter && key_writer,
    ValueWriter && value_writer) const
{
    const auto & column_map = assert_cast<const ColumnMap &>(column);

    const auto & nested_array = column_map.getNestedColumn();
    const auto & nested_tuple = column_map.getNestedData();
    const auto & offsets = nested_array.getOffsets();

    size_t offset = offsets[static_cast<ssize_t>(row_num) - 1];
    size_t next_offset = offsets[row_num];

    writeChar('{', ostr);
    for (size_t i = offset; i < next_offset; ++i)
    {
        if (i != offset)
            writeChar(',', ostr);

        key_writer(ostr, key_serialization, nested_tuple.getColumn(0), i);
        writeChar(':', ostr);
        value_writer(ostr, value_serialization, nested_tuple.getColumn(1), i);
    }
    writeChar('}', ostr);
}

template <typename ReturnType, typename KeyReader, typename ValueReader>
ReturnType SerializationMap::deserializeTextImpl(IColumn & column, ReadBuffer & istr, KeyReader && key_reader, ValueReader && value_reader) const
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    auto & column_map = assert_cast<ColumnMap &>(column);

    auto & nested_array = column_map.getNestedColumn();
    auto & nested_tuple = column_map.getNestedData();
    auto & offsets = nested_array.getOffsets();

    auto & key_column = nested_tuple.getColumn(0);
    auto & value_column = nested_tuple.getColumn(1);

    size_t size = 0;
    if constexpr (throw_exception)
        assertChar('{', istr);
    else if (!checkChar('{', istr))
        return ReturnType(false);

    auto on_error_no_throw = [&]()
    {
        if (size)
        {
            nested_tuple.getColumnPtr(0) = key_column.cut(0, offsets.back());
            nested_tuple.getColumnPtr(1) = value_column.cut(0, offsets.back());
        }

        return ReturnType(false);
    };

    try
    {
        bool first = true;
        while (!istr.eof() && *istr.position() != '}')
        {
            if (!first)
            {
                if (*istr.position() == ',')
                {
                    ++istr.position();
                }
                else
                {
                    if constexpr (throw_exception)
                        throw Exception(ErrorCodes::CANNOT_READ_MAP_FROM_TEXT, "Cannot read Map from text");
                    return on_error_no_throw();
                }
            }

            first = false;

            skipWhitespaceIfAny(istr);

            if (*istr.position() == '}')
                break;

            if constexpr (throw_exception)
                key_reader(istr, key_serialization, key_type, key_column);
            else if (!key_reader(istr, key_serialization, key_type, key_column))
                return on_error_no_throw();

            ++size;

            skipWhitespaceIfAny(istr);
            if constexpr (throw_exception)
                assertChar(':', istr);
            else if (!checkChar(':', istr))
                return on_error_no_throw();
            skipWhitespaceIfAny(istr);

            if constexpr (throw_exception)
                value_reader(istr, value_serialization, value_type, value_column);
            else if (!value_reader(istr, value_serialization, value_type, value_column))
                return on_error_no_throw();

            skipWhitespaceIfAny(istr);
        }

        if constexpr (throw_exception)
            assertChar('}', istr);
        else if (!checkChar('}', istr))
            return on_error_no_throw();
    }
    catch (...)
    {
        if (size)
        {
            nested_tuple.getColumnPtr(0) = key_column.cut(0, offsets.back());
            nested_tuple.getColumnPtr(1) = value_column.cut(0, offsets.back());
        }

        if constexpr (throw_exception)
            throw;
        /// Other errors (e.g. MEMORY_LIMIT_EXCEEDED) must propagate, not be reported as a failed parse.
        rethrowIfNotParseError();
        return ReturnType(false);
    }

    offsets.push_back(offsets.back() + size);
    return ReturnType(true);
}

void SerializationMap::serializeTextHive(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const auto & column_map = assert_cast<const ColumnMap &>(column);

    const auto & nested_array = column_map.getNestedColumn();
    const auto & nested_tuple = column_map.getNestedData();
    const auto & offsets = nested_array.getOffsets();

    size_t offset = offsets[static_cast<ssize_t>(row_num) - 1];
    size_t next_offset = offsets[row_num];

    const size_t level = settings.hive_text.nesting_level;
    const char entry_separator = getHiveTextDelimiter(settings, level);
    const char key_value_separator = getHiveTextDelimiter(settings, level + 1);

    auto child_settings = settings;
    child_settings.hive_text.nesting_level = level + 2;

    for (size_t i = offset; i < next_offset; ++i)
    {
        if (i != offset)
            writeChar(entry_separator, ostr);

        key_serialization->serializeTextHive(nested_tuple.getColumn(0), i, ostr, child_settings);
        writeChar(key_value_separator, ostr);
        value_serialization->serializeTextHive(nested_tuple.getColumn(1), i, ostr, child_settings);
    }
}

void SerializationMap::serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    auto writer = [&settings](WriteBuffer & buf, const SerializationPtr & subcolumn_serialization, const IColumn & subcolumn, size_t pos)
    {
        subcolumn_serialization->serializeTextQuoted(subcolumn, pos, buf, settings);
    };

    serializeTextImpl(column, row_num, ostr, writer, writer);
}

void SerializationMap::deserializeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings, bool whole) const
{
    auto reader = [&settings](ReadBuffer & buf, const SerializationPtr & subcolumn_serialization, const DataTypePtr & subcolumn_type, IColumn & subcolumn)
    {
        if (settings.null_as_default && !isColumnNullableOrLowCardinalityNullable(subcolumn))
            SerializationNullable::deserializeNullAsDefaultOrNestedTextQuoted(subcolumn, buf, settings, subcolumn_serialization, subcolumn_type.get());
        else
            subcolumn_serialization->deserializeTextQuoted(subcolumn, buf, settings);
    };

    deserializeTextImpl(column, istr, reader, reader);

    if (whole && !istr.eof())
        throwUnexpectedDataAfterParsedValue(column, istr, settings, "Map");
}

bool SerializationMap::tryDeserializeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings, bool whole) const
{
    auto reader = [&settings](ReadBuffer & buf, const SerializationPtr & subcolumn_serialization, const DataTypePtr & subcolumn_type, IColumn & subcolumn)
    {
        if (settings.null_as_default && !isColumnNullableOrLowCardinalityNullable(subcolumn))
            return SerializationNullable::tryDeserializeNullAsDefaultOrNestedTextQuoted(subcolumn, buf, settings, subcolumn_serialization, subcolumn_type.get());
        return subcolumn_serialization->tryDeserializeTextQuoted(subcolumn, buf, settings);
    };

    auto ok = deserializeTextImpl<bool>(column, istr, reader, reader);
    if (!ok)
        return false;

    if (whole && !istr.eof())
    {
        column.popBack(1);
        return false;
    }

    return true;
}

void SerializationMap::serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    if (settings.json.write_map_as_array_of_tuples)
    {
        nested_serialization->serializeTextJSON(extractNestedColumn(column), row_num, ostr, settings);
        return;
    }

    serializeTextImpl(column, row_num, ostr,
        [&settings](WriteBuffer & buf, const SerializationPtr & subcolumn_serialization, const IColumn & subcolumn, size_t pos)
        {
            /// We need to double-quote all keys (including integers) to produce valid JSON.
            WriteBufferFromOwnString str_buf;
            subcolumn_serialization->serializeText(subcolumn, pos, str_buf, settings);
            writeJSONString(str_buf.str(), buf, settings);
        },
        [&settings](WriteBuffer & buf, const SerializationPtr & subcolumn_serialization, const IColumn & subcolumn, size_t pos)
        {
            subcolumn_serialization->serializeTextJSON(subcolumn, pos, buf, settings);
        });
}

void SerializationMap::serializeTextJSONPretty(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings, size_t indent) const
{
    if (settings.json.write_map_as_array_of_tuples)
    {
        nested_serialization->serializeTextJSONPretty(extractNestedColumn(column), row_num, ostr, settings, indent);
        return;
    }

    const auto & column_map = assert_cast<const ColumnMap &>(column);

    const auto & nested_array = column_map.getNestedColumn();
    const auto & nested_tuple = column_map.getNestedData();
    const auto & offsets = nested_array.getOffsets();

    size_t offset = offsets[static_cast<ssize_t>(row_num) - 1];
    size_t next_offset = offsets[row_num];

    if (offset == next_offset)
    {
        writeCString("{}", ostr);
        return;
    }

    writeCString("{\n", ostr);
    for (size_t i = offset; i < next_offset; ++i)
    {
        if (i != offset)
            writeCString(",\n", ostr);

        WriteBufferFromOwnString str_buf;
        key_serialization->serializeText(nested_tuple.getColumn(0), i, str_buf, settings);

        writeChar(settings.json.pretty_print_indent, (indent + 1) * settings.json.pretty_print_indent_multiplier, ostr);
        writeJSONString(str_buf.str(), ostr, settings);
        writeCString(": ", ostr);
        value_serialization->serializeTextJSONPretty(nested_tuple.getColumn(1), i, ostr, settings, indent + 1);
    }
    writeChar('\n', ostr);
    writeChar(settings.json.pretty_print_indent, indent * settings.json.pretty_print_indent_multiplier, ostr);
    writeChar('}', ostr);
}


template <typename ReturnType>
ReturnType SerializationMap::deserializeTextJSONImpl(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    auto deserialize_nested = [&settings](ReadBuffer & buf, const SerializationPtr & subcolumn_serialization, const DataTypePtr & subcolumn_type, IColumn & subcolumn) -> ReturnType
    {
        if constexpr (std::is_same_v<ReturnType, void>)
        {
            if (settings.null_as_default && !isColumnNullableOrLowCardinalityNullable(subcolumn))
                SerializationNullable::deserializeNullAsDefaultOrNestedTextJSON(subcolumn, buf, settings, subcolumn_serialization, subcolumn_type.get());
            else
                subcolumn_serialization->deserializeTextJSON(subcolumn, buf, settings);
        }
        else
        {
            if (settings.null_as_default && !isColumnNullableOrLowCardinalityNullable(subcolumn))
                return SerializationNullable::tryDeserializeNullAsDefaultOrNestedTextJSON(subcolumn, buf, settings, subcolumn_serialization, subcolumn_type.get());
            return subcolumn_serialization->tryDeserializeTextJSON(subcolumn, buf, settings);
        }
    };

    /// The writers put the plain text of a key into a JSON string.
    auto deserialize_key = [this, &settings, &deserialize_nested](ReadBuffer & buf, const SerializationPtr & subcolumn_serialization, const DataTypePtr & subcolumn_type, IColumn & subcolumn) -> ReturnType
    {
        if (!json_key_is_text || buf.eof() || *buf.position() != '"')
            return deserialize_nested(buf, subcolumn_serialization, subcolumn_type, subcolumn);

        StringWithMemoryTracking key;
        if constexpr (std::is_same_v<ReturnType, void>)
        {
            readJSONStringInto(key, buf, settings.json);
            ReadBufferFromString key_buf(key);
            subcolumn_serialization->deserializeWholeText(subcolumn, key_buf, settings);
        }
        else
        {
            if (!tryReadJSONStringInto(key, buf, settings.json))
                return false;
            ReadBufferFromString key_buf(key);
            return subcolumn_serialization->tryDeserializeWholeText(subcolumn, key_buf, settings);
        }
    };

    if (settings.json.empty_as_default)
    {
        auto make_reader = [](const auto & deserialize)
        {
            return [&deserialize](ReadBuffer & buf, const SerializationPtr & subcolumn_serialization, const DataTypePtr & subcolumn_type, IColumn & subcolumn) -> ReturnType
            {
                return JSONUtils::deserializeEmpyStringAsDefaultOrNested<ReturnType>(subcolumn, buf,
                    [&deserialize, &subcolumn_serialization, &subcolumn_type](IColumn & subcolumn_, ReadBuffer & buf_) -> ReturnType
                    {
                        return deserialize(buf_, subcolumn_serialization, subcolumn_type, subcolumn_);
                    },
                    subcolumn_type.get());
            };
        };
        return deserializeTextImpl<ReturnType>(column, istr, make_reader(deserialize_key), make_reader(deserialize_nested));
    }

    return deserializeTextImpl<ReturnType>(column, istr, deserialize_key, deserialize_nested);
}

void SerializationMap::deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    if (settings.json.read_map_as_array_of_tuples)
    {
        nested_serialization->deserializeTextJSON(extractNestedColumn(column), istr, settings);
        return;
    }
    deserializeTextJSONImpl<void>(column, istr, settings);
}

bool SerializationMap::tryDeserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    if (settings.json.read_map_as_array_of_tuples)
    {
        return nested_serialization->tryDeserializeTextJSON(extractNestedColumn(column), istr, settings);
    }
    return deserializeTextJSONImpl<bool>(column, istr, settings);
}

void SerializationMap::serializeTextXML(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const auto & column_map = assert_cast<const ColumnMap &>(column);
    const auto & offsets = column_map.getNestedColumn().getOffsets();

    size_t offset = offsets[static_cast<ssize_t>(row_num) - 1];
    size_t next_offset = offsets[row_num];

    const auto & nested_data = column_map.getNestedData();

    writeCString("<map>", ostr);
    for (size_t i = offset; i < next_offset; ++i)
    {
        writeCString("<elem>", ostr);
        writeCString("<key>", ostr);
        key_serialization->serializeTextXML(nested_data.getColumn(0), i, ostr, settings);
        writeCString("</key>", ostr);

        writeCString("<value>", ostr);
        value_serialization->serializeTextXML(nested_data.getColumn(1), i, ostr, settings);
        writeCString("</value>", ostr);
        writeCString("</elem>", ostr);
    }
    writeCString("</map>", ostr);
}

void SerializationMap::serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    WriteBufferFromOwnString wb;
    serializeText(column, row_num, wb, settings);
    writeCSV(wb.str(), ostr);
}

void SerializationMap::deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    String s;
    readCSV(s, istr, settings.csv);
    ReadBufferFromString rb(s);
    deserializeText(column, rb, settings, true);
}

bool SerializationMap::tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    String s;
    if (!tryReadCSV(s, istr, settings.csv))
        return false;
    ReadBufferFromString rb(s);
    return tryDeserializeText(column, rb, settings, true);
}

/// Serialization state for the `with_buckets` Map format.
struct SerializeBinaryBulkStateMapWithBuckets : public ISerialization::SerializeBinaryBulkState
{
    /// Number of buckets the Map column is split into.
    size_t buckets = 1;
    /// When true, statistics are accumulated during
    /// serialization and written in the suffix rather than the prefix.
    bool recalculate_statistics = false;
    /// Accumulated statistics. Only meaningful when `recalculate_statistics` is true.
    ColumnMap::Statistics statistics;
    /// Per-bucket nested serialization states.
    std::vector<ISerialization::SerializeBinaryBulkStatePtr> bucket_nested_states;

    /// Bucket index stream state (used when buckets > 1 to preserve original key order).
    DataTypePtr bucket_index_type;
    SerializationPtr bucket_index_serialization;
    ISerialization::SerializeBinaryBulkStatePtr bucket_index_state;

    SerializeBinaryBulkStateMapWithBuckets() = default;
};

/// Unified deserialization state for `SerializationMap`, used for both BASIC and WITH_BUCKETS modes.
struct DeserializeBinaryBulkStateMap : public ISerialization::DeserializeBinaryBulkState
{
    /// --- BASIC mode fields ---
    /// Nested deserialization state for the single Array(Tuple(K, V)) stream.
    ISerialization::DeserializeBinaryBulkStatePtr nested_state;

    /// --- WITH_BUCKETS mode fields ---
    /// State read from the buckets info stream.
    ISerialization::DeserializeBinaryBulkStatePtr buckets_info_state;
    /// Per-bucket nested deserialization states.
    std::vector<ISerialization::DeserializeBinaryBulkStatePtr> bucket_nested_states;

    /// Bucket index stream state (used to preserve original key order).
    DataTypePtr bucket_index_type;
    SerializationPtr bucket_index_serialization;
    ISerialization::DeserializeBinaryBulkStatePtr bucket_index_state;
    bool has_bucket_index = false;

    ISerialization::DeserializeBinaryBulkStatePtr cloneImpl(ISerialization::DeserializeBinaryBulkStateCloneContext & context) const override
    {
        auto new_state = std::make_shared<DeserializeBinaryBulkStateMap>(*this);
        new_state->nested_state = nested_state ? nested_state->clone(context) : nullptr;
        new_state->buckets_info_state = buckets_info_state ? buckets_info_state->clone(context) : nullptr;
        for (size_t bucket = 0; bucket != bucket_nested_states.size(); ++bucket)
            new_state->bucket_nested_states[bucket] = bucket_nested_states[bucket] ? bucket_nested_states[bucket]->clone(context) : nullptr;
        new_state->bucket_index_state = bucket_index_state ? bucket_index_state->clone(context) : nullptr;
        return new_state;
    }
};

namespace
{

/// Subcolumn creator that wraps a nested Array subcolumn creator and produces
/// `SerializationMapKeysOrValues` for the serialization layer. Used during
/// `enumerateStreams` to expose virtual sub-streams (e.g. `map.keys`, `map.values`)
/// that know about the bucketed Map serialization format.
struct KeysOrValuesSubcolumnCreator : public ISerialization::ISubcolumnCreator
{
    std::shared_ptr<ISerialization::ISubcolumnCreator> nested_creator;
    MergeTreeMapSerializationVersion serialization_version;

    KeysOrValuesSubcolumnCreator(const std::shared_ptr<ISerialization::ISubcolumnCreator> & nested_creator_, MergeTreeMapSerializationVersion serialization_version_)
        : nested_creator(nested_creator_), serialization_version(serialization_version_)
    {
    }

    [[nodiscard]] DataTypePtr create(const DataTypePtr & prev) const override { return nested_creator->create(prev); }
    [[nodiscard]] ColumnPtr create(const ColumnPtr & prev, const DataTypePtr & prev_type) const override { return nested_creator->create(prev, prev_type); }
    [[nodiscard]] SerializationPtr create(const SerializationPtr & prev, const DataTypePtr & type) const override
    {
        return SerializationMapKeysOrValues::create(nested_creator->create(prev, type), serialization_version);
    }
};

/// A `JSON` or `Dynamic` key hashes differently across versions, so such a `Map` is written in one bucket, read whole by every version.
size_t getMaxBucketsInMap(const ColumnMap & column, size_t max_buckets_in_map)
{
    return column.getNestedData().getColumn(0).hasDynamicStructure() ? 1 : max_buckets_in_map;
}

}

void SerializationMap::enumerateStreams(
    EnumerateStreamsSettings & settings,
    const StreamCallback & callback,
    const SubstreamData & data) const
{
    const DataTypeMap * map_type = data.type ? assert_cast<const DataTypeMap *>(data.type.get()) : nullptr;
    const ColumnMap * map_column = data.column ? assert_cast<const ColumnMap *>(data.column.get()) : nullptr;
    const auto * map_deserialize_state = data.deserialize_state ? checkAndGetState<DeserializeBinaryBulkStateMap>(data.deserialize_state) : nullptr;

    auto next_data = SubstreamData(nested_serialization)
        .withType(map_type ? map_type->getNestedType() : nullptr)
        .withColumn(map_column ? map_column->getNestedColumnPtr() : nullptr)
        .withSerializationInfo(data.serialization_info)
        .withDeserializeState(map_deserialize_state ? map_deserialize_state->nested_state : nullptr);

    /// BASIC format stores the Map as a plain Array(Tuple(K, V)) — no bucketing.
    if (serialization_version == MergeTreeMapSerializationVersion::BASIC)
    {
        nested_serialization->enumerateStreams(settings, callback, next_data);
        return;
    }

    /// The buckets info stream (bucket count + optional statistics).
    settings.path.push_back(Substream::MapBucketsInfo);
    callback(settings.path);
    settings.path.pop_back();

    /// Virtual sub-streams are not stored on disk as separate streams. They are
    /// synthesized to expose Map subcolumns (map.size, map.keys, map.values) in
    /// the stream enumeration so that higher-level code (e.g. `FunctionToSubcolumnsPass`)
    /// can discover and read them. Each virtual stream wraps the real bucketed data
    /// with a serialization that knows how to reconstruct the subcolumn from buckets.
    if (settings.enumerate_virtual_streams)
    {
        /// Virtual stream for map.size — exposes per-row map sizes as a UInt64 subcolumn.
        /// Wrapped in `SerializationMapSize` which reads array offsets from all buckets
        /// and sums them to produce the total map size per row.
        settings.path.push_back(Substream::ArraySizes);
        auto subcolumn_name = "size" + std::to_string(getArrayLevel(settings.path));
        auto array_size_serialization = SerializationNamed::create(SerializationNumber<UInt64>::create(), subcolumn_name, SubstreamType::NamedOffsets);
        auto map_size_serialization = SerializationMapSize::create(array_size_serialization, serialization_version);
        settings.path.back().data = SubstreamData(map_size_serialization)
            .withType(map_type ? make_intrusive<DataTypeUInt64>() : nullptr)
            .withColumn(map_column ? map_column->getNestedColumn().getOffsetsPtr() : nullptr);
        callback(settings.path);
        settings.path.pop_back();

        /// Virtual stream for map.keys / map.values — exposes the Tuple(K, V) data
        /// as a subcolumn. Uses `KeysOrValuesSubcolumnCreator` to produce
        /// `SerializationMapKeysOrValues` that reads key/value data from all buckets.
        settings.path.push_back(Substream::ArrayElements);
        const auto & nested_data_serialization = assert_cast<const SerializationArray &>(*nested_serialization).getNestedSerialization();
        auto array_elements_next_data = SubstreamData(nested_data_serialization)
            .withType(map_type ? map_type->getNestedDataType() : nullptr)
            .withColumn(map_column ? map_column->getNestedColumn().getDataPtr() : nullptr);
        auto nested_creator = std::make_shared<SerializationArray::SubcolumnCreator>(map_column ? map_column->getNestedColumn().getOffsetsPtr() : nullptr);
        settings.path.back().creator = std::make_shared<KeysOrValuesSubcolumnCreator>(nested_creator, serialization_version);
        nested_data_serialization->enumerateStreams(settings, callback, array_elements_next_data);
        settings.path.pop_back();
    }

    /// Need either a deserialization state (reading) or a column (writing) to determine the bucket count.
    if (!map_deserialize_state && !map_column)
        return;

    /// When reading, take the bucket count from the stored state. When writing, calculate it from column statistics.
    size_t buckets = 1;
    if (map_deserialize_state)
        buckets = checkAndGetState<DeserializeBinaryBulkStateBucketsInfo>(map_deserialize_state->buckets_info_state)->buckets;
    else if (map_column)
        buckets = calculateNumberOfBuckets(map_column->getOrCalculateStatistics(), getMaxBucketsInMap(*map_column, settings.max_buckets_in_map), settings.map_buckets_strategy, settings.map_buckets_coefficient, settings.map_buckets_min_avg_size);

    /// Enumerate the bucket index stream (used to preserve original key order).
    /// Only needed when there are multiple buckets — single-bucket serialization
    /// preserves order trivially. When a check_stream_exists_callback is set (e.g. in
    /// compact parts determining deserialization order), skip the stream if it does not
    /// exist in the part — old parts written before the bucket index fix lack this stream.
    if (buckets > 1)
    {
        settings.path.push_back(Substream::MapBucketIndexes);
        bool enumerate_bucket_index = !settings.check_stream_exists_callback || settings.check_stream_exists_callback(settings.path);
        if (enumerate_bucket_index)
        {
            auto bucket_index_type = getSmallestIndexesType(buckets);
            auto bucket_index_serialization = bucket_index_type->getDefaultSerialization();
            auto bucket_index_data = SubstreamData(bucket_index_serialization)
                .withType(map_type ? bucket_index_type : nullptr)
                .withDeserializeState(map_deserialize_state ? map_deserialize_state->bucket_index_state : nullptr);
            bucket_index_serialization->enumerateStreams(settings, callback, bucket_index_data);
        }
        settings.path.pop_back();
    }

    /// Enumerate a nested Array(Tuple(K, V)) stream for each bucket.
    for (size_t bucket = 0; bucket < buckets; ++bucket)
    {
        settings.path.push_back(SubstreamType::Bucket);
        settings.path.back().bucket = bucket;
        next_data.deserialize_state = map_deserialize_state ? map_deserialize_state->bucket_nested_states[bucket] : nullptr;
        nested_serialization->enumerateStreams(settings, callback, next_data);
        settings.path.pop_back();
    }
}

void SerializationMap::serializeBinaryBulkStatePrefix(
    const IColumn & column,
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    /// BASIC format delegates directly to the nested Array(Tuple(K, V)) serialization.
    if (serialization_version == MergeTreeMapSerializationVersion::BASIC)
    {
        nested_serialization->serializeBinaryBulkStatePrefix(extractNestedColumn(column), settings, state);
        return;
    }

    auto map_state = std::make_shared<SerializeBinaryBulkStateMapWithBuckets>();

    /// Open the buckets info stream and write the header.
    settings.path.push_back(Substream::MapBucketsInfo);
    auto * stream = settings.getter(settings.path);
    settings.path.pop_back();

    if (!stream)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Missing stream for Map buckets info during serialization of binary bulk state prefix");

    writeBinaryLittleEndian(static_cast<UInt8>(BucketsInfoSerializationVersion::V1), *stream);

    /// Determine the number of buckets from column statistics and write it to the stream.
    UInt64 buckets = 1;
    ColumnMap::StatisticsPtr statistics = assert_cast<const ColumnMap &>(column).getOrCalculateStatistics();
    buckets = calculateNumberOfBuckets(statistics, getMaxBucketsInMap(assert_cast<const ColumnMap &>(column), settings.max_buckets_in_map), settings.map_buckets_strategy, settings.map_buckets_coefficient, settings.map_buckets_min_avg_size);
    writeBinaryLittleEndian(buckets, *stream);
    map_state->buckets = buckets;

    /// Write statistics (average map size and element count) immediately in the prefix.
    if (settings.write_statistics == SerializeBinaryBulkSettings::StatisticsMode::PREFIX)
    {
        writeBinary(true, *stream);
        writeBinaryLittleEndian(statistics->avg, *stream);
        writeBinaryLittleEndian(statistics->count, *stream);
    }
    /// Write a false flag as a placeholder without actual statistics.
    /// Used in Compact parts where the prefix is written for each granule,
    /// but statistics are only needed from the first granule during merge.
    else if (settings.write_statistics == SerializeBinaryBulkSettings::StatisticsMode::PREFIX_EMPTY)
    {
        writeBinary(false, *stream);
    }
    /// Defer writing to `serializeBinaryBulkStateSuffix` after the actual data has been processed.
    else if (settings.write_statistics == SerializeBinaryBulkSettings::StatisticsMode::SUFFIX)
    {
        map_state->recalculate_statistics = true;
    }

    /// Initialize bucket index serialization state for multi-bucket parts.
    /// Single-bucket parts don't need a bucket index stream (order is trivially preserved).
    if (map_state->buckets > 1)
    {
        map_state->bucket_index_type = getSmallestIndexesType(map_state->buckets);
        map_state->bucket_index_serialization = map_state->bucket_index_type->getDefaultSerialization();

        settings.path.push_back(Substream::MapBucketIndexes);
        map_state->bucket_index_serialization->serializeBinaryBulkStatePrefix(
            *map_state->bucket_index_type->createColumn(), settings, map_state->bucket_index_state);
        settings.path.pop_back();
    }

    /// Initialize nested serialization state for each bucket sub-stream.
    map_state->bucket_nested_states.resize(buckets);
    for (size_t bucket = 0; bucket < buckets; ++bucket)
    {
        settings.path.push_back(SubstreamType::Bucket);
        settings.path.back().bucket = bucket;
        nested_serialization->serializeBinaryBulkStatePrefix(extractNestedColumn(column), settings, map_state->bucket_nested_states[bucket]);
        settings.path.pop_back();
    }

    state = std::move(map_state);
}

void SerializationMap::serializeBinaryBulkStateSuffix(
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    /// BASIC format delegates directly to the nested Array(Tuple(K, V)) serialization.
    if (serialization_version == MergeTreeMapSerializationVersion::BASIC)
    {
        nested_serialization->serializeBinaryBulkStateSuffix(settings, state);
        return;
    }

    auto * map_state = checkAndGetState<SerializeBinaryBulkStateMapWithBuckets>(state);

    /// In SUFFIX mode the statistics were accumulated during `serializeBinaryBulkWithMultipleStreams`.
    /// Now append them to the buckets info stream after all the data has been written.
    if (settings.write_statistics == SerializeBinaryBulkSettings::StatisticsMode::SUFFIX)
    {
        settings.path.push_back(Substream::MapBucketsInfo);
        auto * stream = settings.getter(settings.path);
        settings.path.pop_back();

        if (!stream)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Missing stream for Map buckets info during serialization of binary bulk state suffix");

        writeBinary(true, *stream);
        writeBinaryLittleEndian(map_state->statistics.avg, *stream);
        writeBinaryLittleEndian(map_state->statistics.count, *stream);
    }

    /// Finalize nested serialization state for each bucket sub-stream.
    for (size_t bucket = 0; bucket < map_state->buckets; ++bucket)
    {
        settings.path.push_back(SubstreamType::Bucket);
        settings.path.back().bucket = bucket;
        nested_serialization->serializeBinaryBulkStateSuffix(settings, map_state->bucket_nested_states[bucket]);
        settings.path.pop_back();
    }
}

ISerialization::DeserializeBinaryBulkStatePtr
SerializationMap::deserializeBucketsInfoStatePrefix(DeserializeBinaryBulkSettings & settings, SubstreamsDeserializeStatesCache * cache)
{
    settings.path.push_back(Substream::MapBucketsInfo);

    DeserializeBinaryBulkStatePtr state = nullptr;
    /// Try to reuse a previously deserialized state from the cache.
    /// This happens when multiple columns share the same buckets info stream
    /// (e.g. keys and values subcolumns of the same Map).
    if (auto cached_state = getFromSubstreamsDeserializeStatesCache(cache, settings.path))
    {
        state = std::move(cached_state);
    }
    /// Otherwise read the buckets info stream from disk.
    else if (auto * stream = settings.getter(settings.path))
    {
        UInt8 version = 0;
        readBinary(version, *stream);
        if (!magic_enum::enum_cast<BucketsInfoSerializationVersion>(version))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown Map buckets info serialization version: {}", static_cast<UInt32>(version));

        /// Read number of buckets.
        UInt64 buckets = 0;
        readBinaryLittleEndian(buckets, *stream);

        /// The writer clamps the bucket count to `[1, max_buckets_in_map]` and the setting
        /// itself is capped at `MAX_MAP_BUCKETS`, so any other value means the part is damaged.
        /// Reject it here, before the count sizes the per-bucket state vectors of every reader
        /// of the buckets (`SerializationMap`, `SerializationMapKeysOrValues`, `SerializationMapSize`)
        /// or is used as a divisor by `SerializationMapKeyValue`.
        if (buckets == 0 || buckets > MAX_MAP_BUCKETS)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Map column has an invalid number of buckets: {} (must be in the range [1, {}])",
                buckets,
                MAX_MAP_BUCKETS);

        /// Read statistics if any. In Wide parts they are the last data in the buckets info stream,
        /// so skipped ones can be left unread. In other layouts they are followed by other data and must be consumed.
        using StatisticsMode = DeserializeBinaryBulkSettings::StatisticsMode;
        ColumnMap::StatisticsPtr statistics;
        bool have_statistics = false;
        if (settings.read_statistics == StatisticsMode::READ
            || (settings.read_statistics == StatisticsMode::SKIP && settings.data_part_type != MergeTreeDataPartType::Wide))
            readBinary(have_statistics, *stream);
        if (have_statistics)
        {
            auto mutable_statistics = std::make_shared<ColumnMap::Statistics>();
            readBinaryLittleEndian(mutable_statistics->avg, *stream);
            readBinaryLittleEndian(mutable_statistics->count, *stream);
            statistics = std::move(mutable_statistics);
        }

        state = std::make_shared<DeserializeBinaryBulkStateBucketsInfo>(buckets, statistics);
        /// Add deserialized state to the cache.
        addToSubstreamsDeserializeStatesCache(cache, settings.path, state);
    }

    settings.path.pop_back();
    return state;
}

void SerializationMap::checkBucketsHaveSameNumberOfRows(const VectorWithMemoryTracking<ColumnPtr> & buckets)
{
    for (size_t bucket = 1; bucket < buckets.size(); ++bucket)
    {
        if (buckets[bucket]->size() != buckets[0]->size())
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Bucket {} of a Map column has {} rows, but bucket 0 has {} rows",
                bucket, buckets[bucket]->size(), buckets[0]->size());
    }
}

void SerializationMap::deserializeBinaryBulkStatePrefix(
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsDeserializeStatesCache * cache) const
{
    auto map_state = std::make_shared<DeserializeBinaryBulkStateMap>();

    /// BASIC format stores the Map as a plain Array(Tuple(K, V)) — no bucketing.
    if (serialization_version == MergeTreeMapSerializationVersion::BASIC)
    {
        nested_serialization->deserializeBinaryBulkStatePrefix(settings, map_state->nested_state, cache);
        state = std::move(map_state);
        return;
    }

    /// Read the bucket count and optional statistics from the buckets info stream.
    map_state->buckets_info_state = deserializeBucketsInfoStatePrefix(settings, cache);
    const auto * buckets_info_state_concrete = checkAndGetState<DeserializeBinaryBulkStateBucketsInfo>(map_state->buckets_info_state);

    /// Initialize bucket index deserialization state.
    /// Only needed for multi-bucket parts; single-bucket parts preserve order trivially.
    if (buckets_info_state_concrete->buckets > 1)
    {
        map_state->bucket_index_type = getSmallestIndexesType(buckets_info_state_concrete->buckets);
        map_state->bucket_index_serialization = map_state->bucket_index_type->getDefaultSerialization();

        settings.path.push_back(Substream::MapBucketIndexes);
        map_state->has_bucket_index = settings.check_stream_exists_callback && settings.check_stream_exists_callback(settings.path);
        if (map_state->has_bucket_index)
            map_state->bucket_index_serialization->deserializeBinaryBulkStatePrefix(settings, map_state->bucket_index_state, cache);
        settings.path.pop_back();
    }

    /// Initialize nested deserialization state for each bucket sub-stream.
    map_state->bucket_nested_states.resize(buckets_info_state_concrete->buckets);
    for (size_t bucket = 0; bucket < buckets_info_state_concrete->buckets; ++bucket)
    {
        settings.path.push_back(SubstreamType::Bucket);
        settings.path.back().bucket = bucket;
        nested_serialization->deserializeBinaryBulkStatePrefix(settings, map_state->bucket_nested_states[bucket], cache);
        settings.path.pop_back();
    }

    state = std::move(map_state);
}

namespace
{

template <typename KeyColumn>
size_t getBucketForKeyImpl(const KeyColumn & key_column, size_t row, size_t buckets)
{
    if (buckets == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Number of buckets cannot be zero");

    SipHash hash;
    key_column.updateHashWithValue(row, hash);
    return hash.get64() % buckets;
}

}

size_t SerializationMap::getBucketForKey(const ColumnPtr & key_column, size_t row, size_t buckets)
{
    return getBucketForKeyImpl<IColumn>(*key_column, row, buckets);
}

size_t SerializationMap::calculateNumberOfBuckets(const ColumnMap::StatisticsPtr & statistics, size_t max_buckets, MergeTreeMapBucketsStrategy strategy, double coefficient, size_t min_avg_size)
{
    /// If a minimum average map size threshold is set and the average map size is below it,
    /// use a single bucket to avoid bucketing overhead for small maps.
    if (min_avg_size > 0 && statistics->avg < static_cast<Float64>(min_avg_size))
        return 1;

    UInt64 result = 0;
    switch (strategy)
    {
        /// Always use max_buckets_in_map regardless of the average map size.
        case MergeTreeMapBucketsStrategy::CONSTANT:
            result = max_buckets;
            break;
        /// Use round(coefficient * sqrt(avg_map_size)), good for sublinear growth of buckets.
        case MergeTreeMapBucketsStrategy::SQRT:
            result = static_cast<UInt64>(round(coefficient * sqrt(statistics->avg)));
            break;
        /// Use round(coefficient * avg_map_size), buckets grow proportionally to the average map size.
        case MergeTreeMapBucketsStrategy::LINEAR:
            result = static_cast<UInt64>(round(coefficient * statistics->avg));
            break;
    }
    return std::min(std::max(result, static_cast<UInt64>(1)), static_cast<UInt64>(max_buckets));
}

namespace
{

/// Dispatch macro for devirtualizing IColumn operations on common Map key/value types.
/// For each supported TypeIndex, the concrete column type is passed to CALL,
/// enabling the compiler to inline insertFrom/insertRangeFrom/updateHashWithValue
/// instead of going through virtual dispatch. Falls back to IColumn in generic case.
// clang-format off
#define DISPATCH_MAP_COLUMN_TYPE(type_index, CALL) \
    switch (type_index) \
    { \
        case TypeIndex::UInt8: { CALL(ColumnVector<UInt8>); break; } \
        case TypeIndex::UInt16: { CALL(ColumnVector<UInt16>); break; } \
        case TypeIndex::UInt32: { CALL(ColumnVector<UInt32>); break; } \
        case TypeIndex::UInt64: { CALL(ColumnVector<UInt64>); break; } \
        case TypeIndex::Int8: { CALL(ColumnVector<Int8>); break; } \
        case TypeIndex::Int16: { CALL(ColumnVector<Int16>); break; } \
        case TypeIndex::Int32: { CALL(ColumnVector<Int32>); break; } \
        case TypeIndex::Int64: { CALL(ColumnVector<Int64>); break; } \
        case TypeIndex::Float32: { CALL(ColumnVector<Float32>); break; } \
        case TypeIndex::Float64: { CALL(ColumnVector<Float64>); break; } \
        case TypeIndex::String: { CALL(ColumnString); break; } \
        case TypeIndex::FixedString: { CALL(ColumnFixedString); break; } \
        default: { CALL(IColumn); break; } \
    }
// clang-format on

/// Devirtualized inner loop for splitting a Map column into buckets.
/// This is the innermost function in the two-level dispatch chain (key type -> value type).
/// All casts are performed upfront: source key/value columns and every
/// destination bucket column are cast to their concrete types before entering the hot loop,
/// so that `insertFrom` and `getBucketForKeyImpl` are resolved at compile time.
/// We use `static_cast` here because the dispatch macro guarantees the correct type,
/// and `assert_cast` would fail in debug builds for the `IColumn` fallback case
/// (it requires exact `typeid` match, but the runtime type is a concrete column).
template <typename KeyColumn, typename ValueColumn, typename IndexColumn>
void splitMapToBucketsTyped(
    const IColumn & src_keys_col,
    const IColumn & src_values_col,
    ColumnArray::OffsetsView src_offsets,
    std::vector<IColumn *> & dst_keys_raw,
    std::vector<IColumn *> & dst_values_raw,
    std::vector<ColumnArray::Offsets *> & dst_offsets,
    IndexColumn & bucket_index_col,
    size_t start, size_t end, size_t num_buckets)
{
    const auto & src_keys = static_cast<const KeyColumn &>(src_keys_col);
    const auto & src_values = static_cast<const ValueColumn &>(src_values_col);

    std::vector<KeyColumn *> dst_keys(num_buckets);
    std::vector<ValueColumn *> dst_values(num_buckets);
    for (size_t b = 0; b < num_buckets; ++b)
    {
        dst_keys[b] = static_cast<KeyColumn *>(dst_keys_raw[b]);
        dst_values[b] = static_cast<ValueColumn *>(dst_values_raw[b]);
    }

    for (size_t i = start; i != end; ++i)
    {
        size_t offset_start = src_offsets[ssize_t(i) - 1];
        size_t offset_end = src_offsets[ssize_t(i)];
        for (size_t j = offset_start; j != offset_end; ++j)
        {
            size_t bucket = getBucketForKeyImpl(src_keys, j, num_buckets);
            dst_keys[bucket]->insertFrom(src_keys, j);
            dst_values[bucket]->insertFrom(src_values, j);
            bucket_index_col.getData().push_back(static_cast<typename IndexColumn::ValueType>(bucket));
        }

        for (size_t bucket = 0; bucket < num_buckets; ++bucket)
            dst_offsets[bucket]->push_back(dst_keys[bucket]->size());
    }
}

/// Dispatch macro for bucket index column types (only unsigned integer types).
/// Unlike DISPATCH_MAP_COLUMN_TYPE, this only covers UInt8/16/32/64 since bucket
/// indexes are always unsigned integers chosen by `getSmallestIndexesType`.
// clang-format off
#define DISPATCH_BUCKET_INDEX_COLUMN_TYPE(type_index, CALL) \
    switch (type_index) \
    { \
        case TypeIndex::UInt8: { CALL(ColumnVector<UInt8>); break; } \
        case TypeIndex::UInt16: { CALL(ColumnVector<UInt16>); break; } \
        case TypeIndex::UInt32: { CALL(ColumnVector<UInt32>); break; } \
        case TypeIndex::UInt64: { CALL(ColumnVector<UInt64>); break; } \
        default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected bucket index column type"); \
    }
// clang-format on

/// Third level of the three-level type dispatch for `splitMapToBuckets`.
/// Key and value column types are already fixed; this dispatches on the bucket index column type.
template <typename KeyColumn, typename ValueColumn>
void splitMapToBucketsDispatchByIndex(
    const IColumn & src_keys, const IColumn & src_values,
    ColumnArray::OffsetsView src_offsets,
    std::vector<IColumn *> & dst_keys, std::vector<IColumn *> & dst_values,
    std::vector<ColumnArray::Offsets *> & dst_offsets,
    IColumn & bucket_index_column,
    size_t start, size_t end, size_t num_buckets)
{
// NOLINTBEGIN(bugprone-macro-parentheses) -- IndexColumn is a type used in static_cast<>
#define CALL_SPLIT(IndexColumn) splitMapToBucketsTyped<KeyColumn, ValueColumn, IndexColumn>( \
    src_keys, src_values, src_offsets, dst_keys, dst_values, dst_offsets, \
    static_cast<IndexColumn &>(bucket_index_column), start, end, num_buckets)
// NOLINTEND(bugprone-macro-parentheses)
    DISPATCH_BUCKET_INDEX_COLUMN_TYPE(bucket_index_column.getDataType(), CALL_SPLIT)
#undef CALL_SPLIT
}

/// Second level of the three-level type dispatch for `splitMapToBuckets`.
/// The key column type is already fixed as `KeyColumn`; this function dispatches
/// on the value column `TypeIndex`.
template <typename KeyColumn>
void splitMapToBucketsDispatchByValue(
    const IColumn & src_keys, const IColumn & src_values,
    ColumnArray::OffsetsView src_offsets,
    std::vector<IColumn *> & dst_keys, std::vector<IColumn *> & dst_values,
    std::vector<ColumnArray::Offsets *> & dst_offsets,
    IColumn & bucket_index_column,
    size_t start, size_t end, size_t num_buckets)
{
// NOLINTNEXTLINE(bugprone-macro-parentheses) -- ValueColumn is a type used as a template argument
#define CALL_SPLIT(ValueColumn) splitMapToBucketsDispatchByIndex<KeyColumn, ValueColumn>( \
    src_keys, src_values, src_offsets, dst_keys, dst_values, dst_offsets, bucket_index_column, start, end, num_buckets)
    DISPATCH_MAP_COLUMN_TYPE(src_values.getDataType(), CALL_SPLIT)
#undef CALL_SPLIT
}

/// Entry point of the three-level type dispatch for splitting a Map column into buckets.
/// Dispatches on the key column `TypeIndex`, then delegates to
/// `splitMapToBucketsDispatchByValue` which dispatches on the value column type,
/// then to `splitMapToBucketsDispatchByIndex` for the bucket index column type.
/// For recognized concrete types (integer/float `ColumnVector` variants, `ColumnString`,
/// `ColumnFixedString`) the call resolves to a fully devirtualized `splitMapToBucketsTyped`;
/// for any other type it falls back to the `IColumn` interface (virtual dispatch).
void splitMapToBucketsDispatch(
    const IColumn & src_keys, const IColumn & src_values,
    ColumnArray::OffsetsView src_offsets,
    std::vector<IColumn *> & dst_keys, std::vector<IColumn *> & dst_values,
    std::vector<ColumnArray::Offsets *> & dst_offsets,
    IColumn & bucket_index_column,
    size_t start, size_t end, size_t num_buckets)
{
// NOLINTNEXTLINE(bugprone-macro-parentheses) -- KeyColumn is a type used as a template argument
#define CALL_KEY_SPLIT(KeyColumn) splitMapToBucketsDispatchByValue<KeyColumn>( \
    src_keys, src_values, src_offsets, dst_keys, dst_values, dst_offsets, bucket_index_column, start, end, num_buckets)
    DISPATCH_MAP_COLUMN_TYPE(src_keys.getDataType(), CALL_KEY_SPLIT)
#undef CALL_KEY_SPLIT
}

/// Devirtualized inner loop for collecting Map from buckets in original insertion order.
/// Uses the bucket index array to pull key-value pairs from the correct bucket
/// in the order they were originally inserted.
template <typename IndexColumn>
void collectMapFromBucketsWithOrderImpl(
    const VectorWithMemoryTracking<ColumnPtr> & map_buckets,
    const IndexColumn & bucket_index_col,
    IColumn & map_column)
{
    if (map_buckets.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty list of buckets provided");

    VectorWithMemoryTracking<ColumnPtr> map_keys_buckets(map_buckets.size());
    VectorWithMemoryTracking<ColumnPtr> map_values_buckets(map_buckets.size());
    std::vector<std::optional<ColumnArray::OffsetsView>> map_offsets_buckets(map_buckets.size());
    for (size_t bucket = 0; bucket != map_buckets.size(); ++bucket)
    {
        const auto & nested_column = assert_cast<const ColumnMap &>(*map_buckets[bucket]).getNestedColumn();
        const auto & nested_data = assert_cast<const ColumnTuple &>(nested_column.getData());
        map_offsets_buckets[bucket] = nested_column.getOffsets();
        map_keys_buckets[bucket] = nested_data.getColumnPtr(0);
        map_values_buckets[bucket] = nested_data.getColumnPtr(1);
    }

    auto & nested_column = assert_cast<ColumnMap &>(map_column).getNestedColumn();
    auto & nested_data = assert_cast<ColumnTuple &>(nested_column.getData());
    auto & map_keys_column = nested_data.getColumn(0);
    auto & map_values_column = nested_data.getColumn(1);
    auto & map_offsets = nested_column.getOffsets();
    size_t num_rows = map_buckets[0]->size();
    map_offsets.reserve(map_offsets.size() + num_rows);

    const auto & bucket_index_data = bucket_index_col.getData();
    std::vector<size_t> bucket_positions(map_buckets.size());
    std::vector<size_t> bucket_ends(map_buckets.size());
    size_t bucket_index_offset = 0;

    for (size_t i = 0; i != num_rows; ++i)
    {
        size_t total_size = 0;
        for (size_t bucket = 0; bucket < map_buckets.size(); ++bucket)
        {
            size_t offset_start = (*map_offsets_buckets[bucket])[ssize_t(i) - 1];
            size_t offset_end = (*map_offsets_buckets[bucket])[ssize_t(i)];
            bucket_positions[bucket] = offset_start;
            bucket_ends[bucket] = offset_end;
            total_size += offset_end - offset_start;
        }

        for (size_t j = 0; j < total_size; ++j)
        {
            size_t bucket_idx = bucket_index_data[bucket_index_offset];
            ++bucket_index_offset;
            if (bucket_idx >= map_buckets.size())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Bucket index {} is out of range, total buckets: {}", bucket_idx, map_buckets.size());
            if (bucket_positions[bucket_idx] >= bucket_ends[bucket_idx])
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Bucket indexes of row {} of a Map column refer to bucket {} more times than it has key-value pairs in this row",
                    i, bucket_idx);
            size_t pos = bucket_positions[bucket_idx];
            ++bucket_positions[bucket_idx];
            map_keys_column.insertFrom(*map_keys_buckets[bucket_idx], pos);
            map_values_column.insertFrom(*map_values_buckets[bucket_idx], pos);
        }

        map_offsets.push_back(map_keys_column.size());
    }
}

/// Dispatch wrapper for collectMapFromBucketsWithOrderImpl — dispatches on the index column type.
void collectMapFromBucketsWithOrderDispatch(
    const VectorWithMemoryTracking<ColumnPtr> & map_buckets,
    const IColumn & bucket_index_column,
    IColumn & map_column)
{
// NOLINTBEGIN(bugprone-macro-parentheses) -- IndexColumn is a type used in static_cast<>
#define CALL_COLLECT(IndexColumn) collectMapFromBucketsWithOrderImpl<IndexColumn>( \
    map_buckets, static_cast<const IndexColumn &>(bucket_index_column), map_column)
// NOLINTEND(bugprone-macro-parentheses)
    DISPATCH_BUCKET_INDEX_COLUMN_TYPE(bucket_index_column.getDataType(), CALL_COLLECT)
#undef CALL_COLLECT
}

#undef DISPATCH_BUCKET_INDEX_COLUMN_TYPE
#undef DISPATCH_MAP_COLUMN_TYPE

}


/// Splits a range of rows [start, end) from a Map column into `buckets` separate Map columns,
/// one per bucket. Each key-value pair is assigned to a bucket by hashing the key via
/// `getBucketForKeyImpl`. Uses two-level type dispatch (`splitMapToBucketsDispatch`) to
/// devirtualize `insertFrom` and hash computation for common key/value column types.
VectorWithMemoryTracking<ColumnPtr> SerializationMap::splitMapToBuckets(const IColumn & map_column, size_t start, size_t end, size_t buckets, IColumn & bucket_index_column) const
{
    VectorWithMemoryTracking<ColumnPtr> map_buckets(buckets);
    std::vector<IColumn *> map_keys_buckets(buckets);
    std::vector<IColumn *> map_values_buckets(buckets);
    std::vector<ColumnArray::Offsets *> map_offsets_buckets(buckets);
    for (size_t bucket = 0; bucket != buckets; ++bucket)
    {
        auto column = map_column.cloneEmpty();
        auto & nested_column = assert_cast<ColumnMap &>(*column).getNestedColumn();
        auto & nested_data = assert_cast<ColumnTuple &>(nested_column.getData());
        map_offsets_buckets[bucket] = &nested_column.getOffsets();
        map_keys_buckets[bucket] = &nested_data.getColumn(0);
        map_values_buckets[bucket] = &nested_data.getColumn(1);
        map_buckets[bucket] = std::move(column);
    }

    const auto & nested_column = assert_cast<const ColumnMap &>(map_column).getNestedColumn();
    const auto & nested_data = assert_cast<const ColumnTuple &>(nested_column.getData());
    const auto & map_keys_column = nested_data.getColumnPtr(0);
    const auto & map_values_column = nested_data.getColumnPtr(1);
    const auto & map_offsets = nested_column.getOffsets();

    splitMapToBucketsDispatch(
        *map_keys_column, *map_values_column, map_offsets,
        map_keys_buckets, map_values_buckets, map_offsets_buckets,
        bucket_index_column,
        start, end, buckets);

    return map_buckets;
}

/// Reassembles a single Map column from per-bucket Map columns produced by `splitMapToBuckets`.
/// For each row, key-value pairs from all buckets are concatenated back into one map entry.
/// Used during deserialization to reconstruct the original Map column from the bucketed
/// on-disk representation.
void SerializationMap::collectMapFromBuckets(const VectorWithMemoryTracking<ColumnPtr> & map_buckets, IColumn & map_column) const
{
    if (map_buckets.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty list of buckets provided");

    VectorWithMemoryTracking<ColumnPtr> map_keys_buckets(map_buckets.size());
    VectorWithMemoryTracking<ColumnPtr> map_values_buckets(map_buckets.size());
    std::vector<std::optional<ColumnArray::OffsetsView>> map_offsets_buckets(map_buckets.size());
    for (size_t bucket = 0; bucket != map_buckets.size(); ++bucket)
    {
        const auto & nested_column = assert_cast<const ColumnMap &>(*map_buckets[bucket]).getNestedColumn();
        const auto & nested_data = assert_cast<const ColumnTuple &>(nested_column.getData());
        map_offsets_buckets[bucket] = nested_column.getOffsets();
        map_keys_buckets[bucket] = nested_data.getColumnPtr(0);
        map_values_buckets[bucket] = nested_data.getColumnPtr(1);
    }

    auto & nested_column = assert_cast<ColumnMap &>(map_column).getNestedColumn();
    auto & nested_data = assert_cast<ColumnTuple &>(nested_column.getData());
    auto & map_keys_column = nested_data.getColumn(0);
    auto & map_values_column = nested_data.getColumn(1);
    auto & map_offsets = nested_column.getOffsets();
    size_t num_rows = map_buckets[0]->size();
    map_offsets.reserve(map_offsets.size() + num_rows);
    map_keys_column.prepareForSquashing(map_keys_buckets, 1);
    map_values_column.prepareForSquashing(map_values_buckets, 1);
    for (size_t i = 0; i != num_rows; ++i)
    {
        for (size_t bucket = 0; bucket != map_buckets.size(); ++bucket)
        {
            size_t offset_start = (*map_offsets_buckets[bucket])[ssize_t(i) - 1];
            size_t offset_end = (*map_offsets_buckets[bucket])[ssize_t(i)];
            map_keys_column.insertRangeFrom(*map_keys_buckets[bucket], offset_start, offset_end - offset_start);
            map_values_column.insertRangeFrom(*map_values_buckets[bucket], offset_start, offset_end - offset_start);
        }

        map_offsets.push_back(map_keys_column.size());
    }
}

/// Reassembles a single Map column from per-bucket Map columns, restoring the original
/// insertion order using the bucket index array. Each entry in the index array indicates
/// which bucket the corresponding key-value pair came from, allowing us to pull elements
/// from buckets in their original order instead of bucket-ascending order.
void SerializationMap::collectMapFromBucketsWithOrder(
    const VectorWithMemoryTracking<ColumnPtr> & map_buckets,
    const IColumn & bucket_index_column,
    IColumn & map_column) const
{
    collectMapFromBucketsWithOrderDispatch(map_buckets, bucket_index_column, map_column);
}

void SerializationMap::serializeBinaryBulkWithMultipleStreams(
    const IColumn & column,
    size_t offset,
    size_t limit,
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    /// BASIC format delegates directly to the nested Array(Tuple(K, V)) serialization.
    if (serialization_version == MergeTreeMapSerializationVersion::BASIC)
    {
        nested_serialization->serializeBinaryBulkWithMultipleStreams(extractNestedColumn(column), offset, limit, settings, state);
        return;
    }

    auto * map_state = checkAndGetState<SerializeBinaryBulkStateMapWithBuckets>(state);
    size_t end = limit && offset + limit < column.size() ? offset + limit : column.size();

    /// Fast path for a single bucket. No splitting needed, serialize the column directly.
    if (map_state->buckets == 1)
    {
        settings.path.push_back(SubstreamType::Bucket);
        settings.path.back().bucket = 0;
        nested_serialization->serializeBinaryBulkWithMultipleStreams(extractNestedColumn(column), offset, limit, settings, map_state->bucket_nested_states[0]);
        settings.path.pop_back();
    }
    /// Multiple buckets. Split the Map column by key hash, then serialize each bucket independently.
    /// Also write the bucket index stream to preserve original key order during deserialization.
    else
    {
        auto bucket_index_column = map_state->bucket_index_type->createColumn();
        auto map_buckets = splitMapToBuckets(column, offset, end, map_state->buckets, *bucket_index_column);
        for (size_t bucket = 0; bucket < map_state->buckets; ++bucket)
        {
            settings.path.push_back(SubstreamType::Bucket);
            settings.path.back().bucket = bucket;
            nested_serialization->serializeBinaryBulkWithMultipleStreams(extractNestedColumn(*map_buckets[bucket]), 0, map_buckets[bucket]->size(), settings, map_state->bucket_nested_states[bucket]);
            settings.path.pop_back();
        }

        /// Write the bucket index stream.
        settings.path.push_back(Substream::MapBucketIndexes);
        map_state->bucket_index_serialization->serializeBinaryBulkWithMultipleStreams(
            *bucket_index_column, 0, bucket_index_column->size(), settings, map_state->bucket_index_state);
        settings.path.pop_back();
    }

    /// Accumulate statistics from each serialized range.
    /// They will be written to the stream in `serializeBinaryBulkStateSuffix`.
    if (map_state->recalculate_statistics)
        map_state->statistics.merge(assert_cast<const ColumnMap &>(column).calculateStatisticsForRange(offset, end));
}

void SerializationMap::deserializeBinaryBulkWithMultipleStreams(
    IColumn & column,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsCache * cache) const
{
    auto & column_map = assert_cast<ColumnMap &>(column);

    if (!state)
        return;

    auto * map_state = checkAndGetState<DeserializeBinaryBulkStateMap>(state);

    /// BASIC format delegates directly to the nested Array(Tuple(K, V)) serialization.
    if (serialization_version == MergeTreeMapSerializationVersion::BASIC)
    {
        IColumn & nested_col = column_map.getNestedColumn();
        size_t prev_size = nested_col.size();
        nested_serialization->deserializeBinaryBulkWithMultipleStreams(nested_col, limit, settings, map_state->nested_state, cache);
        /// Cache the whole nested column so key subcolumn reads (map['key'] via SerializationMapKeyValue) reuse it.
        addColumnWithNumReadRowsToSubstreamsCache(cache, settings.path, nested_col.getPtr(), nested_col.size() - prev_size);
        return;
    }

    auto * buckets_info_state = checkAndGetState<DeserializeBinaryBulkStateBucketsInfo>(map_state->buckets_info_state);

    /// Fast path for a single bucket. No collecting needed, deserialize directly into the column.
    if (buckets_info_state->buckets == 1)
    {
        settings.path.push_back(Substream::Bucket);
        settings.path.back().bucket = 0;

        IColumn & nested_col = column_map.getNestedColumn();
        size_t prev_size = nested_col.size();
        nested_serialization->deserializeBinaryBulkWithMultipleStreams(nested_col, limit, settings, map_state->bucket_nested_states[0], cache);
        addColumnWithNumReadRowsToSubstreamsCache(cache, settings.path, nested_col.getPtr(), nested_col.size() - prev_size);

        settings.path.pop_back();
    }
    /// Multiple buckets. Deserialize each bucket into a separate Map column,
    /// then reassemble them into a single column.
    /// If bucket index data is available, use it to restore original insertion order;
    /// otherwise fall back to bucket-ascending order (old parts without the index stream).
    else
    {
        VectorWithMemoryTracking<ColumnPtr> map_buckets(buckets_info_state->buckets);
        for (size_t bucket = 0; bucket != buckets_info_state->buckets; ++bucket)
        {
            settings.path.push_back(Substream::Bucket);
            settings.path.back().bucket = bucket;
            auto mutable_bucket = column_map.cloneEmpty();
            IColumn & bucket_nested = assert_cast<ColumnMap &>(*mutable_bucket).getNestedColumn();
            nested_serialization->deserializeBinaryBulkWithMultipleStreams(bucket_nested, limit, settings, map_state->bucket_nested_states[bucket], cache);
            /// Put each bucket's nested column into the cache so that a key subcolumn read of the same bucket reuses it.
            addColumnWithNumReadRowsToSubstreamsCache(cache, settings.path, bucket_nested.getPtr(), bucket_nested.size());
            map_buckets[bucket] = std::move(mutable_bucket);
            settings.path.pop_back();
        }

        checkBucketsHaveSameNumberOfRows(map_buckets);

        if (map_state->has_bucket_index)
        {
            /// Compute total key-value pairs from per-bucket offsets.
            size_t total_kv_pairs = 0;
            for (size_t bucket = 0; bucket != buckets_info_state->buckets; ++bucket)
            {
                const auto & bucket_nested = assert_cast<const ColumnMap &>(*map_buckets[bucket]).getNestedColumn();
                const auto & bucket_offsets = bucket_nested.getOffsets();
                if (!bucket_offsets.empty())
                    total_kv_pairs += bucket_offsets.back();
            }

            /// Read bucket indexes (flat array, one per key-value pair).
            auto bucket_index_column = map_state->bucket_index_type->createColumn();
            settings.path.push_back(Substream::MapBucketIndexes);
            map_state->bucket_index_serialization->deserializeBinaryBulkWithMultipleStreams(
                *bucket_index_column, total_kv_pairs, settings, map_state->bucket_index_state, cache);
            settings.path.pop_back();

            if (bucket_index_column->size() != total_kv_pairs)
                throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Cannot read all bucket indexes of a Map column: read {} of {}",
                    bucket_index_column->size(), total_kv_pairs);

            collectMapFromBucketsWithOrder(map_buckets, *bucket_index_column, column_map);
        }
        else
        {
            collectMapFromBuckets(map_buckets, column_map);
        }
    }
}

}
