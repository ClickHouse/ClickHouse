#include <Processors/Formats/Impl/MCAPJSONWriter.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Base64.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Common/isValidUTF8.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/NestedUtils.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteBufferValidUTF8.h>
#include <IO/WriteHelpers.h>

#include <algorithm>
#include <cmath>

namespace DB
{

namespace
{

/// Images and point clouds are arrays with more elements.
constexpr size_t max_array_size = 4096;

const FormatSettings & getSettings()
{
    static const FormatSettings settings = []
    {
        FormatSettings res;
        /// A time in UTC does not depend on the time zone of the query, and the JSON type reads it as DateTime64(9).
        res.date_time_output_format = FormatSettings::DateTimeOutputFormat::ISO;
        res.json.quote_64bit_integers = false;
        return res;
    }();
    return settings;
}

/// Replaces the bytes that are not valid UTF-8, because the JSON type takes only valid UTF-8.
void writeValidString(std::string_view value, WriteBuffer & out)
{
    if (UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(value.data()), value.size()))
    {
        writeJSONString(value, out, getSettings());
        return;
    }

    WriteBufferValidUTF8 valid_out(out);
    writeJSONString(value, valid_out, getSettings());
    valid_out.finalize();
}

template <typename T>
void writeFloat(T value, WriteBuffer & out)
{
    /// JSON has no NaN and no infinity.
    if (!std::isfinite(value))
    {
        writeCString("null", out);
        return;
    }

    /// The decimal point keeps the type of a path of the JSON type the same in every row. A number of JSON cannot end with it.
    char buffer[DoubleConverter<false>::MAX_REPRESENTATION_LENGTH + 1];
    size_t size = writeFloatTextFastPath(value, buffer, /*force_decimal_point=*/ true);
    if (buffer[size - 1] == '.')
        buffer[size++] = '0';
    out.write(buffer, size);
}

}

MCAPJSONWriter::MCAPJSONWriter(const DataTypePtr & type, const NameSet & binary_fields)
    : root(makeNode(type, {}, binary_fields))
{
}

MCAPJSONWriter::Node MCAPJSONWriter::makeNode(const DataTypePtr & type, String path, const NameSet & binary_fields)
{
    checkStackSize();

    const DataTypePtr nested = removeLowCardinalityAndNullable(type);
    Node node;
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(nested.get()))
    {
        node.kind = Node::Kind::Tuple;
        for (size_t i = 0; i < tuple->getElements().size(); ++i)
        {
            const String & name = tuple->getElementNames()[i];
            auto & child = node.children.emplace_back(makeNode(tuple->getElement(i), Nested::concatenateName(path, name), binary_fields));
            WriteBufferFromOwnString key;
            writeValidString(name, key);
            writeChar(':', key);
            child.key = key.str();
        }
    }
    else if (const auto * array = typeid_cast<const DataTypeArray *>(nested.get()))
    {
        node.kind = Node::Kind::Array;
        node.children.push_back(makeNode(array->getNestedType(), path, binary_fields));
    }
    else if (const auto * map = typeid_cast<const DataTypeMap *>(nested.get()))
    {
        node.kind = Node::Kind::Map;
        node.serialization = map->getKeyType()->getDefaultSerialization();
        node.children.push_back(makeNode(map->getValueType(), path, binary_fields));
    }
    else if (WhichDataType(nested).isFloat32())
        node.kind = Node::Kind::Float32;
    else if (WhichDataType(nested).isFloat64())
        node.kind = Node::Kind::Float64;
    else if (WhichDataType(nested).isString())
        node.kind = binary_fields.contains(path) ? Node::Kind::Binary : Node::Kind::String;
    else
        node.serialization = nested->getDefaultSerialization();
    node.path = std::move(path);
    return node;
}

void MCAPJSONWriter::write(const IColumn & messages, size_t row, WriteBuffer & out, OmittedPaths & omitted_paths) const
{
    writeNode(root, messages, row, out, omitted_paths);
}

void MCAPJSONWriter::writeNode(const Node & node, const IColumn & column, size_t row, WriteBuffer & out, OmittedPaths & omitted_paths)
{
    if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&column))
    {
        if (nullable->isNullAt(row))
            writeCString("null", out);
        else
            writeNode(node, nullable->getNestedColumn(), row, out, omitted_paths);
        return;
    }

    switch (node.kind)
    {
        case Node::Kind::Tuple:
            writeTuple(node, column, row, out, omitted_paths);
            break;
        case Node::Kind::Array:
            writeArray(node, column, row, out, omitted_paths);
            break;
        case Node::Kind::Map:
            writeMap(node, column, row, out, omitted_paths);
            break;
        case Node::Kind::Float32:
            writeFloat(assert_cast<const ColumnFloat32 &>(column).getData()[row], out);
            break;
        case Node::Kind::Float64:
            writeFloat(assert_cast<const ColumnFloat64 &>(column).getData()[row], out);
            break;
        case Node::Kind::String:
            writeValidString(column.getDataAt(row), out);
            break;
        case Node::Kind::Binary:
            if (column.getDataAt(row).size() > max_array_size)
                writeOmitted(node, out, omitted_paths);
            else
                writeJSONString(base64Encode(String(column.getDataAt(row))), out, getSettings());
            break;
        case Node::Kind::Other:
            node.serialization->serializeTextJSON(column, row, out, getSettings());
            break;
    }
}

void MCAPJSONWriter::writeTuple(const Node & node, const IColumn & column, size_t row, WriteBuffer & out, OmittedPaths & omitted_paths)
{
    const auto & tuple = assert_cast<const ColumnTuple &>(column);
    writeChar('{', out);
    bool is_first = true;
    for (size_t i = 0; i < node.children.size(); ++i)
    {
        const IColumn & field = tuple.getColumn(i);
        if (field.isNullAt(row))
            continue;
        if (!is_first)
            writeChar(',', out);
        is_first = false;
        writeString(node.children[i].key, out);
        writeNode(node.children[i], field, row, out, omitted_paths);
    }
    writeChar('}', out);
}

void MCAPJSONWriter::writeArray(const Node & node, const IColumn & column, size_t row, WriteBuffer & out, OmittedPaths & omitted_paths)
{
    const auto & array = assert_cast<const ColumnArray &>(column);
    const size_t begin = array.getOffsets()[row - 1];
    const size_t end = array.getOffsets()[row];
    if (end - begin > max_array_size)
    {
        writeOmitted(node, out, omitted_paths);
        return;
    }

    writeChar('[', out);
    for (size_t i = begin; i < end; ++i)
    {
        if (i != begin)
            writeChar(',', out);
        writeNode(node.children.front(), array.getData(), i, out, omitted_paths);
    }
    writeChar(']', out);
}

void MCAPJSONWriter::writeMap(const Node & node, const IColumn & column, size_t row, WriteBuffer & out, OmittedPaths & omitted_paths)
{
    const auto & array = assert_cast<const ColumnMap &>(column).getNestedColumn();
    const auto & entries = assert_cast<const ColumnTuple &>(array.getData());
    const size_t begin = array.getOffsets()[row - 1];
    const size_t end = array.getOffsets()[row];
    if (end - begin > max_array_size)
    {
        writeOmitted(node, out, omitted_paths);
        return;
    }

    /// A message can have several entries with one key, and the value of the key is in the last of them.
    VectorWithMemoryTracking<String> keys(end - begin);
    VectorWithMemoryTracking<UInt8> is_last(end - begin);
    UnorderedSetWithMemoryTracking<std::string_view> found_keys;
    for (size_t i = keys.size(); i > 0; --i)
    {
        WriteBufferFromOwnString key;
        node.serialization->serializeText(entries.getColumn(0), begin + i - 1, key, getSettings());
        keys[i - 1] = key.str();
        is_last[i - 1] = found_keys.insert(keys[i - 1]).second;
    }

    writeChar('{', out);
    bool is_first = true;
    for (size_t i = 0; i < keys.size(); ++i)
    {
        if (!is_last[i])
            continue;
        if (!is_first)
            writeChar(',', out);
        is_first = false;
        writeValidString(keys[i], out);
        writeChar(':', out);
        writeNode(node.children.front(), entries.getColumn(1), begin + i, out, omitted_paths);
    }
    writeChar('}', out);
}

void MCAPJSONWriter::writeOmitted(const Node & node, WriteBuffer & out, OmittedPaths & omitted_paths)
{
    writeCString("null", out);
    if (std::ranges::find(omitted_paths, node.path) == omitted_paths.end())
        omitted_paths.push_back(node.path);
}

}
