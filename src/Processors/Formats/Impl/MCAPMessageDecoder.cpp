#include <Processors/Formats/Impl/MCAPMessageDecoder.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnTuple.h>
#include <Common/checkStackSize.h>
#include <Common/isValidUTF8.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteBufferValidUTF8.h>
#include <IO/WriteHelpers.h>
#include <Processors/Formats/Impl/MCAPColumns.h>

#include <algorithm>
#include <cmath>

namespace DB
{

void MCAPOmittedPaths::clear()
{
    paths.clear();
    nesting.clear();
}

void MCAPOmittedPaths::add(std::string_view field)
{
    String path;
    for (const auto & name : nesting)
    {
        if (!path.empty())
            path += '.';
        path += name;
    }
    if (!field.empty())
    {
        if (!path.empty())
            path += '.';
        path += field;
    }

    if (std::ranges::find(paths, path) == paths.end())
        paths.push_back(std::move(path));
}

MCAPFieldPaths::MCAPFieldPaths(const MCAPMessageColumns & columns)
{
    for (const auto & column : columns)
        add(column.path, column.type);
}

void MCAPFieldPaths::add(const String & path, const DataTypePtr & type)
{
    /// Only the fields that the type names are needed.
    DataTypePtr nested = removeNullable(type);
    while (const auto * array = typeid_cast<const DataTypeArray *>(nested.get()))
        nested = removeNullable(array->getNestedType());

    const auto * tuple = typeid_cast<const DataTypeTuple *>(nested.get());
    if (!tuple || !tuple->hasExplicitNames() || tuple->getElements().empty())
    {
        paths.push_back(path);
        return;
    }

    for (size_t i = 0; i < tuple->getElements().size(); ++i)
        add(path.empty() ? tuple->getElementNames()[i] : path + "." + tuple->getElementNames()[i], tuple->getElement(i));
}

bool MCAPFieldPaths::isWhole() const
{
    return std::ranges::any_of(paths, [](const auto & path) { return path.empty(); });
}

MCAPFieldPaths MCAPFieldPaths::get(std::string_view field) const
{
    Paths res;
    for (const auto & path : paths)
    {
        if (path.empty() || path == field)
            res.emplace_back();
        else if (path.size() > field.size() && path.starts_with(field) && path[field.size()] == '.')
            res.push_back(path.substr(field.size() + 1));
    }
    return MCAPFieldPaths(std::move(res));
}

MCAPSchemaMessageDecoder::MCAPSchemaMessageDecoder(MCAPMessageColumns columns_, const FormatSettings & format_settings)
    : columns(std::move(columns_))
    , cast_settings(getMCAPCastSettings(format_settings))
{
    /// The NULLs are only the fields that a message does not have, and they are the default values of other types.
    cast_settings.null_as_default = true;
}

MutableColumnPtr MCAPSchemaMessageDecoder::createMessages()
{
    return type->createColumn();
}

ColumnPtr MCAPSchemaMessageDecoder::finishMessages(MutableColumnPtr read_messages) const
{
    return read_messages;
}

void MCAPSchemaMessageDecoder::add(std::string_view data)
{
    ++num_messages;
    if (!type)
        return;

    if (!messages)
        messages = createMessages();
    readMessage(data, *messages);
}

Columns MCAPSchemaMessageDecoder::takeColumns()
{
    ColumnPtr finished;
    if (messages)
        finished = finishMessages(std::move(messages));
    messages = nullptr;

    Columns res;
    res.reserve(columns.size());
    for (const auto & column : columns)
    {
        const DataTypePtr field_type = !type || column.path.empty() ? type : type->tryGetSubcolumnType(column.path);
        if (!finished || !field_type)
        {
            res.push_back(column.type->createColumnConstWithDefaultValue(num_messages)->convertToFullColumnIfConst());
            continue;
        }

        ColumnWithTypeAndName field(column.path.empty() ? finished : type->getSubcolumn(column.path, finished), field_type, column.name);
        castColumnToRequestedType(field, column.type, cast_settings);
        res.push_back(std::move(field.column));
    }
    num_messages = 0;
    return res;
}

void writeMCAPJSONString(std::string_view value, WriteBuffer & out)
{
    static const FormatSettings settings;
    if (UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(value.data()), value.size()))
    {
        writeJSONString(value, out, settings);
        return;
    }

    WriteBufferValidUTF8 valid_out(out);
    writeJSONString(value, valid_out, settings);
    valid_out.finalize();
}

template <typename T>
static void writeFloat(T value, WriteBuffer & out)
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

void writeMCAPJSONFloat(Float32 value, WriteBuffer & out)
{
    writeFloat(value, out);
}

void writeMCAPJSONFloat(Float64 value, WriteBuffer & out)
{
    writeFloat(value, out);
}

namespace
{

enum class Encoding : UInt8
{
    JSON,
    ROS2,
    Protobuf,
    Unsupported,
};

Encoding getEncoding(const MCAPChannel & channel, const MCAPSchema & schema)
{
    if (channel.message_encoding == "json")
        return Encoding::JSON;
    if (channel.message_encoding == "cdr" && schema.encoding == "ros2msg")
        return Encoding::ROS2;
    if (channel.message_encoding == "protobuf" && schema.encoding == "protobuf")
        return Encoding::Protobuf;
    return Encoding::Unsupported;
}

/// Applies `schema_inference_make_columns_nullable`. A tuple that can be left out gets Nullable fields and is not Nullable itself,
/// because ClickHouse reads a field of a Nullable tuple only together with the other fields.
DataTypePtr getInferredType(DataTypePtr type, bool can_be_missing, UInt64 make_columns_nullable)
{
    checkStackSize();

    can_be_missing |= isNullableOrLowCardinalityNullable(type);
    type = removeNullableOrLowCardinalityNullable(type);

    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        DataTypes elements;
        elements.reserve(tuple->getElements().size());
        for (const auto & element : tuple->getElements())
            elements.push_back(getInferredType(element, can_be_missing, make_columns_nullable));
        return make_intrusive<DataTypeTuple>(std::move(elements), tuple->getElementNames());
    }
    if (const auto * array = typeid_cast<const DataTypeArray *>(type.get()))
        return make_intrusive<DataTypeArray>(getInferredType(array->getNestedType(), false, make_columns_nullable));
    if (const auto * map = typeid_cast<const DataTypeMap *>(type.get()))
        return make_intrusive<DataTypeMap>(map->getKeyType(), getInferredType(map->getValueType(), false, make_columns_nullable));

    if (make_columns_nullable == 1 || (make_columns_nullable != 0 && can_be_missing))
        return makeNullableOrLowCardinalityNullable(type);
    return type;
}

}

MCAPMessageDecoderPtr createMCAPMessageDecoder(const MCAPChannel & channel, const MCAPSchema & schema, UInt64 max_array_size)
{
    switch (getEncoding(channel, schema))
    {
        case Encoding::JSON:
            return createMCAPJSONMessageDecoder();
        case Encoding::ROS2:
            return createMCAPROS2MessageDecoder(schema, max_array_size);
        case Encoding::Protobuf:
            return createMCAPProtobufMessageDecoder(schema, max_array_size);
        case Encoding::Unsupported:
            return nullptr;
    }
}

MCAPTypedMessageDecoderPtr createMCAPTypedMessageDecoder(
    const MCAPChannel & channel, const MCAPSchema & schema, const MCAPMessageColumns & columns, const FormatSettings & format_settings)
{
    switch (getEncoding(channel, schema))
    {
        case Encoding::JSON:
            return createMCAPJSONTypedMessageDecoder(columns, format_settings);
        case Encoding::ROS2:
            return createMCAPROS2TypedMessageDecoder(schema, columns, format_settings);
        case Encoding::Protobuf:
            return createMCAPProtobufTypedMessageDecoder(schema, columns, format_settings);
        case Encoding::Unsupported:
            return nullptr;
    }
}

DataTypePtr getMCAPMessageType(const MCAPChannel & channel, const MCAPSchema & schema, const FormatSettings & format_settings)
{
    DataTypePtr type;
    switch (getEncoding(channel, schema))
    {
        case Encoding::JSON:
            type = getMCAPJSONMessageType(schema);
            break;
        case Encoding::ROS2:
            type = getMCAPROS2MessageType(schema);
            break;
        case Encoding::Protobuf:
            type = getMCAPProtobufMessageType(schema);
            break;
        case Encoding::Unsupported:
            break;
    }
    return type ? getInferredType(type, false, format_settings.schema_inference_make_columns_nullable) : nullptr;
}

}
