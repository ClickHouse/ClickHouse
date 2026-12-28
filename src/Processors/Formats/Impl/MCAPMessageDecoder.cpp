#include <Processors/Formats/Impl/MCAPMessageDecoder.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteBufferFromVector.h>
#include <IO/WriteHelpers.h>
#include <Processors/Formats/Impl/MCAPColumns.h>

#include <algorithm>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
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
    , json(ColumnString::create())
    , omitted_paths(ColumnArray::create(ColumnString::create()))
{
    for (const auto & column : columns)
        (column.kind == MCAPMessageColumn::Kind::Field ? has_fields : has_json) = true;
    /// The NULLs are only the fields that a message does not have, and they are the default values of other types.
    cast_settings.null_as_default = true;
}

void MCAPSchemaMessageDecoder::setType(DataTypePtr type_, const NameSet & binary_fields)
{
    type = std::move(type_);
    if (has_json && type)
        json_writer.emplace(type, binary_fields);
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
    bool is_read = true;
    if (type)
    {
        if (!messages)
            messages = createMessages();
        is_read = readMessage(data, *messages);
        if (!is_read)
        {
            if (has_fields)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "The message is in a variant of its encoding that is not supported, such as XCDR2 of ROS 2, so it cannot be read into columns");
            messages->insertDefault();
        }
    }
    if (!has_json)
        return;

    null_map.push_back(static_cast<UInt8>(!is_read));
    /// The columns of all the fields of a type can take much more memory than the messages, so they have only a few of them.
    static constexpr size_t max_messages_before_json = 64;
    if (messages && !has_fields && messages->size() == max_messages_before_json)
        writeJSON(finishMessages(std::exchange(messages, nullptr)));
}

void MCAPSchemaMessageDecoder::writeJSON(const ColumnPtr & finished)
{
    auto & text = assert_cast<ColumnString &>(*json);
    auto & paths = assert_cast<ColumnArray &>(*omitted_paths);
    const size_t num_written = text.size();
    const size_t old_size = text.getChars().size();
    WriteBufferFromVector<ColumnString::Chars> out(text.getChars(), AppendModeTag());
    MCAPJSONWriter::OmittedPaths omitted;
    for (size_t i = num_written; i < null_map.size(); ++i)
    {
        omitted.clear();
        /// It is the value of a NULL for the types that have none.
        if (null_map[i] || !finished)
            writeCString("{}", out);
        else
            json_writer->write(*finished, i - num_written, out, omitted);
        text.getOffsets().push_back(old_size + out.count());

        for (const auto & path : omitted)
            assert_cast<ColumnString &>(paths.getData()).insertData(path.data(), path.size());
        paths.getOffsets().push_back(paths.getData().size());
    }
    out.finalize();
}

Columns MCAPSchemaMessageDecoder::takeColumns()
{
    const ColumnPtr finished = messages ? finishMessages(std::exchange(messages, nullptr)) : nullptr;
    if (has_json)
        writeJSON(finished);

    Columns res;
    res.reserve(columns.size());
    for (const auto & column : columns)
    {
        switch (column.kind)
        {
            case MCAPMessageColumn::Kind::Field:
                res.push_back(makeFieldColumn(column, finished));
                break;
            case MCAPMessageColumn::Kind::JSON:
            {
                auto nulls = ColumnUInt8::create();
                nulls->getData().assign(null_map);
                res.push_back(ColumnNullable::create(std::exchange(json, ColumnString::create()), std::move(nulls)));
                break;
            }
            case MCAPMessageColumn::Kind::OmittedPaths:
                res.push_back(std::exchange(omitted_paths, ColumnArray::create(ColumnString::create())));
                break;
        }
    }
    num_messages = 0;
    null_map.clear();
    return res;
}

/// Only a field that the schema does not have is missing. A value that is not a message has no fields.
static void checkFieldIsMissing(const IDataType & type, const String & path)
{
    for (size_t dot = path.find('.'); dot != String::npos; dot = path.find('.', dot + 1))
    {
        const String beginning = path.substr(0, dot);
        DataTypePtr nested = type.tryGetSubcolumnType(beginning);
        if (!nested)
            continue;

        nested = removeNullable(nested);
        while (const auto * array = typeid_cast<const DataTypeArray *>(nested.get()))
            nested = removeNullable(array->getNestedType());
        if (!isTuple(nested))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The field '{}' of the messages has the type {}, so it has no field '{}'", beginning, nested->getName(), path.substr(dot + 1));
    }
}

ColumnPtr MCAPSchemaMessageDecoder::makeFieldColumn(const MCAPMessageColumn & column, const ColumnPtr & finished) const
{
    const DataTypePtr field_type = !type || column.path.empty() ? type : type->tryGetSubcolumnType(column.path);
    if (finished && field_type)
    {
        ColumnWithTypeAndName field(column.path.empty() ? finished : type->getSubcolumn(column.path, finished), field_type, column.name);
        castColumnToRequestedType(field, column.type, cast_settings);
        return field.column;
    }

    if (type)
        checkFieldIsMissing(*type, column.path);
    return column.type->createColumnConstWithDefaultValue(num_messages)->convertToFullColumnIfConst();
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

/// Takes the JSON messages as they are. The messages in the encodings that are not supported are NULL.
class MCAPTextMessageDecoder final : public IMCAPMessageDecoder
{
public:
    MCAPTextMessageDecoder(const MCAPMessageColumns & columns_, bool is_json_)
        : columns(columns_)
        , is_json(is_json_)
    {
    }

    void add(std::string_view data) override
    {
        const size_t first = data.find_first_not_of(" \t\n\r");
        const bool is_object = is_json && first != std::string_view::npos && data[first] == '{';
        const std::string_view text = is_object ? data : "{}";
        json->insertData(text.data(), text.size());
        null_map->insertValue(static_cast<UInt8>(!is_object));
    }

    Columns takeColumns() override
    {
        const size_t num_messages = json->size();
        Columns res;
        for (const auto & column : columns)
        {
            if (column.kind == MCAPMessageColumn::Kind::JSON)
                res.push_back(ColumnNullable::create(std::exchange(json, ColumnString::create()), std::exchange(null_map, ColumnUInt8::create())));
            else
                res.push_back(ColumnArray::create(ColumnString::create(), ColumnArray::ColumnOffsets::create(num_messages, 0)));
        }
        json = ColumnString::create();
        null_map = ColumnUInt8::create();
        return res;
    }

private:
    const MCAPMessageColumns columns;
    const bool is_json;
    ColumnString::MutablePtr json = ColumnString::create();
    ColumnUInt8::MutablePtr null_map = ColumnUInt8::create();
};

}

MCAPMessageDecoderPtr createMCAPMessageDecoder(
    const MCAPChannel & channel, const MCAPSchema & schema, const MCAPMessageColumns & columns, const FormatSettings & format_settings)
{
    const Encoding encoding = getEncoding(channel, schema);
    MCAPMessageDecoderPtr decoder;
    if (encoding == Encoding::ROS2)
        decoder = createMCAPROS2MessageDecoder(schema, columns, format_settings);
    else if (encoding == Encoding::Protobuf)
        decoder = createMCAPProtobufMessageDecoder(schema, columns, format_settings);

    if (!decoder && !std::ranges::contains(columns, MCAPMessageColumn::Kind::Field, &MCAPMessageColumn::kind))
        decoder = std::make_unique<MCAPTextMessageDecoder>(columns, encoding == Encoding::JSON);
    return decoder;
}

DataTypePtr getMCAPMessageType(const MCAPChannel & channel, const MCAPSchema & schema, const FormatSettings & format_settings)
{
    DataTypePtr type;
    switch (getEncoding(channel, schema))
    {
        case Encoding::ROS2:
            type = getMCAPROS2MessageType(schema);
            break;
        case Encoding::Protobuf:
            type = getMCAPProtobufMessageType(schema);
            break;
        case Encoding::JSON:
        case Encoding::Unsupported:
            break;
    }
    return type ? getInferredType(type, false, format_settings.schema_inference_make_columns_nullable) : nullptr;
}

}
