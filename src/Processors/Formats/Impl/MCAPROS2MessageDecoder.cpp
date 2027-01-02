#include <Processors/Formats/Impl/MCAPMessageDecoder.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/PODArray.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Core/Names.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadHelpers.h>
#include <base/unaligned.h>

#include <algorithm>
#include <bit>
#include <expected>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

namespace
{

enum class ROS2Kind : UInt8
{
    Bool,
    Int8,
    UInt8,
    Int16,
    UInt16,
    Int32,
    UInt32,
    Int64,
    UInt64,
    Float32,
    Float64,
    String,
    /// `uint8[]`, `byte[]` or `char[]`, such as an image. An array with a fixed size is usually a few numbers, so it stays an array.
    Bytes,
    Message,
};

struct ROS2Field
{
    String name;
    ROS2Kind kind = ROS2Kind::Message;
    /// For `ROS2Kind::Message`, the position of the type in `ROS2Messages`.
    size_t message = 0;
    /// The type is `builtin_interfaces/Time`, which has seconds and nanoseconds since the epoch.
    bool is_time = false;
    bool is_array = false;
    /// An array without it has the number of its elements before them.
    std::optional<UInt32> fixed_size;
};

using ROS2Message = VectorWithMemoryTracking<ROS2Field>;
/// The message types of a schema. The type of the messages of the channel is the first.
using ROS2Messages = VectorWithMemoryTracking<ROS2Message>;

std::optional<ROS2Kind> tryGetROS2Primitive(std::string_view name)
{
    static constexpr std::pair<std::string_view, ROS2Kind> primitives[] = {
        {"bool", ROS2Kind::Bool},
        {"byte", ROS2Kind::UInt8},
        {"char", ROS2Kind::UInt8},
        {"int8", ROS2Kind::Int8},
        {"uint8", ROS2Kind::UInt8},
        {"int16", ROS2Kind::Int16},
        {"uint16", ROS2Kind::UInt16},
        {"int32", ROS2Kind::Int32},
        {"uint32", ROS2Kind::UInt32},
        {"int64", ROS2Kind::Int64},
        {"uint64", ROS2Kind::UInt64},
        {"float32", ROS2Kind::Float32},
        {"float64", ROS2Kind::Float64},
        {"string", ROS2Kind::String},
    };

    for (const auto & [primitive, kind] : primitives)
        if (name == primitive)
            return kind;
    return {};
}

/// Takes the characters up to the next whitespace.
std::string_view takeToken(std::string_view & line)
{
    line = trimWhitespace(line);
    size_t size = 0;
    while (size < line.size() && !isWhitespaceASCII(line[size]))
        ++size;
    const std::string_view token = line.substr(0, size);
    line.remove_prefix(size);
    return token;
}

/// `sensor_msgs/msg/Imu` and `sensor_msgs/Imu` are the same type.
String normalizeROS2TypeName(std::string_view name)
{
    const size_t first = name.find('/');
    const size_t last = name.rfind('/');
    if (first == std::string_view::npos || first == last)
        return String(name);
    return String(name.substr(0, first)) + String(name.substr(last));
}

/// Parses a schema in the `ros2msg` encoding. An error tells what is wrong with the schema.
class ROS2SchemaParser
{
public:
    static std::expected<ROS2Messages, String> parse(const MCAPSchema & schema)
    {
        ROS2SchemaParser parser;
        if (auto error = parser.readDefinitions(schema))
            return std::unexpected(std::move(*error));
        if (const auto root = parser.addMessage(normalizeROS2TypeName(schema.name)); !root)
            return std::unexpected(root.error());
        return std::move(parser.messages);
    }

private:
    struct FieldDefinition
    {
        String type;
        String name;
    };

    using Definition = VectorWithMemoryTracking<FieldDefinition>;

    UnorderedMapWithMemoryTracking<String, Definition> definitions;
    UnorderedMapWithMemoryTracking<String, size_t> positions;
    UnorderedSetWithMemoryTracking<String> open_types;
    ROS2Messages messages;

    /// Returns an error.
    std::optional<String> readDefinitions(const MCAPSchema & schema)
    {
        /// The definition of the type of the channel is first. Each of the other definitions follows a line of `=` and a line `MSG: <name>`.
        String type_name = normalizeROS2TypeName(schema.name);
        definitions[type_name];
        bool is_repeated = false;

        std::string_view text(schema.data.data(), schema.data.size());
        while (!text.empty())
        {
            const size_t line_size = std::min(text.find('\n'), text.size());
            std::string_view line = text.substr(0, line_size);
            text.remove_prefix(std::min(line_size + 1, text.size()));

            line = trimWhitespace(line.substr(0, line.find('#')));
            if (line.empty())
                continue;

            if (line.size() >= 3 && line.find_first_not_of('=') == std::string_view::npos)
            {
                type_name.clear();
                continue;
            }

            if (line.starts_with("MSG:"))
            {
                type_name = normalizeROS2TypeName(trimWhitespace(line.substr(4)));
                is_repeated = !definitions[type_name].empty();
                continue;
            }

            std::string_view rest = line;
            const std::string_view type = takeToken(rest);
            std::string_view name = takeToken(rest);
            /// A constant has `=` after its name.
            const bool is_constant = name.contains('=') || trimWhitespace(rest).starts_with('=');
            name = name.substr(0, name.find('='));
            if (type_name.empty() || name.empty() || !std::ranges::all_of(name, isWordCharASCII))
                return fmt::format("the schema '{}' has the line '{}', which is not a field of a ROS 2 message", schema.name, line);

            if (!is_repeated && !is_constant)
                definitions[type_name].push_back({String(type), String(name)});
        }

        /// A schema can use these two types without their definitions.
        for (const char * time : {"builtin_interfaces/Time", "builtin_interfaces/Duration"})
            definitions.try_emplace(time, Definition{{"int32", "sec"}, {"uint32", "nanosec"}});
        return {};
    }

    /// Returns the position of the message type in `messages`.
    std::expected<size_t, String> addMessage(const String & type_name)
    {
        if (const auto position = positions.find(type_name); position != positions.end())
            return position->second;

        const auto definition = definitions.find(type_name);
        if (definition == definitions.end())
            return std::unexpected(fmt::format("the schema has no definition of the message type '{}'", type_name));
        if (open_types.size() == mcap_max_message_depth)
            return std::unexpected(fmt::format("the schema has more than {} message types inside of each other", mcap_max_message_depth));
        if (!open_types.insert(type_name).second)
            return std::unexpected(fmt::format("the schema has the message type '{}' inside of itself", type_name));

        const size_t position = messages.size();
        messages.emplace_back();
        const std::string_view package = std::string_view(type_name).substr(0, std::min(type_name.find('/'), type_name.size()));

        ROS2Message message;
        UnorderedSetWithMemoryTracking<std::string_view> names;
        for (const auto & field_definition : definition->second)
        {
            if (!names.insert(field_definition.name).second)
                return std::unexpected(fmt::format("the message type '{}' has the field '{}' twice", type_name, field_definition.name));

            auto field = makeField(field_definition, package);
            if (!field)
                return std::unexpected(field.error());
            message.push_back(std::move(*field));
        }

        open_types.erase(type_name);
        messages[position] = std::move(message);
        positions.emplace(type_name, position);
        return position;
    }

    std::expected<ROS2Field, String> makeField(const FieldDefinition & definition, std::string_view package)
    {
        ROS2Field field;
        field.name = definition.name;

        std::string_view type = definition.type;
        if (const size_t bracket = type.find('['); bracket != std::string_view::npos)
        {
            /// `T[]`, `T[<=N]` and `T[N]`. Only the last one has no number of elements in a message.
            field.is_array = true;
            const std::string_view size = type.substr(bracket + 1, type.find(']', bracket) - bracket - 1);
            type = type.substr(0, bracket);
            if (!size.empty() && !size.starts_with("<="))
            {
                UInt32 fixed_size = 0;
                if (!tryParse(fixed_size, size) || fixed_size == 0)
                    return std::unexpected(fmt::format("the field '{}' of the schema has the array size '{}'", field.name, size));
                field.fixed_size = fixed_size;
            }
        }
        /// `string<=N` is a string with a limit of its length.
        type = type.substr(0, type.find("<="));

        /// Its layout in CDR depends on the DDS implementation.
        if (type == "wstring")
            return std::unexpected(fmt::format("the field '{}' of the schema has the type `wstring`, which is not supported", field.name));

        if (const auto primitive = tryGetROS2Primitive(type))
        {
            field.kind = *primitive;
            if (field.kind == ROS2Kind::UInt8 && field.is_array && !field.fixed_size)
            {
                field.kind = ROS2Kind::Bytes;
                field.is_array = false;
            }
            return field;
        }

        /// A name without a package is a type of the same package, and `Header` is also `std_msgs/Header`.
        String type_name = normalizeROS2TypeName(type);
        if (!type.contains('/'))
        {
            type_name = fmt::format("{}/{}", package, type);
            if (!definitions.contains(type_name))
                type_name = type == "Header" ? "std_msgs/Header" : String(type);
        }

        const auto message = addMessage(type_name);
        if (!message)
            return std::unexpected(message.error());
        field.message = *message;
        field.is_time = type_name == "builtin_interfaces/Time" && isTime(messages[field.message]);
        return field;
    }

    static bool isTime(const ROS2Message & message)
    {
        return message.size() == 2 && !message[0].is_array && !message[1].is_array
            && message[0].kind == ROS2Kind::Int32 && message[0].name == "sec"
            && message[1].kind == ROS2Kind::UInt32 && message[1].name == "nanosec";
    }
};

/// Reads the values of a message in the plain CDR encoding. A value of N bytes is at an offset that is a multiple of N.
class CDRReader
{
public:
    CDRReader(std::string_view data, bool is_little_endian_)
        : begin(data.data() + encapsulation_size)
        , pos(begin)
        , end(data.data() + data.size())
        , is_little_endian(is_little_endian_)
    {
    }

    static constexpr size_t encapsulation_size = 4;

    template <typename T>
    ALWAYS_INLINE T read()
    {
        align(sizeof(T));
        if (available() < sizeof(T)) [[unlikely]]
            throwEnd(sizeof(T));

        const T value = load<T>(pos);
        pos += sizeof(T);
        return value;
    }

    /// Appends `size` values to `to`.
    template <typename T>
    void read(size_t size, PaddedPODArray<T> & to)
    {
        if (size == 0)
            return;

        align(sizeof(T));
        const size_t bytes = size * sizeof(T);
        if (available() < bytes) [[unlikely]]
            throwEnd(bytes);

        const size_t old_size = to.size();
        to.resize(old_size + size);
        if (is_little_endian == (std::endian::native == std::endian::little))
            memcpy(to.data() + old_size, pos, bytes);
        else
            for (size_t i = 0; i < size; ++i)
                to[old_size + i] = load<T>(pos + i * sizeof(T));
        pos += bytes;
    }

    std::string_view readBytes()
    {
        const auto size = read<UInt32>();
        if (available() < size) [[unlikely]]
            throwEnd(size);

        const std::string_view value(pos, size);
        pos += size;
        return value;
    }

    /// Without the zero byte at its end.
    std::string_view readString()
    {
        const std::string_view value = readBytes();
        return value.substr(0, value.empty() ? 0 : value.size() - 1);
    }

    void align(size_t size)
    {
        if (const size_t rest = static_cast<size_t>(pos - begin) % size)
            skip(size - rest);
    }

    void skip(UInt64 size)
    {
        if (available() < size) [[unlikely]]
            throwEnd(size);
        pos += size;
    }

    [[nodiscard]] size_t available() const { return static_cast<size_t>(end - pos); }

private:
    const char * const begin;
    const char * pos;
    const char * const end;
    const bool is_little_endian;

    template <typename T>
    ALWAYS_INLINE T load(const char * from) const
    {
        return is_little_endian ? unalignedLoadLittleEndian<T>(from) : unalignedLoadBigEndian<T>(from);
    }

    [[noreturn]] void throwEnd(UInt64 size) const
    {
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Damaged CDR message: a value of {} bytes is needed at {}, but the message has {} bytes",
            size, encapsulation_size + (pos - begin), encapsulation_size + (end - begin));
    }
};

/// Calls `f` with a value of the type of the number.
template <typename F>
decltype(auto) callWithNumber(ROS2Kind kind, F && f)
{
    switch (kind)
    {
        case ROS2Kind::Int8: return f(Int8());
        case ROS2Kind::UInt8: return f(UInt8());
        case ROS2Kind::Int16: return f(Int16());
        case ROS2Kind::UInt16: return f(UInt16());
        case ROS2Kind::Int32: return f(Int32());
        case ROS2Kind::UInt32: return f(UInt32());
        case ROS2Kind::Int64: return f(Int64());
        case ROS2Kind::UInt64: return f(UInt64());
        case ROS2Kind::Float32: return f(Float32());
        case ROS2Kind::Float64: return f(Float64());
        case ROS2Kind::Bool:
        case ROS2Kind::String:
        case ROS2Kind::Bytes:
        case ROS2Kind::Message:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A ROS 2 field is not a number");
    }
}

/// Returns nothing if the message is not in the plain CDR encoding.
std::optional<CDRReader> tryReadEncapsulation(std::string_view data)
{
    if (data.size() < CDRReader::encapsulation_size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Damaged CDR message: it has {} bytes", data.size());

    /// The second byte is 0 for the plain CDR in big endian and 1 in little endian. The other kinds have another layout.
    const auto kind = static_cast<UInt8>(data[1]);
    if (data[0] != 0 || kind > 1)
        return std::nullopt;
    return CDRReader(data, kind == 1);
}

UInt32 getArraySize(const ROS2Field & field, CDRReader & reader)
{
    if (field.fixed_size)
        return *field.fixed_size;

    /// An element has at least one byte.
    const auto size = reader.read<UInt32>();
    if (size > reader.available())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Damaged CDR message: an array has {} elements, but the message has {} more bytes", size, reader.available());
    return size;
}

void skipMessage(const ROS2Messages & messages, const ROS2Message & message, CDRReader & reader);

void skipValues(const ROS2Messages & messages, const ROS2Field & field, UInt32 size, CDRReader & reader)
{
    if (size == 0)
        return;

    if (field.kind != ROS2Kind::String && field.kind != ROS2Kind::Bytes && field.kind != ROS2Kind::Message)
    {
        const size_t value_size = field.kind == ROS2Kind::Bool ? 1 : callWithNumber(field.kind, [](auto number) { return sizeof(number); });
        reader.align(value_size);
        reader.skip(static_cast<UInt64>(size) * value_size);
        return;
    }

    for (UInt32 i = 0; i < size; ++i)
    {
        if (field.kind != ROS2Kind::Message)
            reader.readBytes();
        else
            skipMessage(messages, messages[field.message], reader);
    }
}

void skipField(const ROS2Messages & messages, const ROS2Field & field, CDRReader & reader)
{
    skipValues(messages, field, field.is_array ? getArraySize(field, reader) : 1, reader);
}

void skipMessage(const ROS2Messages & messages, const ROS2Message & message, CDRReader & reader)
{
    checkStackSize();

    if (message.empty())
        reader.skip(1);
    for (const auto & field : message)
        skipField(messages, field, reader);
}

/// A field of a message type for the decoder into columns.
struct ROS2TypedField
{
    const ROS2Field * field = nullptr;
    /// Otherwise its values are skipped.
    bool is_needed = false;
    /// Its values are read into a column of times and not of tuples.
    bool is_time = false;
    /// The fields of its message type.
    VectorWithMemoryTracking<ROS2TypedField> fields;
};

using ROS2TypedFields = VectorWithMemoryTracking<ROS2TypedField>;

MCAPFields getNeededFields(const ROS2TypedFields & typed_fields)
{
    MCAPFields fields;
    for (const auto & typed_field : typed_fields)
        if (typed_field.is_needed)
            fields.push_back({typed_field.field->name, getNeededFields(typed_field.fields)});
    return fields;
}

class ROS2TypeBuilder
{
public:
    explicit ROS2TypeBuilder(const ROS2Messages & messages_) : messages(messages_) {}

    /// Fills `fields` with all the fields of the message type and returns the type of a tuple of the needed ones, or null if there are none.
    DataTypePtr build(const ROS2Message & message, const MCAPFieldPaths & paths, ROS2TypedFields & fields)
    {
        Names names;
        DataTypes types;
        for (const auto & field : message)
        {
            auto & typed_field = fields.emplace_back();
            typed_field.field = &field;

            const MCAPFieldPaths field_paths = paths.get(field.name);
            const DataTypePtr type = field_paths.empty() || num_fields > mcap_max_message_fields ? nullptr : getType(field, field_paths, typed_field);
            if (!type)
                continue;

            typed_field.is_needed = true;
            names.push_back(field.name);
            types.push_back(field.is_array ? make_intrusive<DataTypeArray>(type) : type);
        }

        if (types.empty())
            return nullptr;
        return paths.makeTuple(types, names);
    }

    [[nodiscard]] bool hasTooManyFields() const { return num_fields > mcap_max_message_fields; }

private:
    const ROS2Messages & messages;
    size_t num_fields = 0;

    DataTypePtr getType(const ROS2Field & field, const MCAPFieldPaths & paths, ROS2TypedField & typed_field)
    {
        ++num_fields;
        switch (field.kind)
        {
            case ROS2Kind::Bool:
                return DataTypeFactory::instance().get("Bool");
            case ROS2Kind::String:
            case ROS2Kind::Bytes:
                return make_intrusive<DataTypeString>();
            case ROS2Kind::Message:
                if (field.is_time && paths.isWhole())
                {
                    typed_field.is_time = true;
                    return make_intrusive<DataTypeDateTime64>(9);
                }
                return build(messages[field.message], paths, typed_field.fields);
            default:
                return callWithNumber(field.kind, [](auto number) -> DataTypePtr { return make_intrusive<DataTypeNumber<decltype(number)>>(); });
        }
    }
};

/// Appends messages to columns.
class MCAPROS2MessageReader final : public IMCAPMessageReader
{
public:
    static MCAPMessageReaderOrError create(ROS2Messages messages_, const MCAPFieldPaths & paths)
    {
        auto reader = std::make_unique<MCAPROS2MessageReader>(std::move(messages_));
        ROS2TypeBuilder builder(reader->messages);
        reader->type = builder.build(reader->messages.front(), paths, reader->typed_fields);
        if (builder.hasTooManyFields())
            return std::unexpected(fmt::format("the schema has more than {} fields in all its nested messages", mcap_max_message_fields));
        reader->fields = getNeededFields(reader->typed_fields);
        /// The end of a message after its last needed field is not read.
        while (!reader->typed_fields.empty() && !reader->typed_fields.back().is_needed)
            reader->typed_fields.pop_back();
        return reader;
    }

    explicit MCAPROS2MessageReader(ROS2Messages messages_) : messages(std::move(messages_)) {}

    bool read(std::string_view message, IColumn & to) override
    {
        auto reader = tryReadEncapsulation(message);
        if (!reader)
        {
            to.insertDefault();
            return false;
        }
        readFields(typed_fields, *reader, assert_cast<ColumnTuple &>(to));
        return true;
    }

private:
    const ROS2Messages messages;
    ROS2TypedFields typed_fields;

    void readFields(const ROS2TypedFields & message_fields, CDRReader & reader, ColumnTuple & to) const
    {
        checkStackSize();

        size_t position = 0;
        for (const auto & typed_field : message_fields)
        {
            const ROS2Field & field = *typed_field.field;
            if (!typed_field.is_needed)
            {
                skipField(messages, field, reader);
                continue;
            }

            IColumn & column = to.getColumn(position);
            ++position;
            if (field.is_array)
            {
                auto & array = assert_cast<ColumnArray &>(column);
                readValues(typed_field, getArraySize(field, reader), reader, array.getData());
                array.getOffsets().push_back(array.getData().size());
            }
            else
                readValues(typed_field, 1, reader, column);
        }
    }

    void readValues(const ROS2TypedField & typed_field, UInt32 size, CDRReader & reader, IColumn & to) const
    {
        switch (typed_field.field->kind)
        {
            case ROS2Kind::Bool:
                for (UInt32 i = 0; i < size; ++i)
                    assert_cast<ColumnUInt8 &>(to).insertValue(reader.read<UInt8>() != 0);
                break;
            case ROS2Kind::String:
            case ROS2Kind::Bytes:
                for (UInt32 i = 0; i < size; ++i)
                {
                    const std::string_view value = typed_field.field->kind == ROS2Kind::String ? reader.readString() : reader.readBytes();
                    assert_cast<ColumnString &>(to).insertData(value.data(), value.size());
                }
                break;
            case ROS2Kind::Message:
                if (typed_field.is_time)
                {
                    for (UInt32 i = 0; i < size; ++i)
                    {
                        const auto seconds = reader.read<Int32>();
                        const auto nanoseconds = reader.read<UInt32>();
                        assert_cast<ColumnDateTime64 &>(to).insertValue(static_cast<Int64>(seconds) * 1'000'000'000 + nanoseconds);
                    }
                    break;
                }
                for (UInt32 i = 0; i < size; ++i)
                    readFields(typed_field.fields, reader, assert_cast<ColumnTuple &>(to));
                break;
            default:
                callWithNumber(typed_field.field->kind, [&](auto number) { readNumbers<decltype(number)>(size, reader, to); });
                break;
        }
    }

    template <typename T>
    static void readNumbers(UInt32 size, CDRReader & reader, IColumn & to)
    {
        auto & values = assert_cast<ColumnVector<T> &>(to).getData();
        if (size == 1)
            values.push_back(reader.read<T>());
        else
            reader.read(size, values);
    }
};

}

MCAPMessageReaderOrError createMCAPROS2MessageReader(const MCAPSchema & schema, const MCAPFieldPaths & paths)
{
    auto messages = ROS2SchemaParser::parse(schema);
    if (!messages)
        return std::unexpected(messages.error());
    return MCAPROS2MessageReader::create(std::move(*messages), paths);
}

}
