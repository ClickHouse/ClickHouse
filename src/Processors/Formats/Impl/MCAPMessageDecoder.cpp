#include <Processors/Formats/Impl/MCAPMessageDecoder.h>

#include <Common/Exception.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/isValidUTF8.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferValidUTF8.h>
#include <IO/WriteHelpers.h>
#include <base/find_symbols.h>
#include <base/unaligned.h>

#include <bit>
#include <cmath>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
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

namespace
{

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

class MCAPJSONMessageDecoder final : public IMCAPMessageDecoder
{
public:
    void decode(std::string_view data, WriteBuffer & out, MCAPOmittedPaths *) override
    {
        /// The JSON type has only objects.
        const char * begin = find_first_not_symbols<' ', '\t', '\n', '\r'>(data.data(), data.data() + data.size());
        if (begin == data.data() + data.size() || *begin != '{')
            writeCString("{}", out);
        else
            out.write(data.data(), data.size());
    }
};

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
    Message,
};

struct ROS2Field
{
    String name;
    /// The name of the field as a JSON string with a colon after it.
    String key;
    ROS2Kind kind = ROS2Kind::Message;
    /// For `ROS2Kind::Message`, the position of the type in `ROS2Schema::messages`.
    size_t message = 0;
    bool is_array = false;
    /// An array without it has the number of its elements before them.
    std::optional<UInt32> fixed_size;
};

using ROS2Message = VectorWithMemoryTracking<ROS2Field>;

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

std::string_view trim(std::string_view value)
{
    while (!value.empty() && isWhitespaceASCII(value.front()))
        value.remove_prefix(1);
    while (!value.empty() && isWhitespaceASCII(value.back()))
        value.remove_suffix(1);
    return value;
}

/// Takes the characters up to the next whitespace.
std::string_view takeToken(std::string_view & line)
{
    line = trim(line);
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

/// The message types of a `ros2msg` schema in the form that the decoder uses. The type of the messages of the channel is the first.
class ROS2Schema
{
public:
    explicit ROS2Schema(const MCAPSchema & schema)
        : schema_name(schema.name)
    {
        /// The definition of the type of the channel is first. Each of the other definitions follows a line of `=` and a line `MSG: <name>`.
        String name = normalizeROS2TypeName(schema.name);
        const String root = name;
        definitions[name];

        std::string_view text(schema.data.data(), schema.data.size());
        while (!text.empty())
        {
            const size_t line_size = std::min(text.find('\n'), text.size());
            std::string_view line = text.substr(0, line_size);
            text.remove_prefix(std::min(line_size + 1, text.size()));

            line = trim(line.substr(0, line.find('#')));
            if (line.empty())
                continue;

            if (line.size() >= 3 && line.find_first_not_of('=') == std::string_view::npos)
            {
                name.clear();
                continue;
            }

            if (line.starts_with("MSG:"))
            {
                name = normalizeROS2TypeName(trim(line.substr(4)));
                definitions[name];
                continue;
            }

            const std::string_view type = takeToken(line);
            const std::string_view field = takeToken(line);
            if (field.empty() || name.empty())
                throw Exception(ErrorCodes::INCORRECT_DATA, "The schema '{}' has the line '{}', which is not a field of a ROS 2 message", schema_name, type);
            /// A constant has `=` after its name.
            if (field.contains('=') || trim(line).starts_with('='))
                continue;

            definitions[name].emplace_back(type, field);
        }

        /// A schema can use these two types without their definitions.
        for (const char * time : {"builtin_interfaces/Time", "builtin_interfaces/Duration"})
            definitions.try_emplace(time, VectorWithMemoryTracking<std::pair<String, String>>{{"int32", "sec"}, {"uint32", "nanosec"}});

        UnorderedSetWithMemoryTracking<String> open;
        compile(root, open);
    }

    [[nodiscard]] const VectorWithMemoryTracking<ROS2Message> & getMessages() const { return messages; }

    /// The layout of a `wstring` in CDR depends on the DDS implementation, so a schema with it is not decoded.
    [[nodiscard]] bool hasWideStrings() const { return has_wide_strings; }

private:
    const String schema_name;
    /// The type and the name of each field of each message type.
    UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<std::pair<String, String>>> definitions;
    UnorderedMapWithMemoryTracking<String, size_t> positions;
    VectorWithMemoryTracking<ROS2Message> messages;
    bool has_wide_strings = false;

    size_t compile(const String & name, UnorderedSetWithMemoryTracking<String> & open)
    {
        /// A schema is input data, and a message type can be inside of another one any number of times.
        checkStackSize();

        if (const auto position = positions.find(name); position != positions.end())
            return position->second;

        const auto definition = definitions.find(name);
        if (definition == definitions.end())
            throw Exception(ErrorCodes::INCORRECT_DATA, "The schema '{}' has no definition of the message type '{}'", schema_name, name);
        if (!open.insert(name).second)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The schema '{}' has the message type '{}' inside of itself", schema_name, name);

        const size_t position = messages.size();
        messages.emplace_back();
        const std::string_view package = std::string_view(name).substr(0, std::min(name.find('/'), name.size()));

        ROS2Message message;
        for (const auto & [type, field_name] : definition->second)
        {
            ROS2Field field;
            field.name = field_name;
            WriteBufferFromOwnString key;
            writeMCAPJSONString(field_name, key);
            writeChar(':', key);
            field.key = key.str();

            std::string_view base = type;
            if (const size_t bracket = base.find('['); bracket != std::string_view::npos)
            {
                /// `T[]`, `T[<=N]` and `T[N]`. Only the last one has no number of elements in a message.
                field.is_array = true;
                const std::string_view size = base.substr(bracket + 1, base.find(']', bracket) - bracket - 1);
                base = base.substr(0, bracket);
                if (!size.empty() && !size.starts_with("<="))
                {
                    UInt32 fixed_size = 0;
                    if (!tryParse(fixed_size, size))
                        throw Exception(ErrorCodes::INCORRECT_DATA, "The schema '{}' has the field '{}' with the array size '{}'", schema_name, field_name, size);
                    field.fixed_size = fixed_size;
                }
            }
            /// `string<=N` is a string with a limit of its length.
            base = base.substr(0, base.find("<="));

            if (base == "wstring")
            {
                has_wide_strings = true;
            }
            else if (const auto primitive = tryGetROS2Primitive(base))
            {
                field.kind = *primitive;
            }
            else
            {
                /// A name without a package is a type of the same package, and `Header` is also `std_msgs/Header`.
                String type_name = normalizeROS2TypeName(base);
                if (!base.contains('/'))
                {
                    type_name = String(package) + "/" + String(base);
                    if (!definitions.contains(type_name))
                        type_name = base == "Header" ? "std_msgs/Header" : String(base);
                }
                field.message = compile(type_name, open);
            }
            message.push_back(std::move(field));
        }

        open.erase(name);
        messages[position] = std::move(message);
        positions.emplace(name, position);
        return position;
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

        const T value = is_little_endian ? unalignedLoadLittleEndian<T>(pos) : unalignedLoadBigEndian<T>(pos);
        pos += sizeof(T);
        return value;
    }

    /// The length has the zero byte at the end of the string.
    std::string_view readString()
    {
        const auto length = read<UInt32>();
        if (available() < length) [[unlikely]]
            throwEnd(length);

        const std::string_view value(pos, length ? length - 1 : 0);
        pos += length;
        return value;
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

    [[noreturn]] void throwEnd(UInt64 size) const
    {
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Damaged CDR message: a value of {} bytes is needed at {}, but the message has {} bytes",
            size, encapsulation_size + (pos - begin), encapsulation_size + (end - begin));
    }
};

size_t getROS2PrimitiveSize(ROS2Kind kind)
{
    switch (kind)
    {
        case ROS2Kind::Bool:
        case ROS2Kind::Int8:
        case ROS2Kind::UInt8:
            return 1;
        case ROS2Kind::Int16:
        case ROS2Kind::UInt16:
            return 2;
        case ROS2Kind::Int32:
        case ROS2Kind::UInt32:
        case ROS2Kind::Float32:
            return 4;
        case ROS2Kind::Int64:
        case ROS2Kind::UInt64:
        case ROS2Kind::Float64:
            return 8;
        case ROS2Kind::String:
        case ROS2Kind::Message:
            return 0;
    }
}

class MCAPROS2MessageDecoder final : public IMCAPMessageDecoder
{
public:
    MCAPROS2MessageDecoder(VectorWithMemoryTracking<ROS2Message> messages_, UInt64 max_array_size_)
        : messages(std::move(messages_))
        , max_array_size(max_array_size_)
    {
    }

    void decode(std::string_view data, WriteBuffer & out, MCAPOmittedPaths * omitted_) override
    {
        omitted = omitted_;
        if (data.size() < CDRReader::encapsulation_size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Damaged CDR message: it has {} bytes", data.size());

        /// The second byte is 0 for the plain CDR in big endian and 1 in little endian. The other kinds have another layout.
        const auto kind = static_cast<UInt8>(data[1]);
        if (data[0] != 0 || kind > 1)
        {
            writeCString("{}", out);
            return;
        }

        CDRReader reader(data, kind == 1);
        decodeMessage(messages.front(), reader, out);
    }

private:
    const VectorWithMemoryTracking<ROS2Message> messages;
    const UInt64 max_array_size;
    /// The one of the message that `decode` works on.
    MCAPOmittedPaths * omitted = nullptr;

    void decodeMessage(const ROS2Message & message, CDRReader & reader, WriteBuffer & out) const
    {
        checkStackSize();

        if (message.empty())
        {
            /// ROS 2 gives one byte to a message type without fields.
            reader.skip(1);
            writeCString("{}", out);
            return;
        }

        char delimiter = '{';
        for (const auto & field : message)
        {
            writeChar(delimiter, out);
            delimiter = ',';
            writeString(field.key, out);

            if (!field.is_array)
            {
                decodeValue(field, reader, out);
                continue;
            }

            const UInt32 size = getArraySize(field, reader);
            if (size > max_array_size)
            {
                skipValues(field, size, reader);
                writeCString("null", out);
                if (omitted)
                    omitted->add(field.name);
                continue;
            }

            writeChar('[', out);
            for (UInt32 i = 0; i < size; ++i)
            {
                if (i != 0)
                    writeChar(',', out);
                decodeValue(field, reader, out);
            }
            writeChar(']', out);
        }
        writeChar('}', out);
    }

    static UInt32 getArraySize(const ROS2Field & field, CDRReader & reader)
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

    void decodeValue(const ROS2Field & field, CDRReader & reader, WriteBuffer & out) const
    {
        switch (field.kind)
        {
            case ROS2Kind::Bool:
            {
                /// `writeCString` is a macro that evaluates its argument twice.
                const bool value = reader.read<UInt8>();
                writeCString(value ? "true" : "false", out);
                break;
            }
            case ROS2Kind::Int8:
                writeIntText(reader.read<Int8>(), out);
                break;
            case ROS2Kind::UInt8:
                writeIntText(reader.read<UInt8>(), out);
                break;
            case ROS2Kind::Int16:
                writeIntText(reader.read<Int16>(), out);
                break;
            case ROS2Kind::UInt16:
                writeIntText(reader.read<UInt16>(), out);
                break;
            case ROS2Kind::Int32:
                writeIntText(reader.read<Int32>(), out);
                break;
            case ROS2Kind::UInt32:
                writeIntText(reader.read<UInt32>(), out);
                break;
            case ROS2Kind::Int64:
                writeIntText(reader.read<Int64>(), out);
                break;
            case ROS2Kind::UInt64:
                writeIntText(reader.read<UInt64>(), out);
                break;
            case ROS2Kind::Float32:
                writeMCAPJSONFloat(std::bit_cast<Float32>(reader.read<UInt32>()), out);
                break;
            case ROS2Kind::Float64:
                writeMCAPJSONFloat(std::bit_cast<Float64>(reader.read<UInt64>()), out);
                break;
            case ROS2Kind::String:
                writeMCAPJSONString(reader.readString(), out);
                break;
            case ROS2Kind::Message:
                if (omitted)
                    omitted->enter(field.name);
                decodeMessage(messages[field.message], reader, out);
                if (omitted)
                    omitted->leave();
                break;
        }
    }

    void skipValues(const ROS2Field & field, UInt32 size, CDRReader & reader) const
    {
        if (size == 0)
            return;

        if (const size_t value_size = getROS2PrimitiveSize(field.kind))
        {
            reader.align(value_size);
            reader.skip(static_cast<UInt64>(size) * value_size);
            return;
        }

        for (UInt32 i = 0; i < size; ++i)
        {
            if (field.kind == ROS2Kind::String)
                reader.readString();
            else
                skipMessage(messages[field.message], reader);
        }
    }

    void skipMessage(const ROS2Message & message, CDRReader & reader) const
    {
        checkStackSize();

        if (message.empty())
            reader.skip(1);
        for (const auto & field : message)
            skipValues(field, field.is_array ? getArraySize(field, reader) : 1, reader);
    }
};

}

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

MCAPMessageDecoderPtr createMCAPMessageDecoder(const MCAPChannel & channel, const MCAPSchema & schema, UInt64 max_array_size)
{
    if (channel.message_encoding == "json")
        return std::make_unique<MCAPJSONMessageDecoder>();

    if (channel.message_encoding == "cdr" && schema.encoding == "ros2msg")
    {
        const ROS2Schema ros2_schema(schema);
        if (ros2_schema.hasWideStrings())
            return nullptr;
        return std::make_unique<MCAPROS2MessageDecoder>(ros2_schema.getMessages(), max_array_size);
    }

    if (channel.message_encoding == "protobuf" && schema.encoding == "protobuf")
        return createMCAPProtobufMessageDecoder(schema, max_array_size);

    return nullptr;
}

}
