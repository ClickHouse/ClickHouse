#include <Processors/Formats/Impl/MCAPMessageDecoder.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/PODArray.h>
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
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <base/unaligned.h>

#include <algorithm>
#include <bit>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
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
    Message,
};

struct ROS2Field
{
    String name;
    /// The name of the field as a JSON string with a colon after it.
    String key;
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

/// Parses a `ros2msg` schema into the form that the decoders use.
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
        bool is_repeated = false;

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
                is_repeated = !definitions[name].empty();
                continue;
            }

            const std::string_view type = takeToken(line);
            const std::string_view field = takeToken(line);
            if (field.empty() || name.empty())
                throw Exception(ErrorCodes::INCORRECT_DATA, "The schema '{}' has the line '{}', which is not a field of a ROS 2 message", schema_name, type);
            /// A constant has `=` after its name.
            if (is_repeated || field.contains('=') || trim(line).starts_with('='))
                continue;

            definitions[name].emplace_back(type, field);
        }

        /// A schema can use these two types without their definitions.
        for (const char * time : {"builtin_interfaces/Time", "builtin_interfaces/Duration"})
            definitions.try_emplace(time, VectorWithMemoryTracking<std::pair<String, String>>{{"int32", "sec"}, {"uint32", "nanosec"}});

        UnorderedSetWithMemoryTracking<String> open;
        compile(root, open);
    }

    [[nodiscard]] const ROS2Messages & getMessages() const { return messages; }

    /// The layout of a `wstring` in CDR depends on the DDS implementation, so a schema with it is not decoded.
    [[nodiscard]] bool hasWideStrings() const { return has_wide_strings; }

private:
    const String schema_name;
    /// The type and the name of each field of each message type.
    UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<std::pair<String, String>>> definitions;
    UnorderedMapWithMemoryTracking<String, size_t> positions;
    ROS2Messages messages;
    /// The positions of the message types that take no bytes in a message.
    UnorderedSetWithMemoryTracking<size_t> types_without_bytes;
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
                field.is_time = type_name == "builtin_interfaces/Time" && isTime(messages[field.message]);
                /// The size of a message does not limit the number of such elements.
                if (field.is_array && types_without_bytes.contains(field.message))
                    throw Exception(ErrorCodes::INCORRECT_DATA,
                        "The schema '{}' has the array '{}' of the message type '{}', which takes no bytes", schema_name, field_name, type_name);
            }
            message.push_back(std::move(field));
        }

        /// A message type without fields takes one byte.
        const bool takes_no_bytes = !message.empty() && std::ranges::all_of(message, [&](const ROS2Field & field)
        {
            return field.fixed_size == 0 || (field.kind == ROS2Kind::Message && types_without_bytes.contains(field.message));
        });
        if (takes_no_bytes)
            types_without_bytes.insert(position);

        open.erase(name);
        messages[position] = std::move(message);
        positions.emplace(name, position);
        return position;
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

class MCAPROS2MessageDecoder final : public IMCAPMessageDecoder
{
public:
    MCAPROS2MessageDecoder(ROS2Messages messages_, UInt64 max_array_size_)
        : messages(std::move(messages_))
        , max_array_size(max_array_size_)
    {
    }

    bool decode(std::string_view data, WriteBuffer & out, MCAPOmittedPaths * omitted_) override
    {
        auto reader = tryReadEncapsulation(data);
        if (!reader)
            return false;

        omitted = omitted_;
        decodeMessage(messages.front(), *reader, out);
        return true;
    }

private:
    const ROS2Messages messages;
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
                skipValues(messages, field, size, reader);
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
                writeMCAPJSONFloat(reader.read<Float32>(), out);
                break;
            case ROS2Kind::Float64:
                writeMCAPJSONFloat(reader.read<Float64>(), out);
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
};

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

/// A message type can have another one in several fields, so a small schema can have a huge number of fields.
constexpr size_t max_num_fields = 10000;

class ROS2TypeBuilder
{
public:
    explicit ROS2TypeBuilder(const ROS2Messages & messages_) : messages(messages_) {}

    /// Fills `fields` with all the fields of the message type and returns the type of a tuple of the needed ones.
    /// Returns null if there are none.
    DataTypePtr build(const ROS2Message & message, const MCAPFieldPaths & paths, ROS2TypedFields & fields)
    {
        checkStackSize();

        Names names;
        DataTypes types;
        for (const auto & field : message)
        {
            auto & typed_field = fields.emplace_back();
            typed_field.field = &field;

            DataTypePtr type = getType(field, paths.get(field.name), typed_field);
            if (!type)
                continue;

            typed_field.is_needed = true;
            names.push_back(field.name);
            types.push_back(field.is_array ? make_intrusive<DataTypeArray>(type) : type);
        }

        if (types.empty())
            return nullptr;
        return make_intrusive<DataTypeTuple>(std::move(types), names);
    }

private:
    const ROS2Messages & messages;
    size_t num_fields = 0;

    DataTypePtr getType(const ROS2Field & field, const MCAPFieldPaths & paths, ROS2TypedField & typed_field)
    {
        if (paths.empty())
            return nullptr;
        if (++num_fields > max_num_fields)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The type of the ROS 2 messages of a topic has more than {} fields", max_num_fields);

        switch (field.kind)
        {
            case ROS2Kind::Bool:
                return DataTypeFactory::instance().get("Bool");
            case ROS2Kind::Int8:
                return make_intrusive<DataTypeInt8>();
            case ROS2Kind::UInt8:
                return make_intrusive<DataTypeUInt8>();
            case ROS2Kind::Int16:
                return make_intrusive<DataTypeInt16>();
            case ROS2Kind::UInt16:
                return make_intrusive<DataTypeUInt16>();
            case ROS2Kind::Int32:
                return make_intrusive<DataTypeInt32>();
            case ROS2Kind::UInt32:
                return make_intrusive<DataTypeUInt32>();
            case ROS2Kind::Int64:
                return make_intrusive<DataTypeInt64>();
            case ROS2Kind::UInt64:
                return make_intrusive<DataTypeUInt64>();
            case ROS2Kind::Float32:
                return make_intrusive<DataTypeFloat32>();
            case ROS2Kind::Float64:
                return make_intrusive<DataTypeFloat64>();
            case ROS2Kind::String:
                return make_intrusive<DataTypeString>();
            case ROS2Kind::Message:
                if (field.is_time && paths.isWhole())
                {
                    typed_field.is_time = true;
                    return make_intrusive<DataTypeDateTime64>(9);
                }
                return build(messages[field.message], paths, typed_field.fields);
        }
    }
};

/// Appends messages to columns.
class MCAPROS2TypedMessageDecoder final : public MCAPSchemaMessageDecoder
{
public:
    MCAPROS2TypedMessageDecoder(ROS2Messages messages_, const MCAPMessageColumns & columns, const FormatSettings & format_settings)
        : MCAPSchemaMessageDecoder(columns, format_settings)
        , messages(std::move(messages_))
    {
        type = ROS2TypeBuilder(messages).build(messages.front(), MCAPFieldPaths(columns), fields);
        /// The end of a message after its last needed field is not read.
        while (!fields.empty() && !fields.back().is_needed)
            fields.pop_back();
    }

private:
    const ROS2Messages messages;
    ROS2TypedFields fields;

    void readMessage(std::string_view data, IColumn & to) override
    {
        auto reader = tryReadEncapsulation(data);
        if (!reader)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The message is in the CDR encoding {:02x}{:02x}, and only the plain CDR can be read into columns",
                static_cast<unsigned char>(data[0]), static_cast<unsigned char>(data[1]));
        readFields(fields, *reader, assert_cast<ColumnTuple &>(to));
    }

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
            case ROS2Kind::Int8:
                readNumbers<Int8>(size, reader, to);
                break;
            case ROS2Kind::UInt8:
                readNumbers<UInt8>(size, reader, to);
                break;
            case ROS2Kind::Int16:
                readNumbers<Int16>(size, reader, to);
                break;
            case ROS2Kind::UInt16:
                readNumbers<UInt16>(size, reader, to);
                break;
            case ROS2Kind::Int32:
                readNumbers<Int32>(size, reader, to);
                break;
            case ROS2Kind::UInt32:
                readNumbers<UInt32>(size, reader, to);
                break;
            case ROS2Kind::Int64:
                readNumbers<Int64>(size, reader, to);
                break;
            case ROS2Kind::UInt64:
                readNumbers<UInt64>(size, reader, to);
                break;
            case ROS2Kind::Float32:
                readNumbers<Float32>(size, reader, to);
                break;
            case ROS2Kind::Float64:
                readNumbers<Float64>(size, reader, to);
                break;
            case ROS2Kind::String:
                for (UInt32 i = 0; i < size; ++i)
                {
                    const std::string_view value = reader.readString();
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

MCAPMessageDecoderPtr createMCAPROS2MessageDecoder(const MCAPSchema & schema, UInt64 max_array_size)
{
    const ROS2Schema ros2_schema(schema);
    if (ros2_schema.hasWideStrings())
        return nullptr;
    return std::make_unique<MCAPROS2MessageDecoder>(ros2_schema.getMessages(), max_array_size);
}

MCAPTypedMessageDecoderPtr
createMCAPROS2TypedMessageDecoder(const MCAPSchema & schema, const MCAPMessageColumns & columns, const FormatSettings & format_settings)
{
    const ROS2Schema ros2_schema(schema);
    if (ros2_schema.hasWideStrings())
        return nullptr;
    return std::make_unique<MCAPROS2TypedMessageDecoder>(ros2_schema.getMessages(), columns, format_settings);
}

DataTypePtr getMCAPROS2MessageType(const MCAPSchema & schema)
{
    const ROS2Schema ros2_schema(schema);
    if (ros2_schema.hasWideStrings())
        return nullptr;

    const auto & messages = ros2_schema.getMessages();
    ROS2TypedFields fields;
    return ROS2TypeBuilder(messages).build(messages.front(), MCAPFieldPaths::all(), fields);
}

}
