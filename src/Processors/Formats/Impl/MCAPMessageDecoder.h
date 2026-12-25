#pragma once

#include <Columns/IColumn_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/DataTypePtr_fwd.h>
#include <Formats/castColumnToRequestedType.h>
#include <Processors/Formats/Impl/MCAPRecords.h>

#include <memory>

namespace DB
{

class WriteBuffer;
struct FormatSettings;

/// The paths of the arrays that a decoder writes as null because of their size, for one message.
/// A path has the names of the fields of the schema, so the same field of all the elements of an array has one path.
class MCAPOmittedPaths
{
public:
    void clear();
    /// The fields that follow are the ones of the message in `field`, until `leave`. The name must live as long as the decoder.
    void enter(std::string_view field) { nesting.push_back(field); }
    void leave() { nesting.pop_back(); }
    /// Without `field`, the path is the one of the message that was entered last.
    void add(std::string_view field);

    [[nodiscard]] const VectorWithMemoryTracking<String> & get() const { return paths; }

private:
    VectorWithMemoryTracking<String> paths;
    VectorWithMemoryTracking<std::string_view> nesting;
};

/// Writes the messages of one channel as JSON objects.
class IMCAPMessageDecoder
{
public:
    virtual ~IMCAPMessageDecoder() = default;
    /// Returns false and writes nothing if the message has no form as a JSON object. `omitted` can be null.
    virtual bool decode(std::string_view data, WriteBuffer & out, MCAPOmittedPaths * omitted) = 0;
};

using MCAPMessageDecoderPtr = std::unique_ptr<IMCAPMessageDecoder>;

/// Returns null if the message encoding of the channel or the encoding of its schema is not supported.
/// An array of a message with more than `max_array_size` elements is written as null.
MCAPMessageDecoderPtr createMCAPMessageDecoder(const MCAPChannel & channel, const MCAPSchema & schema, UInt64 max_array_size);

/// A column that is made from the field `path` of messages, or from the whole messages if it is empty. The path has the names of
/// the fields with dots between them. A field of the elements of an array has the path of the array before its name.
struct MCAPMessageColumn
{
    String path;
    String name;
    DataTypePtr type;
};

using MCAPMessageColumns = VectorWithMemoryTracking<MCAPMessageColumn>;

/// Decodes the messages of one channel into columns of the given types.
class IMCAPTypedMessageDecoder
{
public:
    virtual ~IMCAPTypedMessageDecoder() = default;
    virtual void add(std::string_view data) = 0;
    /// The columns have the messages that were added after the last call.
    virtual Columns takeColumns() = 0;
};

using MCAPTypedMessageDecoderPtr = std::unique_ptr<IMCAPTypedMessageDecoder>;

/// Both return null if the encoding is not supported. `format_settings` has to outlive the decoder.
MCAPTypedMessageDecoderPtr createMCAPTypedMessageDecoder(
    const MCAPChannel & channel, const MCAPSchema & schema, const MCAPMessageColumns & columns, const FormatSettings & format_settings);
/// The type of the messages by the schema. It is a named tuple. It is also null if the schema does not tell the fields.
DataTypePtr getMCAPMessageType(const MCAPChannel & channel, const MCAPSchema & schema, const FormatSettings & format_settings);

/// The fields that are needed.
class MCAPFieldPaths
{
public:
    explicit MCAPFieldPaths(const MCAPMessageColumns & columns);
    static MCAPFieldPaths all() { return MCAPFieldPaths(Paths{""}); }

    [[nodiscard]] bool empty() const { return paths.empty(); }
    /// Whether the value itself is needed and not only some of its fields.
    [[nodiscard]] bool isWhole() const;
    /// The paths inside of the field.
    [[nodiscard]] MCAPFieldPaths get(std::string_view field) const;

private:
    using Paths = VectorWithMemoryTracking<String>;

    Paths paths;

    explicit MCAPFieldPaths(Paths paths_) : paths(std::move(paths_)) {}
    void add(const String & path, const DataTypePtr & type);
};

/// Decodes messages into a tuple of the needed fields that the schema has, in the types that follow from the schema.
/// The columns are made from it. A field that a message does not have is NULL in it.
class MCAPSchemaMessageDecoder : public IMCAPTypedMessageDecoder
{
public:
    void add(std::string_view data) final;
    Columns takeColumns() final;

protected:
    MCAPSchemaMessageDecoder(MCAPMessageColumns columns_, const FormatSettings & format_settings);

    /// A named tuple. It is null if there are no such fields.
    DataTypePtr type;

private:
    const MCAPMessageColumns columns;
    RequestedTypeCastSettings cast_settings;
    MutableColumnPtr messages;
    size_t num_messages = 0;

    /// A decoder can fill a column that is not of `type`, and then `finishMessages` converts it.
    virtual MutableColumnPtr createMessages();
    virtual void readMessage(std::string_view data, IColumn & to) = 0;
    [[nodiscard]] virtual ColumnPtr finishMessages(MutableColumnPtr read_messages) const;
};

/// The parts of the functions above for each encoding. In the types that they return, all that a message can leave out is Nullable.

MCAPMessageDecoderPtr createMCAPROS2MessageDecoder(const MCAPSchema & schema, UInt64 max_array_size);
MCAPTypedMessageDecoderPtr
createMCAPROS2TypedMessageDecoder(const MCAPSchema & schema, const MCAPMessageColumns & columns, const FormatSettings & format_settings);
DataTypePtr getMCAPROS2MessageType(const MCAPSchema & schema);

/// They return null if ClickHouse is built without Protobuf.
MCAPMessageDecoderPtr createMCAPProtobufMessageDecoder(const MCAPSchema & schema, UInt64 max_array_size);
MCAPTypedMessageDecoderPtr
createMCAPProtobufTypedMessageDecoder(const MCAPSchema & schema, const MCAPMessageColumns & columns, const FormatSettings & format_settings);
DataTypePtr getMCAPProtobufMessageType(const MCAPSchema & schema);

MCAPMessageDecoderPtr createMCAPJSONMessageDecoder();
MCAPTypedMessageDecoderPtr createMCAPJSONTypedMessageDecoder(const MCAPMessageColumns & columns, const FormatSettings & format_settings);
DataTypePtr getMCAPJSONMessageType(const MCAPSchema & schema);

/// Replaces the bytes that are not valid UTF-8, because the JSON type takes only valid UTF-8.
void writeMCAPJSONString(std::string_view value, WriteBuffer & out);

/// Writes null for a NaN and for an infinity, which JSON does not have.
void writeMCAPJSONFloat(Float32 value, WriteBuffer & out);
void writeMCAPJSONFloat(Float64 value, WriteBuffer & out);

}
