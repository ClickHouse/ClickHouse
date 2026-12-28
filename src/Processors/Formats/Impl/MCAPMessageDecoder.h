#pragma once

#include <Columns/IColumn_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Names.h>
#include <DataTypes/DataTypePtr_fwd.h>
#include <Formats/castColumnToRequestedType.h>
#include <Processors/Formats/Impl/MCAPJSONWriter.h>
#include <Processors/Formats/Impl/MCAPRecords.h>

#include <memory>
#include <optional>

namespace DB
{

struct FormatSettings;

struct MCAPMessageColumn
{
    enum class Kind : UInt8
    {
        /// The field `path` of the messages in the type `type`, or the whole messages if the path is empty. The path has the names
        /// of the fields with dots between them. A field of the elements of an array has the path of the array before its name.
        Field,
        /// The messages as JSON objects, in the type Nullable(String).
        JSON,
        /// The paths of the arrays that `JSON` has as null because of their size, in the type Array(String).
        OmittedPaths,
    };

    Kind kind = Kind::Field;
    String path;
    String name;
    DataTypePtr type;
};

using MCAPMessageColumns = VectorWithMemoryTracking<MCAPMessageColumn>;

class IMCAPMessageDecoder
{
public:
    virtual ~IMCAPMessageDecoder() = default;
    virtual void add(std::string_view data) = 0;
    /// The columns have the messages that were added after the last call.
    virtual Columns takeColumns() = 0;
};

using MCAPMessageDecoderPtr = std::unique_ptr<IMCAPMessageDecoder>;

/// Without `MCAPMessageColumn::Kind::Field` in `columns` each message can be decoded, and the ones that are not supported are NULL.
/// Otherwise the result is null if the encoding is not supported. `format_settings` has to outlive the decoder.
MCAPMessageDecoderPtr createMCAPMessageDecoder(
    const MCAPChannel & channel, const MCAPSchema & schema, const MCAPMessageColumns & columns, const FormatSettings & format_settings);
/// The type of the messages by the schema. It is a named tuple. It is null if the schema does not tell the fields.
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
class MCAPSchemaMessageDecoder : public IMCAPMessageDecoder
{
public:
    void add(std::string_view data) final;
    Columns takeColumns() final;

protected:
    MCAPSchemaMessageDecoder(MCAPMessageColumns columns_, const FormatSettings & format_settings);

    /// Has to be called by the constructor. `type_` is a named tuple. It is null if there are no such fields.
    /// The strings in `binary_fields`, which has their paths, are not text.
    void setType(DataTypePtr type_, const NameSet & binary_fields);

private:
    const MCAPMessageColumns columns;
    bool has_fields = false;
    bool has_json = false;
    RequestedTypeCastSettings cast_settings;

    DataTypePtr type;
    MutableColumnPtr messages;
    size_t num_messages = 0;

    std::optional<MCAPJSONWriter> json_writer;
    MutableColumnPtr json;
    MutableColumnPtr omitted_paths;
    /// The positions in `messages` of the messages that are NULL.
    PaddedPODArray<UInt8> null_map;

    /// A decoder can fill a column that is not of `type`, and then `finishMessages` converts it.
    virtual MutableColumnPtr createMessages();
    /// Returns false if the encoding of the message is not supported.
    virtual bool readMessage(std::string_view data, IColumn & to) = 0;
    [[nodiscard]] virtual ColumnPtr finishMessages(MutableColumnPtr read_messages) const;

    void writeJSON(const ColumnPtr & finished);
    [[nodiscard]] ColumnPtr makeFieldColumn(const MCAPMessageColumn & column, const ColumnPtr & finished) const;
};

/// A schema is input data. It can have a chain of message types, and it can have one type in several fields, so a small schema can have
/// a huge number of fields.
constexpr size_t mcap_max_message_depth = 100;
constexpr size_t mcap_max_message_fields = 10000;

/// The parts of the functions above for each encoding. In the types that they return, all that a message can leave out is Nullable.

/// They return null if the schema has a type that is not supported.
MCAPMessageDecoderPtr
createMCAPROS2MessageDecoder(const MCAPSchema & schema, const MCAPMessageColumns & columns, const FormatSettings & format_settings);
DataTypePtr getMCAPROS2MessageType(const MCAPSchema & schema);

/// They return null if ClickHouse is built without Protobuf.
MCAPMessageDecoderPtr
createMCAPProtobufMessageDecoder(const MCAPSchema & schema, const MCAPMessageColumns & columns, const FormatSettings & format_settings);
DataTypePtr getMCAPProtobufMessageType(const MCAPSchema & schema);

}
