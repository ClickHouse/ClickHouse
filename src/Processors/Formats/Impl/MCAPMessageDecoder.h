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

/// Reads messages into a column by the schema of their channel.
class IMCAPMessageReader
{
public:
    virtual ~IMCAPMessageReader() = default;

    /// A named tuple of the needed fields that the schema has, in the types that follow from the schema. All that a message can leave
    /// out is Nullable. It is null if there are no such fields, and then nothing below is called.
    [[nodiscard]] const DataTypePtr & getType() const { return type; }
    /// The paths of the strings that are not text.
    [[nodiscard]] const NameSet & getBinaryFields() const { return binary_fields; }

    /// The column can be of another type than `getType` until `finish` converts it.
    virtual MutableColumnPtr createColumn() { return type->createColumn(); }
    /// Returns false if the encoding of the message is not supported.
    virtual bool read(std::string_view message, IColumn & to) = 0;
    [[nodiscard]] virtual ColumnPtr finish(MutableColumnPtr column) const { return column; }

protected:
    DataTypePtr type;
    NameSet binary_fields;
};

using MCAPMessageReaderPtr = std::unique_ptr<IMCAPMessageReader>;

/// They return null if the encoding or the schema is not supported.
MCAPMessageReaderPtr createMCAPMessageReader(const MCAPChannel & channel, const MCAPSchema & schema, const MCAPFieldPaths & paths);
MCAPMessageReaderPtr createMCAPROS2MessageReader(const MCAPSchema & schema, const MCAPFieldPaths & paths);
MCAPMessageReaderPtr createMCAPProtobufMessageReader(const MCAPSchema & schema, const MCAPFieldPaths & paths);

/// The type of the `message` column for the messages of a channel. It is null if their schema does not tell the fields.
DataTypePtr getMCAPMessageType(const MCAPChannel & channel, const MCAPSchema & schema, const FormatSettings & format_settings);

/// Makes `columns` from the messages of one channel. A field that a message does not have is NULL or the default value.
class MCAPMessageDecoder
{
public:
    /// Throws if `columns` has fields and the encoding is not supported. `format_settings` has to outlive the decoder.
    MCAPMessageDecoder(
        const MCAPChannel & channel, const MCAPSchema & schema, MCAPMessageColumns columns_, const FormatSettings & format_settings);

    void add(std::string_view message);
    /// The columns have the messages that were added after the last call.
    Columns takeColumns();

private:
    const MCAPMessageColumns columns;
    bool has_fields = false;
    bool has_json = false;
    RequestedTypeCastSettings cast_settings;

    /// Null if the messages are JSON or are not supported.
    MCAPMessageReaderPtr reader;
    const bool is_json_text;
    MutableColumnPtr messages;
    size_t num_messages = 0;

    std::optional<MCAPJSONWriter> json_writer;
    MutableColumnPtr json;
    MutableColumnPtr omitted_paths;
    /// The positions in `messages` of the messages that are NULL.
    PaddedPODArray<UInt8> null_map;

    void addText(std::string_view message);
    void writeJSON(const ColumnPtr & finished);
    [[nodiscard]] ColumnPtr makeFieldColumn(const MCAPMessageColumn & column, const ColumnPtr & finished) const;
};

/// A schema is input data. It can have a chain of message types, and it can have one type in several fields, so a small schema can have
/// a huge number of fields.
constexpr size_t mcap_max_message_depth = 100;
constexpr size_t mcap_max_message_fields = 10000;

}
