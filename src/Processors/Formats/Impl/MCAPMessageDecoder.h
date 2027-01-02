#pragma once

#include <Columns/IColumn_fwd.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Names.h>
#include <DataTypes/IDataType_fwd.h>
#include <Formats/castColumnToRequestedType.h>
#include <Processors/Formats/Impl/MCAPMessagesToJSON.h>
#include <Processors/Formats/Impl/MCAPRecords.h>

#include <expected>
#include <memory>

namespace DB
{

struct FormatSettings;

/// A column of the query that has the messages or one of their fields.
struct MCAPMessageColumn
{
    /// The names of the fields with dots between them. It is empty for the whole messages.
    String path;
    String name;
    DataTypePtr type;

    /// Otherwise the column is made from the fields.
    [[nodiscard]] bool isJSON() const;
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
    /// The same for the values of the field if it is a map.
    [[nodiscard]] MCAPFieldPaths getMapValues() const;

    /// Makes the type of a message from its needed fields. ClickHouse reserves the name `null` in a tuple, so a message with such a field
    /// is a tuple without names. Throws an exception if the query needs the names.
    [[nodiscard]] DataTypePtr makeTuple(const DataTypes & types, const Names & names) const;

private:
    using Paths = VectorWithMemoryTracking<String>;

    Paths paths;

    explicit MCAPFieldPaths(Paths paths_) : paths(std::move(paths_)) {}
    void add(const String & path, const DataTypePtr & type);
};

/// Reads the messages of one channel into a column.
class IMCAPMessageReader
{
public:
    virtual ~IMCAPMessageReader() = default;

    /// A tuple with the needed fields in the types of the schema, see `MCAPFieldPaths::makeTuple`, or String if the messages are texts
    /// of JSON. It is null if the schema has none of these fields, and then nothing below is called.
    [[nodiscard]] const DataTypePtr & getType() const { return type; }
    /// The names for the elements of the tuple.
    [[nodiscard]] const MCAPFields & getFields() const { return fields; }

    /// The column can be of another type than `getType` until `finish` converts it.
    virtual MutableColumnPtr createColumn() { return type->createColumn(); }
    /// Appends a message. Returns false if this message is not supported, its value has no meaning then.
    virtual bool read(std::string_view message, IColumn & to) = 0;
    [[nodiscard]] virtual ColumnPtr finish(MutableColumnPtr column) const { return column; }

protected:
    DataTypePtr type;
    MCAPFields fields;
};

/// The error tells why the messages of the channel are not supported.
using MCAPMessageReaderOrError = std::expected<std::unique_ptr<IMCAPMessageReader>, String>;

MCAPMessageReaderOrError createMCAPMessageReader(const MCAPChannel & channel, const MCAPSchema & schema, const MCAPFieldPaths & paths);
MCAPMessageReaderOrError createMCAPROS2MessageReader(const MCAPSchema & schema, const MCAPFieldPaths & paths);
MCAPMessageReaderOrError createMCAPProtobufMessageReader(const MCAPSchema & schema, const MCAPFieldPaths & paths);

/// The type of the `message` column for the messages of a channel, or null if their schema has no fields for a tuple.
DataTypePtr tryGetMCAPMessageType(const MCAPChannel & channel, const MCAPSchema & schema, const FormatSettings & format_settings);

/// Makes `columns` from the messages of one channel. They are the messages in the type JSON, or fields of the messages.
class MCAPMessageDecoder
{
public:
    /// Throws an exception if `columns` are fields and the messages have none. `format_settings` has to outlive the decoder.
    MCAPMessageDecoder(
        const MCAPChannel & channel, const MCAPSchema & schema, MCAPMessageColumns columns_, const FormatSettings & format_settings);

    void add(std::string_view message);
    /// The columns have the messages that were added after the last call.
    Columns takeColumns();

private:
    const MCAPMessageColumns columns;
    const RequestedTypeCastSettings cast_settings;
    const MCAPMessagesToJSON messages_to_json;
    bool has_fields = false;

    /// It is null if the messages are not supported, and then they are NULL.
    std::unique_ptr<IMCAPMessageReader> reader;
    /// The messages of a type with thousands of fields are converted in parts, because each field takes memory in each row.
    size_t max_rows_to_convert = 0;
    MutableColumnPtr messages;
    PaddedPODArray<UInt8> nulls;
    MutableColumns converted;

    void convert();
    [[nodiscard]] ColumnPtr makeJSONColumn(const MCAPMessageColumn & column, const ColumnPtr & values, const ColumnPtr & value_nulls) const;
    [[nodiscard]] ColumnPtr makeFieldColumn(const MCAPMessageColumn & column, const ColumnPtr & values, size_t num_rows) const;
};

/// A schema is input data. A small one can have a long chain of message types, or a huge number of fields if many of them have one type.
constexpr size_t mcap_max_message_depth = 100;
constexpr size_t mcap_max_message_fields = 10000;

}
