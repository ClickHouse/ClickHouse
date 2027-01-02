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

/// The column `message` or one of its fields.
struct MCAPMessageColumn
{
    /// Such as `a.b.c`, empty for the whole message.
    String path;
    String name;
    DataTypePtr type;
    /// Only for `JSON`: the paths that the query reads, empty for all.
    NameSet json_paths;

    [[nodiscard]] bool isJSON() const;
};

using MCAPMessageColumns = VectorWithMemoryTracking<MCAPMessageColumn>;

class MCAPFieldPaths
{
public:
    explicit MCAPFieldPaths(const MCAPMessageColumns & columns);
    static MCAPFieldPaths all() { return MCAPFieldPaths(Paths{""}); }

    [[nodiscard]] bool empty() const { return paths.empty(); }
    /// The query does not choose the types of the fields. In `JSON` it never does: a value must not depend on the other paths read.
    [[nodiscard]] bool areTypesFromSchema() const;
    [[nodiscard]] MCAPFieldPaths get(std::string_view field) const;
    [[nodiscard]] MCAPFieldPaths getMapValues() const;

    /// A tuple cannot have a field `null`, so a message with it is a tuple without names. Throws if the query needs the names.
    [[nodiscard]] DataTypePtr makeTuple(const DataTypes & types, const Names & names) const;

private:
    using Paths = VectorWithMemoryTracking<String>;

    Paths paths;
    bool is_json = false;

    explicit MCAPFieldPaths(Paths paths_, bool is_json_ = false) : paths(std::move(paths_)), is_json(is_json_) {}
    void add(const String & path, const DataTypePtr & type);
};

/// Reads the messages of one channel into a column.
class IMCAPMessageReader
{
public:
    virtual ~IMCAPMessageReader() = default;

    /// A tuple of the needed fields, or String for JSON texts. Null if the schema has none of them, then nothing below is called.
    [[nodiscard]] const DataTypePtr & getType() const { return type; }
    /// The names of the tuple elements, see `makeTuple`.
    [[nodiscard]] const MCAPFields & getFields() const { return fields; }

    /// Can have another type than `getType` until `finish`.
    virtual MutableColumnPtr createColumn() { return type->createColumn(); }
    /// Returns false if this message is not supported.
    virtual bool read(std::string_view message, IColumn & to) = 0;
    [[nodiscard]] virtual ColumnPtr finish(MutableColumnPtr column) const { return column; }

protected:
    DataTypePtr type;
    MCAPFields fields;
};

using MCAPMessageReaderOrError = std::expected<std::unique_ptr<IMCAPMessageReader>, String>;

MCAPMessageReaderOrError createMCAPMessageReader(const MCAPChannel & channel, const MCAPSchema & schema, const MCAPFieldPaths & paths);
MCAPMessageReaderOrError createMCAPROS2MessageReader(const MCAPSchema & schema, const MCAPFieldPaths & paths);
MCAPMessageReaderOrError createMCAPProtobufMessageReader(const MCAPSchema & schema, const MCAPFieldPaths & paths);

/// Null if the messages can only be `JSON`.
DataTypePtr tryGetMCAPMessageType(const MCAPChannel & channel, const MCAPSchema & schema, const FormatSettings & format_settings);

/// Decodes the messages of one channel, either to `JSON` or to typed fields.
class MCAPMessageDecoder
{
public:
    /// Throws if `columns` are fields and the messages have none. `format_settings` has to outlive the decoder.
    MCAPMessageDecoder(
        const MCAPChannel & channel, const MCAPSchema & schema, MCAPMessageColumns columns_, const FormatSettings & format_settings);

    void add(std::string_view message);
    /// The messages since the last call.
    Columns takeColumns();

private:
    const MCAPMessageColumns columns;
    const RequestedTypeCastSettings cast_settings;
    const MCAPMessagesToJSON messages_to_json;
    bool has_fields = false;

    /// Null if the messages are not supported and have to be NULL.
    std::unique_ptr<IMCAPMessageReader> reader;
    /// A type can have thousands of fields, and each takes memory in every row.
    size_t max_rows_to_convert = 0;
    MutableColumnPtr messages;
    PaddedPODArray<UInt8> nulls;
    MutableColumns converted;

    void convert();
    [[nodiscard]] ColumnPtr makeJSONColumn(const MCAPMessageColumn & column, const ColumnPtr & values, const ColumnPtr & value_nulls) const;
    [[nodiscard]] ColumnPtr makeFieldColumn(const MCAPMessageColumn & column, const ColumnPtr & values, size_t num_rows) const;
};

/// A small schema can describe a huge type.
constexpr size_t mcap_max_message_depth = 100;
constexpr size_t mcap_max_message_fields = 10000;

}
