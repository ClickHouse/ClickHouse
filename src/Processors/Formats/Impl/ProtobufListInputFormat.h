#pragma once

#include "config.h"

#if USE_PROTOBUF
#include <Common/VectorWithMemoryTracking.h>
#    include <Formats/FormatSchemaInfo.h>
#    include <Processors/Formats/IRowInputFormat.h>
#    include <Processors/Formats/ISchemaReader.h>
#    include <Formats/ProtobufSchemas.h>

namespace DB
{
class Block;
class ProtobufReader;
class ProtobufSerializer;
class ReadBuffer;

/** Stream designed to deserialize data from the google protobuf format.
  * One nested Protobuf message is parsed as one row of data.
  *
  * Parsing of the protobuf format requires the 'format_schema' setting to be set, e.g.
  * INSERT INTO table FORMAT Protobuf SETTINGS format_schema = 'schema:Message'
  * where schema is the name of "schema.proto" file specifying protobuf schema.
  */
class ProtobufListInputFormat final : public IRowInputFormat
{
public:
    ProtobufListInputFormat(
        ReadBuffer & in_,
        SharedHeader header_,
        const Params & params_,
        const ProtobufSchemaInfo & schema_info_,
        bool flatten_google_wrappers_,
        Int64 input_datetime64_scale_,
        const String & google_protos_path);

    String getName() const override { return "ProtobufListInputFormat"; }

    void setReadBuffer(ReadBuffer & in_) override;
    void resetParser() override;

private:
    bool readRow(MutableColumns & columns, RowReadExtension & row_read_extension) override;

    bool supportsCountRows() const override { return true; }
    size_t countRows(size_t max_block_size) override;

    std::unique_ptr<ProtobufReader> reader;
    VectorWithMemoryTracking<size_t> missing_column_indices;
    ProtobufSchemas::DescriptorHolder descriptor_holder;
    std::unique_ptr<ProtobufSerializer> serializer;
};

class ProtobufListSchemaReader final : public IExternalSchemaReader
{
public:
    explicit ProtobufListSchemaReader(const FormatSettings & format_settings);

    NamesAndTypesList readSchema() override;

private:
    const FormatSchemaInfo schema_info;
    bool skip_unsupported_fields;
    bool oneof_presence;
    const String google_protos_path;
};

}

#endif
