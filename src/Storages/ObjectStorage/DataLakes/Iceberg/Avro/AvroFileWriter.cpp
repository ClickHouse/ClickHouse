#include <Storages/ObjectStorage/DataLakes/Iceberg/Avro/AvroFileWriter.h>

#if USE_AVRO

#include <Processors/Formats/Impl/AvroRowOutputFormat.h>
#include <Common/Exception.h>

#include <Compiler.hh>
#include <Generic.hh>

namespace DB::ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace DB::Iceberg
{

AvroFileWriter::AvroFileWriter(WriteBuffer & buf, const String & schema_json)
    : AvroFileWriter(buf, avro::compileJsonSchemaFromString(schema_json), schema_json) // NOLINT
{
}

AvroFileWriter::AvroFileWriter(WriteBuffer & buf, const avro::ValidSchema & schema_, const std::optional<String> & schema_json)
    : schema(schema_)
{
    if (schema.root()->type() != avro::AVRO_RECORD)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Entries of an Avro file must be records, but have type {}", avro::toString(schema.root()->type()));
    writer = std::make_unique<avro::DataFileWriter<avro::GenericDatum>>(std::make_unique<OutputStreamWriteBufferAdapter>(buf), schema);
    if (schema_json)
        writer->setMetadata("avro.schema", *schema_json);
}

AvroFileWriter::~AvroFileWriter() = default;

void AvroFileWriter::setHeader(const String & key, const String & value)
{
    writer->setMetadata(key, value);
}

void AvroFileWriter::write(const avro::GenericDatum & datum)
{
    writer->write(datum);
}

void AvroFileWriter::close()
{
    writer->close();
}

}

#endif
