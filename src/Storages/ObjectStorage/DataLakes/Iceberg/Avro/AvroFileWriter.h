#pragma once

#include "config.h"

#if USE_AVRO

#include <Storages/ObjectStorage/DataLakes/Iceberg/Avro/AvroRecord.h>

#include <DataFile.hh>

#include <memory>

namespace DB
{
class WriteBuffer;
}

namespace DB::Iceberg
{

/// An Avro file of records written to a buffer.
class AvroFileWriter
{
public:
    /// The JSON of the schema is also written as the `avro.schema` header as it is, because the compiled schema loses the
    /// Iceberg field ids and element ids, which other readers need to plan a scan.
    AvroFileWriter(WriteBuffer & buf, const String & schema_json);
    AvroFileWriter(WriteBuffer & buf, const avro::ValidSchema & schema_, const std::optional<String> & schema_json);
    ~AvroFileWriter();

    void setHeader(const String & key, const String & value);

    /// A record of the schema of the file.
    [[nodiscard]] avro::GenericDatum makeDatum() const { return avro::GenericDatum(schema); }
    void write(const avro::GenericDatum & datum);
    void close();

private:
    avro::ValidSchema schema;
    std::unique_ptr<avro::DataFileWriter<avro::GenericDatum>> writer;
};

}

#endif
