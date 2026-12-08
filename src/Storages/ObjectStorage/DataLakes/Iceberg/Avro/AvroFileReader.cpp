#include <Storages/ObjectStorage/DataLakes/Iceberg/Avro/AvroFileReader.h>

#if USE_AVRO

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/ReadBufferFromFileBase.h>
#include <Processors/Formats/Impl/AvroRowInputFormat.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>

#include <Generic.hh>

namespace DB::ErrorCodes
{
extern const int ICEBERG_SPECIFICATION_VIOLATION;
}

namespace DB::Iceberg
{

AvroFileReader::AvroFileReader(String path_, const ObjectStoragePtr & object_storage, const ContextPtr & context)
    : path(std::move(path_))
{
    RelativePathWithMetadata object(path);
    buffer = createReadBuffer(object, object_storage, context, getLogger("AvroFileReader"));
    auto reader_base
        = std::make_unique<avro::DataFileReaderBase>(std::make_unique<AvroInputStreamReadBufferAdapter>(*buffer), MAX_AVRO_SCHEMA_DEPTH);
    header = reader_base->metadata();
    reader = std::make_unique<avro::DataFileReader<avro::GenericDatum>>(std::move(reader_base));
    schema = reader->dataSchema();
    if (schema.root()->type() != avro::AVRO_RECORD)
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Entries of Avro file {} have type {}, but records are required",
            path,
            avro::toString(schema.root()->type()));
    datum = avro::GenericDatum(schema);
}

AvroFileReader::~AvroFileReader() = default;

std::optional<String> AvroFileReader::getHeaderValue(const String & key) const
{
    const auto it = header.find(key);
    if (it == header.end())
        return std::nullopt;
    return String(it->second.begin(), it->second.end());
}

bool AvroFileReader::next()
{
    return reader->read(datum);
}

}

#endif
