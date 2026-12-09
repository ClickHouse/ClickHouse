#pragma once

#include "config.h"

#if USE_AVRO

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Avro/AvroRecord.h>

#include <DataFile.hh>

#include <map>
#include <memory>
#include <optional>

namespace DB
{
class ReadBufferFromFileBase;
}

namespace DB::Iceberg
{

/// An Avro file of records in the object storage, read one record at a time.
class AvroFileReader
{
public:
    /// `path` is the path in the object storage.
    AvroFileReader(String path_, const ObjectStoragePtr & object_storage, const ContextPtr & context);
    ~AvroFileReader();

    [[nodiscard]] const String & getPath() const { return path; }
    [[nodiscard]] const avro::ValidSchema & getSchema() const { return schema; }
    [[nodiscard]] const std::map<std::string, std::vector<uint8_t>> & getHeader() const { return header; }
    [[nodiscard]] std::optional<String> getHeaderValue(const String & key) const;

    /// Reads the next record, which is valid until the next call; false at the end of the file.
    [[nodiscard]] bool next();
    [[nodiscard]] AvroRecord getRecord() { return AvroRecord(datum.value<avro::GenericRecord>(), path); }
    [[nodiscard]] const avro::GenericDatum & getDatum() const { return datum; }

private:
    String path;
    std::unique_ptr<ReadBufferFromFileBase> buffer;
    std::unique_ptr<avro::DataFileReader<avro::GenericDatum>> reader;
    avro::ValidSchema schema;
    std::map<std::string, std::vector<uint8_t>> header;
    avro::GenericDatum datum;
};

}

#endif
