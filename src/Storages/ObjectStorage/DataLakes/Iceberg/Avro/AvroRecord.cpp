#include <Storages/ObjectStorage/DataLakes/Iceberg/Avro/AvroRecord.h>

#if USE_AVRO

#include <Common/Exception.h>

namespace DB::ErrorCodes
{
extern const int ICEBERG_SPECIFICATION_VIOLATION;
}

namespace DB::Iceberg
{

void throwNoAvroField(const String & file, const String & name, avro::Type type)
{
    throw Exception(
        ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "Avro file {} has no field '{}' of type {}", file, name, avro::toString(type));
}

void throwWrongAvroFieldType(const String & file, const String & name, avro::Type actual, avro::Type expected)
{
    throw Exception(
        ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
        "Field '{}' of Avro file {} has type {}, but {} is required",
        name,
        file,
        avro::toString(actual),
        avro::toString(expected));
}

void selectAvroUnionBranch(avro::GenericRecord & record, const String & name, avro::Type type, const String & file)
{
    auto & datum = record.field(name);
    if (!datum.isUnion())
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "Field '{}' of Avro file {} is not optional, so it cannot be {}", name, file,
            avro::toString(type));

    const auto & union_schema = record.schema()->leafAt(static_cast<int>(record.fieldIndex(name)));
    for (size_t branch = 0; branch < union_schema->leaves(); ++branch)
    {
        if (union_schema->leafAt(static_cast<int>(branch))->type() == type)
        {
            datum.selectBranch(branch);
            return;
        }
    }
    throw Exception(
        ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "Field '{}' of Avro file {} cannot hold a value of type {}", name, file,
        avro::toString(type));
}

}

#endif
