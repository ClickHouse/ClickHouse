#pragma once

#include "config.h"

#if USE_AVRO

#include <base/types.h>

#include <GenericDatum.hh>

#include <optional>
#include <type_traits>
#include <vector>

namespace DB::Iceberg
{

/// The Avro type of the C++ type `T` of a field value.
template <typename T>
constexpr avro::Type avroTypeOf()
{
    if constexpr (std::is_same_v<T, bool>)
        return avro::AVRO_BOOL;
    else if constexpr (std::is_same_v<T, Int32>)
        return avro::AVRO_INT;
    else if constexpr (std::is_same_v<T, Int64>)
        return avro::AVRO_LONG;
    else if constexpr (std::is_same_v<T, String>)
        return avro::AVRO_STRING;
    else if constexpr (std::is_same_v<T, std::vector<uint8_t>>)
        return avro::AVRO_BYTES;
    else if constexpr (std::is_same_v<T, avro::GenericRecord>)
        return avro::AVRO_RECORD;
    else if constexpr (std::is_same_v<T, avro::GenericArray>)
        return avro::AVRO_ARRAY;
    else if constexpr (std::is_same_v<T, avro::GenericMap>)
        return avro::AVRO_MAP;
    else
        static_assert(sizeof(T) == 0, "Unsupported type of an Avro field");
}

[[noreturn]] void throwNoAvroField(const String & file, const String & name, avro::Type type);
[[noreturn]] void throwWrongAvroFieldType(const String & file, const String & name, avro::Type actual, avro::Type expected);
/// Selects the branch of type `type` of the union field `name` of `record`.
void selectAvroUnionBranch(avro::GenericRecord & record, const String & name, avro::Type type, const String & file);

/// A record of the Avro file `file`, whose fields are accessed by name. A field of type `T` may be an optional one, a
/// `["null", T]` union. A missing field or a field of another type throws `ICEBERG_SPECIFICATION_VIOLATION`.
template <typename Record>
class BasicAvroRecord
{
    static constexpr bool is_mutable = !std::is_const_v<Record>;

public:
    BasicAvroRecord(Record & record_, String file_)
        : record(record_)
        , file(std::move(file_))
    {
    }

    [[nodiscard]] bool hasField(const String & name) const { return record.hasField(name); }
    /// Missing or null.
    [[nodiscard]] bool isNull(const String & name) const { return !record.hasField(name) || record.field(name).type() == avro::AVRO_NULL; }

    template <typename T>
    [[nodiscard]] auto & get(const String & name) const
    {
        return getDatum(name, avroTypeOf<T>()).template value<T>();
    }

    /// Unset if the field is missing or null.
    template <typename T>
    [[nodiscard]] std::optional<T> getOptional(const String & name) const
    {
        if (isNull(name))
            return std::nullopt;
        const auto & datum = record.field(name);
        if (datum.type() != avroTypeOf<T>())
            throwWrongAvroFieldType(file, name, datum.type(), avroTypeOf<T>());
        return datum.template value<T>();
    }

    /// The field, which must have the Avro type `type`.
    [[nodiscard]] auto & getDatum(const String & name, avro::Type type) const
    {
        if (!record.hasField(name) || record.field(name).type() != type)
            throwNoAvroField(file, name, type);
        return record.field(name);
    }

    [[nodiscard]] BasicAvroRecord getRecord(const String & name) const
    {
        return BasicAvroRecord(get<avro::GenericRecord>(name), file);
    }

    /// The value of the field, of the type `T` branch if the field is optional.
    template <typename T>
    requires is_mutable
    [[nodiscard]] T & emplace(const String & name) const
    {
        constexpr auto type = avroTypeOf<T>();
        if (!record.hasField(name))
            throwNoAvroField(file, name, type);
        auto & datum = record.field(name);
        if (datum.isUnion())
            selectAvroUnionBranch(record, name, type, file);
        else if (datum.type() != type)
            throwWrongAvroFieldType(file, name, datum.type(), type);
        return datum.template value<T>();
    }

    template <typename T>
    requires is_mutable
    void set(const String & name, const T & value) const
    {
        emplace<T>(name) = value;
    }

    template <typename T>
    requires is_mutable
    void set(const String & name, const std::optional<T> & value) const
    {
        if (value)
            set(name, *value);
        else
            setNull(name);
    }

    void setNull(const String & name) const
    requires is_mutable
    {
        if (!record.hasField(name))
            throwNoAvroField(file, name, avro::AVRO_NULL);
        selectAvroUnionBranch(record, name, avro::AVRO_NULL, file);
    }

    [[nodiscard]] Record & getRaw() const { return record; }
    [[nodiscard]] const String & getFile() const { return file; }

private:
    Record & record;
    String file;
};

using AvroRecord = BasicAvroRecord<avro::GenericRecord>;
using ConstAvroRecord = BasicAvroRecord<const avro::GenericRecord>;

}

#endif
