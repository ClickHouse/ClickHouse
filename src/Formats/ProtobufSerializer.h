#pragma once

#include "config.h"

#if USE_PROTOBUF
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/DataTypePtr_fwd.h>
#   include <Columns/IColumn_fwd.h>
#   include <Core/NamesAndTypes.h>
#   include <Formats/ProtobufSchemas.h>


namespace google::protobuf { class Descriptor; }

namespace DB
{
class ProtobufReader;
class ProtobufWriter;
class IDataType;
using DataTypes = VectorWithMemoryTracking<DataTypePtr>;
class WriteBuffer;

/// Utility class, does all the work for serialization in the Protobuf format.
class ProtobufSerializer
{
public:
    virtual ~ProtobufSerializer() = default;

    virtual void setColumns(const ColumnPtr * columns, size_t num_columns) = 0;
    virtual void writeRow(size_t row_num) = 0;
    virtual void finalizeWrite() {}
    virtual void resetState() {}
    /// Throws an error kept for a value that a later occurrence of its field could still replace.
    virtual void throwPendingErrors() {}
    /// Gives the messages of this serializer the flag that a kept error sets.
    virtual void setPendingErrorsFlag(bool * /*flag*/) {}

    virtual void setColumns(const MutableColumnPtr * columns, size_t num_columns) = 0;
    virtual void startReading() {}
    virtual void readRow(size_t row_num) = 0;
    virtual void insertDefaults(size_t row_num) = 0;

    virtual void describeTree(WriteBuffer & out, size_t indent) const = 0;

    static std::unique_ptr<ProtobufSerializer> create(
        const Strings & column_names,
        const DataTypes & data_types,
        VectorWithMemoryTracking<size_t> & missing_column_indices,
        const ProtobufSchemas::DescriptorHolder & descriptor,
        bool with_length_delimiter,
        bool with_envelope,
        bool flatten_google_wrappers,
        bool oneof_presence,
        ProtobufReader & reader);

    static std::unique_ptr<ProtobufSerializer> create(
        const Strings & column_names,
        const DataTypes & data_types,
        const ProtobufSchemas::DescriptorHolder & descriptor,
        bool with_length_delimiter,
        bool with_envelope,
        bool defaults_for_nullable_google_wrappers,
        ProtobufWriter & writer);
};

NamesAndTypesList
protobufSchemaToCHSchema(const google::protobuf::Descriptor * message_descriptor, bool skip_unsupported_fields, bool oneof_presence);
}
#endif
