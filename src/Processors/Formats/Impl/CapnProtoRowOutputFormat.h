#pragma once

#include <Formats/CapnProtoMessage.h>
#include <Formats/CapnProtoSchema.h>
#include <Formats/CapnProtoSerializer.h>
#include <Formats/FormatSchemaInfo.h>
#include <Processors/Formats/IRowOutputFormat.h>

namespace DB
{

class CapnProtoRowOutputFormat final : public IRowOutputFormat
{
public:
    CapnProtoRowOutputFormat(
        WriteBuffer & out_,
        SharedHeader header_,
        const CapnProtoSchemaInfo & info,
        const FormatSettings & format_settings);

    String getName() const override { return "CapnProtoRowOutputFormat"; }

private:
    void write(const Columns & columns, size_t row_num) override;

    void writeField(const IColumn &, const ISerialization &, size_t) override { }

    CapnProtoSchemaParser schema_parser;
    const CapnProto::StructSchema * schema = nullptr;
    std::unique_ptr<CapnProtoSerializer> serializer;
    /// Every row is a separate message.
    CapnProto::MessageBuilder message;
};

}
