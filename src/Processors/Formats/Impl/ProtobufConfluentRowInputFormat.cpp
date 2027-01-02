#include "config.h"

#if USE_PROTOBUF

#include <Columns/IColumn.h>
#include <Common/AllocatorWithMemoryTracking.h>
#include <Common/CacheBase.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <Core/Block.h>
#include <Formats/FormatFactory.h>
#include <Formats/ProtobufReader.h>
#include <Formats/ProtobufSchemaRegistry.h>
#include <Formats/ProtobufSerializer.h>
#include <IO/ReadHelpers.h>
#include <Processors/Formats/IRowInputFormat.h>
#include <boost/container/small_vector.hpp>

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int UNKNOWN_PROTOBUF_FORMAT;
}

namespace
{
constexpr size_t max_message_depth = 64;
using MessageIndexes = boost::container::small_vector<size_t, 4, AllocatorWithMemoryTracking<size_t>>;

/// Confluent encodes both the array length and its elements as nonnegative zigzag varints.
UInt32 readMessageIndex(ReadBuffer & in)
{
    UInt32 value = 0;
    for (unsigned shift = 0; shift <= 28; shift += 7)
    {
        char octet = 0;
        in.readStrict(octet);
        auto byte = static_cast<UInt8>(octet);
        if (shift == 28 && byte > 0x0f)
            break;
        value |= static_cast<UInt32>(byte & 0x7f) << shift;
        if (!(byte & 0x80))
        {
            if (!(value & 1))
                return value >> 1;
            break;
        }
    }
    throw Exception(ErrorCodes::UNKNOWN_PROTOBUF_FORMAT, "Invalid message index in Confluent Protobuf record");
}

struct MessageKey
{
    UInt32 id = 0;
    MessageIndexes indexes;

    bool operator==(const MessageKey &) const = default;

    struct Hash
    {
        size_t operator()(const MessageKey & key) const
        {
            SipHash hash;
            hash.update(key.id);
            for (size_t index : key.indexes)
                hash.update(index);
            return hash.get64();
        }
    };
};

MessageKey readMessageKey(ReadBuffer & in)
{
    char magic_byte = 0;
    in.readStrict(magic_byte);
    if (magic_byte != 0)
        throw Exception(ErrorCodes::UNKNOWN_PROTOBUF_FORMAT, "Unsupported magic byte in Confluent Protobuf record");

    MessageKey key;
    readBinaryBigEndian(key.id, in);
    auto count = readMessageIndex(in);
    if (count == 0)
        key.indexes.push_back(0);
    else
    {
        if (count > max_message_depth)
            throw Exception(ErrorCodes::UNKNOWN_PROTOBUF_FORMAT, "Too many nested message indexes in Confluent Protobuf record");
        key.indexes.reserve(count);
        for (size_t i = 0; i < count; ++i)
            key.indexes.push_back(readMessageIndex(in));
    }
    return key;
}

/// Each input buffer is one Confluent record, for example one value from Kafka.
class ProtobufConfluentRowInputFormat final : public IRowInputFormat
{
public:
    ProtobufConfluentRowInputFormat(ReadBuffer & buf, SharedHeader header, const Params & params, const FormatSettings & settings)
        : IRowInputFormat(std::move(header), buf, params)
        , registry_url(settings.protobuf.schema_registry_url)
        , registry_timeouts(settings.protobuf.schema_registry_timeouts)
        , flatten_google_wrappers(settings.protobuf.input_flatten_google_wrappers)
        , oneof_presence(settings.protobuf.oneof_presence)
        , reader(buf)
    {
        if (registry_url.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "`ProtobufConfluent` requires `format_protobuf_schema_registry_url`");
    }

    String getName() const override { return "ProtobufConfluentRowInputFormat"; }

    void setReadBuffer(ReadBuffer & buf) override
    {
        reader.setReadBuffer(buf);
        reader.resetState();
        IRowInputFormat::setReadBuffer(buf);
    }

private:
    struct Decoder
    {
        explicit Decoder(ProtobufSchemas::DescriptorHolder descriptor_) : descriptor(std::move(descriptor_)) {}

        /// The importer must outlive the serializer's references into the descriptor.
        ProtobufSchemas::DescriptorHolder descriptor;
        VectorWithMemoryTracking<size_t> missing_columns;
        std::unique_ptr<ProtobufSerializer> serializer;
    };

    bool readRow(MutableColumns & columns, RowReadExtension & extension) override
    {
        if (in->eof())
            return false;

        const auto key = readMessageKey(*in);
        auto decoder = decoders.getOrSet(key, [&]
        {
            const auto schema = getProtobufSchemaFromRegistry(registry_url, key.id, registry_timeouts);
            auto result = std::make_shared<Decoder>(schema.messageByIndexes({key.indexes.data(), key.indexes.size()}));
            result->serializer = ProtobufSerializer::create(
                getPort().getHeader().getNames(),
                getPort().getHeader().getDataTypes(),
                result->missing_columns,
                result->descriptor,
                /*with_length_delimiter=*/ false,
                /*with_envelope=*/ false,
                flatten_google_wrappers,
                oneof_presence,
                reader);
            return result;
        }).first;

        decoder->serializer->setColumns(columns.data(), columns.size());
        decoder->serializer->readRow(columns.empty() ? 0 : columns[0]->size());
        extension.read_columns.assign(columns.size(), true);
        for (size_t index : decoder->missing_columns)
            extension.read_columns[index] = false;
        return true;
    }

    const String registry_url;
    const FormatSettings::SchemaRegistryTimeouts registry_timeouts;
    const bool flatten_google_wrappers;
    const bool oneof_presence;
    ProtobufReader reader;
    CacheBase<MessageKey, Decoder, MessageKey::Hash> decoders{"LRU", CurrentMetrics::end(), CurrentMetrics::end(), 32, 0, 0.5};
};
}

void registerInputFormatProtobufConfluent(FormatFactory & factory);
void registerInputFormatProtobufConfluent(FormatFactory & factory)
{
    factory.registerInputFormat(
        "ProtobufConfluent",
        [](ReadBuffer & buf, const Block & sample, IRowInputFormat::Params params, const FormatSettings & settings)
        {
            return std::make_shared<ProtobufConfluentRowInputFormat>(buf, std::make_shared<const Block>(sample), params, settings);
        },
        /*supports_reset_parser=*/ true);
    factory.setDocumentation("ProtobufConfluent", Documentation{.description = R"DOCS_MD(
| Input | Output | Alias |
|-------|--------|-------|
| ✔     | ✗      |       |

## Description {#description}

`ProtobufConfluent` reads records written with Confluent's Protobuf schema ID prefix. Each Kafka record contains one message. ClickHouse uses the schema ID and message indexes in the record to select the message type, and fetches the schema and its registered references from a Confluent-compatible Schema Registry that supports `format=serialized`. Configure the destination table's columns explicitly.

## Example usage {#example-usage}

```sql
CREATE TABLE events (id UInt64, name String)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'events',
         kafka_group_name = 'clickhouse_events',
         kafka_format = 'ProtobufConfluent',
         format_protobuf_schema_registry_url = 'http://schema-registry:8081';
```

## Format settings {#format-settings}

Set `format_protobuf_schema_registry_url` to the registry URL. For HTTP Basic authentication, include URL-encoded credentials in the URL's userinfo. Set `format_protobuf_schema_registry_connection_timeout`, `format_protobuf_schema_registry_send_timeout` and `format_protobuf_schema_registry_receive_timeout` in seconds for registry requests. Each defaults to one second.

Only the Google well-known types shipped with libprotobuf, such as `google/protobuf/wrappers.proto`, can be resolved without registry references. Register other imports as references, including `google/type/date.proto` and `confluent/type/decimal.proto` when used.
)DOCS_MD"});
}

}

#else

namespace DB
{
class FormatFactory;
void registerInputFormatProtobufConfluent(FormatFactory &);
void registerInputFormatProtobufConfluent(FormatFactory &) {}
}

#endif
