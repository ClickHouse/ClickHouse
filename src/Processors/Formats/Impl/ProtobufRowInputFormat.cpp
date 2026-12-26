#include <Processors/Formats/Impl/ProtobufRowInputFormat.h>

#if USE_PROTOBUF
#   include <Columns/IColumn.h>
#   include <Core/Block.h>
#   include <Formats/FormatFactory.h>
#   include <Formats/ProtobufReader.h>
#   include <Formats/ProtobufSchemaRegistry.h>
#   include <Common/Exception.h>
#   include <Common/SipHash.h>
#   include <charconv>
#   include <Formats/ProtobufSchemas.h>
#   include <Formats/ProtobufSerializer.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{
ProtobufSchemas::DescriptorHolder getRegistryMessage(const FormatSettings & settings)
{
    const auto & schema = settings.schema.format_schema;
    const auto & registry_url = settings.protobuf.schema_registry_url;
    const auto & message_name = settings.schema.format_schema_message_name;
    UInt32 schema_id = 0;
    auto [end, error] = std::from_chars(schema.data(), schema.data() + schema.size(), schema_id);
    if (error != std::errc{} || end != schema.data() + schema.size())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`format_schema` must be a numeric schema ID for `format_schema_source = 'schema_registry'`");
    if (registry_url.empty() || message_name.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Registry schemas require `format_protobuf_schema_registry_url` and `format_schema_message_name`");
    return getProtobufSchemaFromRegistry(registry_url, schema_id, settings.protobuf.schema_registry_timeouts).messageByName(message_name);
}
}

ProtobufRowInputFormat::ProtobufRowInputFormat(
    ReadBuffer & in_,
    SharedHeader header_,
    const Params & params_,
    const ProtobufSchemaInfo & schema_info_,
    bool with_length_delimiter_,
    bool flatten_google_wrappers_,
    bool oneof_presence_,
    const String & google_protos_path)
    : ProtobufRowInputFormat(
          in_,
          std::move(header_),
          params_,
          ProtobufSchemas::instance().getMessageTypeForFormatSchema(
              schema_info_.getSchemaInfo(), ProtobufSchemas::WithEnvelope::No, google_protos_path),
          with_length_delimiter_,
          flatten_google_wrappers_,
          oneof_presence_)
{
}

ProtobufRowInputFormat::ProtobufRowInputFormat(
    ReadBuffer & in_,
    SharedHeader header_,
    const Params & params_,
    ProtobufSchemas::DescriptorHolder descriptor_,
    bool with_length_delimiter_,
    bool flatten_google_wrappers_,
    bool oneof_presence_)
    : IRowInputFormat(std::move(header_), in_, params_)
    , descriptor(std::move(descriptor_))
    , with_length_delimiter(with_length_delimiter_)
    , flatten_google_wrappers(flatten_google_wrappers_)
    , oneof_presence(oneof_presence_)
{
}

void ProtobufRowInputFormat::createReaderAndSerializer()
{
    reader = std::make_unique<ProtobufReader>(*in);
    serializer = ProtobufSerializer::create(
        getPort().getHeader().getNames(),
        getPort().getHeader().getDataTypes(),
        missing_column_indices,
        descriptor,
        with_length_delimiter,
        /* with_envelope = */ false,
        flatten_google_wrappers,
        oneof_presence,
        *reader);
}

void ProtobufRowInputFormat::destroyReaderAndSerializer()
{
    serializer = nullptr;
    reader = nullptr;
}

bool ProtobufRowInputFormat::readRow(MutableColumns & columns, RowReadExtension & row_read_extension)
try
{
    bool serializer_recreated = false;
    if (!reader)
    {
        createReaderAndSerializer();
        serializer_recreated = true;
    }

    if (reader->eof())
        return false;

    /// Point the serializer at the current columns before reading. Besides the start
    /// of a block (row_num == 0), this is also needed mid-block when error recovery
    /// recreated the serializer with a valid row already buffered (row_num > 0) —
    /// otherwise readRow dereferences its null column.
    size_t row_num = columns.empty() ? 0 : columns[0]->size();
    if (!row_num || serializer_recreated)
        serializer->setColumns(columns.data(), columns.size());

    serializer->readRow(row_num);

    row_read_extension.read_columns.clear();
    row_read_extension.read_columns.resize(columns.size(), true);
    for (size_t column_idx : missing_column_indices)
        row_read_extension.read_columns[column_idx] = false;
    return true;
}
catch (...)
{
    /// Unlike text formats that rely on syncAfterError to scan for a row delimiter,
    /// Protobuf knows the message boundary from the length prefix. We can resync
    /// here directly via endMessage(true), which skips any unread bytes in the
    /// current message. This keeps the logic self-contained in readRow and leaves
    /// syncAfterError as a no-op.
    /// A failed read cancels the buffer (ReadBuffer::next), and a canceled buffer cannot be read to the end of the message.
    if (reader && !getReadBuffer().isCanceled())
    {
        try
        {
            /// Skip remaining bytes in the current message to position ReadBuffer
            /// at the next message boundary. Without this, if a parse error occurs
            /// mid-message (e.g. invalid date string in field 1 while field 2 follows),
            /// the ReadBuffer stays inside the bad message and the next readRow would
            /// misinterpret the remaining bytes as a new message's length prefix.
            reader->endMessage(true);
        }
        catch (...)
        {
            /// endMessage fails when the stream is truncated (message length prefix
            /// claims more bytes than exist). The stream is unrecoverable — rethrow
            /// so IRowInputFormat fails the query instead of silently skipping.
            destroyReaderAndSerializer();
            throw;
        }
    }
    /// Resync succeeded — destroy and rethrow the original parse error.
    /// IRowInputFormat will skip this row and call readRow again, which
    /// recreates reader and serializer at the correct stream position.
    destroyReaderAndSerializer();
    throw;
}

void ProtobufRowInputFormat::setReadBuffer(ReadBuffer & in_)
{
    if (reader)
        reader->setReadBuffer(in_);
    IRowInputFormat::setReadBuffer(in_);
}

bool ProtobufRowInputFormat::allowSyncAfterError() const
{
    /// ProtobufSingle (with_length_delimiter = false) has one message per input —
    /// there's no next row boundary to skip to after a field-level parse error.
    return with_length_delimiter;
}

void ProtobufRowInputFormat::syncAfterError()
{
    /// endMessage was already called in readRow's catch block before destroying
    /// the reader. Nothing left to do here.
}

size_t ProtobufRowInputFormat::countRows(size_t max_block_size)
try
{
    if (!reader)
        createReaderAndSerializer();

    size_t num_rows = 0;
    while (!reader->eof() && num_rows < max_block_size)
    {
        reader->startMessage(with_length_delimiter);
        reader->endMessage(false);
        ++num_rows;
    }

    return num_rows;
}
catch (...)
{
    destroyReaderAndSerializer();
    throw;
}

void registerInputFormatProtobuf(FormatFactory & factory);
void registerInputFormatProtobuf(FormatFactory & factory)
{
    for (bool with_length_delimiter : {false, true})
    {
        factory.registerInputFormat(
            with_length_delimiter ? "Protobuf" : "ProtobufSingle",
            [with_length_delimiter](ReadBuffer & buf, const Block & sample, IRowInputFormat::Params params, const FormatSettings & settings)
            {
                auto descriptor = settings.schema.format_schema_source == FormatSettings::FORMAT_SCHEMA_SOURCE_REGISTRY
                    ? getRegistryMessage(settings)
                    : ProtobufSchemas::instance().getMessageTypeForFormatSchema(
                        ProtobufSchemaInfo(settings, "Protobuf", sample, settings.protobuf.use_autogenerated_schema).getSchemaInfo(),
                        ProtobufSchemas::WithEnvelope::No,
                        settings.protobuf.google_protos_path);
                return std::make_shared<ProtobufRowInputFormat>(
                    buf,
                    std::make_shared<const Block>(sample),
                    params,
                    std::move(descriptor),
                    with_length_delimiter,
                    settings.protobuf.input_flatten_google_wrappers,
                    settings.protobuf.oneof_presence);
            }, /*supports_reset_parser=*/ true);
        factory.markFormatSupportsSubsetOfColumns(with_length_delimiter ? "Protobuf" : "ProtobufSingle");
    }

    factory.setDocumentation("Protobuf", Documentation{
        .description = R"DOCS_MD(
| Input | Output | Alias |
|-------|--------|-------|
| ✔     | ✔      |       |

## Description {#description}

The `Protobuf` format is the [Protocol Buffers](https://protobuf.dev/) format.

This format requires an external format schema, which is cached between queries.

For input with a Confluent-compatible Schema Registry, set `format_schema_source = 'schema_registry'`, `format_schema` to the numeric schema ID, `format_schema_message_name` to the top-level message name, and `format_protobuf_schema_registry_url` to the registry URL. The registry must support `format=serialized`. These settings also work with `ProtobufSingle`. Use `ProtobufConfluent` for Kafka records that carry their schema ID and message indexes in the payload.

ClickHouse supports:
- both `proto2` and `proto3` syntaxes.
- `Repeated`/`optional`/`required` fields.

To find the correspondence between table columns and fields of the Protocol Buffers' message type, ClickHouse compares their names.
This comparison is case-insensitive and the characters `_` (underscore) and `.` (dot) are considered as equal.
If the types of a column and a field of the Protocol Buffers' message are different, then the necessary conversion is applied.

Nested messages are supported. For example, for the field `z` in the following message type:

```capnp
message MessageType {
  message XType {
    message YType {
      int32 z;
    };
    repeated YType y;
  };
  XType x;
};
```

ClickHouse tries to find a column named `x.y.z` (or `x_y_z` or `X.y_Z` and so on).

Nested messages are suitable for input or output of a [nested data structures](/reference/data-types/nested-data-structures/index).

For **mapped** fields that are missing on the wire:

- Ordinary **non-nullable** mapped columns use the protobuf schema field default (`proto2` `[default = …]`, otherwise the type default) during parsing — not the table `DEFAULT` expression.
- Mapped `Nullable(...)` columns resolve to `NULL` when the field is absent (they do not take the protobuf field/type default).
- With [`input_format_protobuf_flatten_google_wrappers`](/reference/settings/formats/input-format#input_format_protobuf_flatten_google_wrappers) enabled for `google.protobuf.*Value` wrappers:
  - an **absent** wrapper on a `Nullable(...)` column is treated as a missing outer field and becomes `NULL`;
  - a **present-but-empty** wrapper (`str {}`) keeps the nested scalar default (`''` / `0`);
  - a non-nullable column mapped to an absent wrapper gets the nested scalar default rather than `NULL`.

Table `DEFAULT` (and default expressions) apply to table columns that have **no** matching field in the message type when [`input_format_defaults_for_omitted_fields`](/reference/settings/formats/input-format#input_format_defaults_for_omitted_fields) is enabled (the default). If that setting is `0`, unmapped columns keep the data type default inserted during parsing instead of the table `DEFAULT` expression.

Example of a proto2 schema field default (used for a mapped field absent from the message):

```capnp
syntax = "proto2";

message MessageType {
  optional int32 result_per_page = 3 [default = 10];
}
```

If a message contains [oneof](https://protobuf.dev/programming-guides/proto3/#oneof) and `input_format_protobuf_oneof_presence` is set, ClickHouse fills column that indicates which field of oneof was found.

```capnp
syntax = "proto3";

message StringOrString {
  oneof string_oneof {
    string string1 = 1;
    string string2 = 42;
  }
}
```

```sql
CREATE TABLE string_or_string ( string1 String, string2 String, string_oneof Enum('no'=0, 'hello' = 1, 'world' = 42))  Engine=MergeTree ORDER BY tuple();
INSERT INTO string_or_string from INFILE '$CURDIR/data_protobuf/String1' SETTINGS format_schema='$SCHEMADIR/string_or_string.proto:StringOrString' FORMAT ProtobufSingle;
SELECT * FROM string_or_string
```

```text
   ┌─────────┬─────────┬──────────────┐
   │ string1 │ string2 │ string_oneof │
   ├─────────┼─────────┼──────────────┤
1. │         │ string2 │ world        │
   ├─────────┼─────────┼──────────────┤
2. │ string1 │         │ hello        │
   └─────────┴─────────┴──────────────┘
```

Name of the column that indicates presence must be the same as the name of oneof.
Nested messages are supported (see  [basic-examples](#basic-examples)). Empty messages are supported as well.
Allowed types are Int8, UInt8, Int16, UInt16, Int32, UInt32, Int64, UInt64, Enum, Enum8 or Enum16.
Enum (as well as Enum8 or Enum16) must contain 0 to indicate absence and the tag of every oneof case that has a matching column in the target table, string representations does not matter.
An integer type must be able to hold the tag of every oneof case that has a matching column in the target table.
For oneof message members without matching table columns, missing Enum tags (or tags that do not fit the integer type) are allowed as well. If such a branch is present in the input, ClickHouse treats the oneof presence as omitted and writes 0 to the presence column.

The setting [`input_format_protobuf_oneof_presence`](/reference/settings/formats/input-format#input_format_protobuf_oneof_presence) is disabled by default

ClickHouse inputs and outputs protobuf messages in the `length-delimited` format.
This means that before every message its length should be written as a [variable width integer (varint)](https://developers.google.com/protocol-buffers/docs/encoding#varints).

## Example usage {#example-usage}

### Reading and writing data {#basic-examples}

<Note title="Example files">
The files used in this example are available in the [examples repository](https://github.com/ClickHouse/formats/ProtoBuf)
</Note>

In this example we will read some data from a file `protobuf_message.bin` into a ClickHouse table. We'll then write it
back out to a file called `protobuf_message_from_clickhouse.bin` using the `Protobuf` format.

Given the file `schemafile.proto`:

```capnp
syntax = "proto3";

message MessageType {
  string name = 1;
  string surname = 2;
  uint32 birthDate = 3;
  repeated string phoneNumbers = 4;
};
```

<Accordion title="Generating the binary file">
If you already know how to serialize and deserialize data in the `Protobuf` format, you can skip this step.

We'll use Python to serialize some data into `protobuf_message.bin` and read it into ClickHouse.
If there is another language you want to use, see also: ["How to read/write length-delimited Protobuf messages in popular languages"](https://cwiki.apache.org/confluence/display/GEODE/Delimiting+Protobuf+Messages).

Run the following command to generate a Python file named `schemafile_pb2.py` in
the same directory as `schemafile.proto`. This file contains the Python classes
that represent your `UserData` Protobuf message:

```bash
protoc --python_out=. schemafile.proto
```

Now, create a new Python file named `generate_protobuf_data.py`, in the same
directory as `schemafile_pb2.py`. Paste the following code into it:

```python
import schemafile_pb2  # Module generated by 'protoc'
from google.protobuf import text_format
from google.protobuf.internal.encoder import _VarintBytes # Import the internal varint encoder

def create_user_data_message(name, surname, birthDate, phoneNumbers):
    """
    Creates and populates a UserData Protobuf message.
    """
    message = schemafile_pb2.MessageType()
    message.name = name
    message.surname = surname
    message.birthDate = birthDate
    message.phoneNumbers.extend(phoneNumbers)
    return message

# The data for our example users
data_to_serialize = [
    {"name": "Aisha", "surname": "Khan", "birthDate": 19920815, "phoneNumbers": ["(555) 247-8903", "(555) 612-3457"]},
    {"name": "Javier", "surname": "Rodriguez", "birthDate": 20001015, "phoneNumbers": ["(555) 891-2046", "(555) 738-5129"]},
    {"name": "Mei", "surname": "Ling", "birthDate": 19980616, "phoneNumbers": ["(555) 956-1834", "(555) 403-7682"]},
]

output_filename = "protobuf_messages.bin"

# Open the binary file in write-binary mode ('wb')
with open(output_filename, "wb") as f:
    for item in data_to_serialize:
        # Create a Protobuf message instance for the current user
        message = create_user_data_message(
            item["name"],
            item["surname"],
            item["birthDate"],
            item["phoneNumbers"]
        )

        # Serialize the message
        serialized_data = message.SerializeToString()

        # Get the length of the serialized data
        message_length = len(serialized_data)

        # Use the Protobuf library's internal _VarintBytes to encode the length
        length_prefix = _VarintBytes(message_length)

        # Write the length prefix
        f.write(length_prefix)
        # Write the serialized message data
        f.write(serialized_data)

print(f"Protobuf messages (length-delimited) written to {output_filename}")

# --- Optional: Verification (reading back and printing) ---
# For reading back, we'll also use the internal Protobuf decoder for varints.
from google.protobuf.internal.decoder import _DecodeVarint32

print("\n--- Verifying by reading back ---")
with open(output_filename, "rb") as f:
    buf = f.read() # Read the whole file into a buffer for easier varint decoding
    n = 0
    while n < len(buf):
        # Decode the varint length prefix
        msg_len, new_pos = _DecodeVarint32(buf, n)
        n = new_pos

        # Extract the message data
        message_data = buf[n:n+msg_len]
        n += msg_len

        # Parse the message
        decoded_message = schemafile_pb2.MessageType()
        decoded_message.ParseFromString(message_data)
        print(text_format.MessageToString(decoded_message, as_utf8=True))
```

Now run the script from the command line. It is recommended to run it from a
python virtual environment, for example using `uv`:

```bash
uv venv proto-venv
source proto-venv/bin/activate
```

You will need to install the following python libraries:

```bash
uv pip install --upgrade protobuf
```

Run the script to generate the binary file:

```bash
python generate_protobuf_data.py
```
</Accordion>

Create a ClickHouse table matching the schema:

```sql
CREATE DATABASE IF NOT EXISTS test;
CREATE TABLE IF NOT EXISTS test.protobuf_messages (
  name String,
  surname String,
  birthDate UInt32,
  phoneNumbers Array(String)
)
ENGINE = MergeTree()
ORDER BY tuple()
```

Insert the data into the table from the command line:

```bash
cat protobuf_messages.bin | clickhouse-client --query "INSERT INTO test.protobuf_messages SETTINGS format_schema='schemafile:MessageType' FORMAT Protobuf"
```

You can also write the data back to a binary file using the `Protobuf` format:

```sql
SELECT * FROM test.protobuf_messages INTO OUTFILE 'protobuf_message_from_clickhouse.bin' FORMAT Protobuf SETTINGS format_schema = 'schemafile:MessageType'
```

With your Protobuf schema, you can now deserialize the data which was written out from ClickHouse to file `protobuf_message_from_clickhouse.bin`.

### Reading and writing data using ClickHouse Cloud {#basic-examples-cloud}

With ClickHouse Cloud you are not able to upload a Protobuf schema file. However, you can use the `format_schema_source`
setting to specify the schema in the query. In this example, we show you how to read serialized data from your local
machine and insert it into a table in ClickHouse Cloud.

As in the previous example, create the table according to the schema of your Protobuf schema in ClickHouse Cloud:

```sql
CREATE DATABASE IF NOT EXISTS test;
CREATE TABLE IF NOT EXISTS test.protobuf_messages (
  name String,
  surname String,
  birthDate UInt32,
  phoneNumbers Array(String)
)
ENGINE = MergeTree()
ORDER BY tuple()
```

The setting `format_schema_source` defines the source of setting `format_schema`

Possible values:
- 'file' (default): unsupported in Cloud
- 'string': The `format_schema` is the literal content of the schema.
- 'query': The `format_schema` is a query to retrieve the schema.

### `format_schema_source='string'` {#format-schema-source-string}

Insert the data into ClickHouse Cloud, specifying the schema as a string, run:

```bash
cat protobuf_messages.bin | clickhouse client --host <hostname> --secure --password <password> --query "INSERT INTO test.protobuf_messages SETTINGS format_schema_source='string', format_schema='syntax = \"proto3\";message MessageType {  string name = 1;  string surname = 2;  uint32 birthDate = 3;  repeated string phoneNumbers = 4;};', format_schema_message_name='MessageType' FORMAT Protobuf"
```

Select the data inserted into the table:

```bash
clickhouse client --host <hostname> --secure --password <password> --query "SELECT * FROM test.protobuf_messages"
```

```response
Aisha Khan 19920815 ['(555) 247-8903','(555) 612-3457']
Javier Rodriguez 20001015 ['(555) 891-2046','(555) 738-5129']
Mei Ling 19980616 ['(555) 956-1834','(555) 403-7682']
```

### `format_schema_source='query'` {#format-schema-source-query}

You can also store your Protobuf schema in a table.

Create a table on ClickHouse Cloud to insert data into:

```sql
CREATE TABLE test.protobuf_schema (
  schema String
)
ENGINE = MergeTree()
ORDER BY tuple();
```

```sql
INSERT INTO test.protobuf_schema VALUES ('syntax = "proto3";message MessageType {  string name = 1;  string surname = 2;  uint32 birthDate = 3;  repeated string phoneNumbers = 4;};');
```

If you ran the previous example, empty the table first, so that the result below matches:

```sql
TRUNCATE TABLE test.protobuf_messages;
```

Insert the data into ClickHouse Cloud, specifying the schema as a query to run.
Send this insert over the [HTTP interface](/concepts/features/connect-to-clickhouse/protocols/http#insert-protobuf), where the server parses the data and runs the schema query: `clickhouse client` parses input data on the client side, where the schema query fails.
curl's `--url-query` option (curl 7.87 and later) URL-encodes each parameter, so the query and the schema query can be written as they are:

```bash
curl 'https://<hostname>:8443/' --user 'default:<password>' \
    --url-query 'query=INSERT INTO test.protobuf_messages FORMAT Protobuf' \
    --url-query 'format_schema_source=query' \
    --url-query 'format_schema=SELECT schema FROM test.protobuf_schema' \
    --url-query 'format_schema_message_name=MessageType' \
    --data-binary @protobuf_messages.bin
```

Select the data inserted into the table:

```bash
clickhouse client --host <hostname> --secure --password <password> --query "SELECT * FROM test.protobuf_messages"
```

```response
Aisha Khan 19920815 ['(555) 247-8903','(555) 612-3457']
Javier Rodriguez 20001015 ['(555) 891-2046','(555) 738-5129']
Mei Ling 19980616 ['(555) 956-1834','(555) 403-7682']
```

### Using autogenerated schema {#using-autogenerated-protobuf-schema}

If you don't have an external Protobuf schema for your data, you can still output/input data in the Protobuf format
using an autogenerated schema. For this use the `format_protobuf_use_autogenerated_schema` setting.

For example:

```sql
SELECT * FROM test.hits format Protobuf SETTINGS format_protobuf_use_autogenerated_schema=1
```

In this case, ClickHouse will autogenerate the Protobuf schema according to the table structure using function
[`structureToProtobufSchema`](/reference/functions/regular-functions/other-functions#structureToProtobufSchema). It will then use this schema to serialize data in the Protobuf format.

You can also read a Protobuf file with the autogenerated schema. In this case it is necessary for the file to be created using the same schema:

```bash
$ cat hits.bin | clickhouse-client --query "INSERT INTO test.hits SETTINGS format_protobuf_use_autogenerated_schema=1 FORMAT Protobuf"
```

The setting [`format_protobuf_use_autogenerated_schema`](/reference/settings/formats/format#format_protobuf_use_autogenerated_schema) is enabled by default and applies if [`format_schema`](/reference/settings/formats/format-schema#format_schema) is not set.

You can also save autogenerated schema in the file during input/output using setting [`output_format_schema`](/reference/settings/formats/output-format#output_format_schema). For example:

```sql
SELECT * FROM test.hits format Protobuf SETTINGS format_protobuf_use_autogenerated_schema=1, output_format_schema='path/to/schema/schema.proto'
```

In this case autogenerated Protobuf schema will be saved in file `path/to/schema/schema.capnp`.

### Drop protobuf cache {#drop-protobuf-cache}

To reload the Protobuf schema loaded from [`format_schema_path`](/reference/settings/server-settings/settings/format#format_schema_path) use the [`SYSTEM DROP ... FORMAT CACHE`](/reference/statements/system#system-drop-schema-format) statement.

```sql
SYSTEM DROP FORMAT SCHEMA CACHE FOR Protobuf
```
)DOCS_MD"});

    factory.setDocumentation("ProtobufSingle", Documentation{
        .description = R"DOCS_MD(
<CloudNotSupportedBadge/>

| Input | Output | Alias |
|-------|--------|-------|
| ✔     | ✔      |       |

## Description {#description}

The `ProtobufSingle` format is the same as the [`Protobuf`](/reference/formats/Protobuf/Protobuf) format but it is intended for storing/parsing single Protobuf messages without length delimiters.

## Example usage {#example-usage}

## Format settings {#format-settings}
)DOCS_MD"});
}

ProtobufSchemaReader::ProtobufSchemaReader(const FormatSettings & format_settings)
    : descriptor(format_settings.schema.format_schema_source == FormatSettings::FORMAT_SCHEMA_SOURCE_REGISTRY
          ? getRegistryMessage(format_settings)
          : ProtobufSchemas::instance().getMessageTypeForFormatSchema(
              FormatSchemaInfo(format_settings, "Protobuf", /*require_message=*/ true),
              ProtobufSchemas::WithEnvelope::No,
              format_settings.protobuf.google_protos_path))
    , skip_unsupported_fields(format_settings.protobuf.skip_fields_with_unsupported_types_in_schema_inference)
    , oneof_presence(format_settings.protobuf.oneof_presence)
{
}

NamesAndTypesList ProtobufSchemaReader::readSchema()
{
    return protobufSchemaToCHSchema(descriptor.message_descriptor, skip_unsupported_fields, oneof_presence);
}

void registerProtobufSchemaReader(FormatFactory & factory);
void registerProtobufSchemaReader(FormatFactory & factory)
{
    factory.registerExternalSchemaReader("Protobuf", [](const FormatSettings & settings)
    {
        return std::make_shared<ProtobufSchemaReader>(settings);
    });
    factory.registerFileExtension("pb", "Protobuf");

    factory.registerExternalSchemaReader("ProtobufSingle", [](const FormatSettings & settings)
    {
        return std::make_shared<ProtobufSchemaReader>(settings);
    });

    for (const auto & name : {"Protobuf", "ProtobufSingle"})
    {
        factory.registerAdditionalInfoForSchemaCacheGetter(
            name,
            [](const FormatSettings & settings)
            {
                if (settings.schema.format_schema_source == FormatSettings::FORMAT_SCHEMA_SOURCE_REGISTRY)
                {
                    const auto & url = settings.protobuf.schema_registry_url;
                    return fmt::format(
                        "registry={}, schema={}, message={}, skip_unsupported={}, oneof_presence={}",
                        getSipHash128AsHexString(sipHash128(url.data(), url.size())),
                        settings.schema.format_schema,
                        settings.schema.format_schema_message_name,
                        settings.protobuf.skip_fields_with_unsupported_types_in_schema_inference,
                        settings.protobuf.oneof_presence);
                }
                return fmt::format(
                    "format_schema={}, skip_fields_with_unsupported_types_in_schema_inference={}",
                    settings.schema.format_schema,
                    settings.protobuf.skip_fields_with_unsupported_types_in_schema_inference);
            });
    }
}

}

#else

namespace DB
{
class FormatFactory;
void registerInputFormatProtobuf(FormatFactory &);
void registerProtobufSchemaReader(FormatFactory &);
void registerInputFormatProtobuf(FormatFactory &) {}
void registerProtobufSchemaReader(FormatFactory &) {}
}

#endif
