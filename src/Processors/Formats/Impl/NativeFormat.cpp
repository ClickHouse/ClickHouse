#include <Formats/NativeReader.h>
#include <Formats/NativeWriter.h>

#include <Formats/FormatFactory.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Processors/Formats/ISchemaReader.h>
#include <Processors/Transforms/AggregatingTransform.h>


namespace DB
{


class NativeInputFormat final : public IInputFormat
{
public:
    NativeInputFormat(ReadBuffer & buf, SharedHeader header_, const FormatSettings & settings_, bool with_defaults_masks_)
        : IInputFormat(header_, &buf)
        , reader(makeReader(buf, *header_, settings_, block_missing_values, with_defaults_masks_))
        , header(header_)
        , block_missing_values(header->columns())
        , settings(settings_)
        , with_defaults_masks(with_defaults_masks_)
        {
        }

    String getName() const override { return with_defaults_masks ? "NativeWithDefaults" : "Native"; }

    void resetParser() override
    {
        IInputFormat::resetParser();
        reader->resetParser();
    }

    Chunk read() override
    {
        block_missing_values.clear();
        size_t block_start = getDataOffsetMaybeCompressed(*in);
        auto block = reader->read();
        approx_bytes_read_for_chunk = getDataOffsetMaybeCompressed(*in) - block_start;

        if (block.empty())
            return {};

        assertBlocksHaveEqualStructure(getPort().getHeader(), block, getName());
        block.checkNumberOfRows();

        size_t num_rows = block.rows();
        return Chunk(block.getColumns(), num_rows);
    }

    void setReadBuffer(ReadBuffer & in_) override
    {
        reader = makeReader(in_, *header, settings, block_missing_values, with_defaults_masks);
        IInputFormat::setReadBuffer(in_);
    }

    const BlockMissingValues * getMissingValues() const override
    {
        return settings.defaults_for_omitted_fields ? &block_missing_values : nullptr;
    }
    const BlockMissingValues * getOmittedValues() const override { return &block_missing_values; }

    size_t getApproxBytesReadForChunk() const override { return approx_bytes_read_for_chunk; }

private:
    /// Revision 0 has no serialization kinds in its layout, so the kind set takes effect only with a non-zero revision.
    static std::unique_ptr<NativeReader> makeReader(
        ReadBuffer & buf,
        const Block & header_,
        const FormatSettings & settings_,
        BlockMissingValues & block_missing_values_,
        bool with_defaults_masks_)
    {
        return std::make_unique<NativeReader>(
            buf,
            header_,
            0,
            settings_,
            &block_missing_values_,
            /*type_cache_=*/ nullptr,
            ISerialization::KindSet{ISerialization::Kind::DEFAULT},
            with_defaults_masks_);
    }

    std::unique_ptr<NativeReader> reader;
    SharedHeader header;
    BlockMissingValues block_missing_values;
    const FormatSettings settings;
    const bool with_defaults_masks;
    size_t approx_bytes_read_for_chunk = 0;
};

class NativeOutputFormat final : public IOutputFormat
{
public:
    NativeOutputFormat(WriteBuffer & buf, SharedHeader header, const FormatSettings & settings, UInt64 client_protocol_version = 0)
        : IOutputFormat(header, buf)
        , writer(buf, client_protocol_version, header, settings)
        , write_header_for_empty_result(settings.native.write_header_for_empty_result)
    {
    }

    String getName() const override { return "Native"; }

protected:
    void consume(Chunk chunk) override
    {
        if (chunk)
        {
            const size_t num_rows = chunk.getNumRows();
            auto block = getPort(PortKind::Main).getHeader();
            block.setColumns(chunk.detachColumns());

            /// A block takes its number of rows from its columns, so without them it has to be told.
            if (block.columns() == 0)
                block.setRowsWithoutColumns(num_rows);

            writer.write(block);
            has_written_block = true;
        }
    }

    /// A result without rows never reaches `consume`, so the output would be empty and the reader would not learn
    /// the names and types of the columns. Write the header as a block without rows instead, as the native protocol
    /// does before any data. This is the end of the main data, so it comes before the totals and the extremes.
    void writeSuffix() override
    {
        if (has_written_block || !write_header_for_empty_result)
            return;

        const auto & header = getPort(PortKind::Main).getHeader();
        if (header.columns() == 0)
            return;

        writer.write(header);
        has_written_block = true;
    }

    void resetFormatterImpl() override { has_written_block = false; }

private:
    NativeWriter writer;
    const bool write_header_for_empty_result;
    bool has_written_block = false;
};

class NativeSchemaReader final : public ISchemaReader
{
public:
    NativeSchemaReader(ReadBuffer & in_, const FormatSettings & settings_, bool with_defaults_masks_)
        : ISchemaReader(in_), settings(settings_), with_defaults_masks(with_defaults_masks_)
    {
    }

    NamesAndTypesList readSchema() override
    {
        auto reader = NativeReader(in, 0, settings, ISerialization::KindSet{ISerialization::Kind::DEFAULT}, with_defaults_masks);
        auto block = reader.read();
        return block.getNamesAndTypesList();
    }

    /// The data carries named columns that the parser maps onto the destination by (exact) name,
    /// see `NativeReader::read`.
    [[nodiscard]] bool mapsColumnsByName() const override { return true; }

    /// With `input_format_native_allow_types_conversion` enabled (the default) `NativeReader`
    /// `castColumn`s a source column of a different type to the destination type, and an unsigned
    /// integer column casts cleanly into the `UInt32`-backed `IPv4` (`CAST` from a signed integer or a
    /// floating-point type into `IPv4` is not implemented). With the conversion disabled any type
    /// difference is rejected with `TYPE_MISMATCH` (not a parse error) before any value is parsed,
    /// so a numeric column really is a mismatch for an `IPv4` destination then.
    [[nodiscard]] NumericValueIntoIPv4Column readsNumericValueIntoIPv4Column() const override
    {
        return settings.native.allow_types_conversion ? NumericValueIntoIPv4Column::UnsignedIntegerOnly : NumericValueIntoIPv4Column::None;
    }

    [[nodiscard]] bool castsStringSourceColumns() const override { return settings.native.allow_types_conversion; }

    [[nodiscard]] bool needSchemaInferenceHintsApplied() const override { return true; }

private:
    const FormatSettings settings;
    const bool with_defaults_masks;
};


void registerInputFormatNative(FormatFactory & factory);
void registerInputFormatNative(FormatFactory & factory)
{
    for (bool with_defaults_masks : {false, true})
    {
        const String name = with_defaults_masks ? "NativeWithDefaults" : "Native";
        factory.registerInputFormat(name, [with_defaults_masks](
            ReadBuffer & buf,
            const Block & sample,
            const RowInputFormatParams &,
            const FormatSettings & settings)
        {
            return std::make_shared<NativeInputFormat>(buf, std::make_shared<const Block>(sample), settings, with_defaults_masks);
        }, /*supports_reset_parser=*/ true);
        factory.markFormatSupportsSubsetOfColumns(name);
    }

    factory.setDocumentation("Native", Documentation{
        .description = R"DOCS_MD(
| Input | Output | Alias |
|-------|--------|-------|
| ✔     | ✔      |       |

## Description {#description}

The full official specification of the `Native` format is available [here](/resources/develop-contribute/native-protocol/format), and the companion specification of the `Native` protocol — the TCP wire protocol that carries it — is available [here](/resources/develop-contribute/native-protocol/protocol).

<Note>
Both specifications were generated by LLMs from the ClickHouse source code. The code remains the main source of truth: where the specification and the code disagree, the code is correct.
</Note>

The `Native` format is ClickHouse's most efficient format because it is truly "columnar" 
in that it does not convert columns to rows.  

In this format data is written and read by [blocks](/resources/develop-contribute/introduction/architecture#block) in a binary format. 
For each block, the number of rows, number of columns, column names and types, and parts of columns in the block are recorded one after another. 

This is the format used in the native interface for interaction between servers, for using the command-line client, and for C++ clients.

To insert data in which individual values take the `DEFAULT` of their column, use the [`NativeWithDefaults`](/reference/formats/NativeWithDefaults) format.

<Tip>
You can use this format to quickly generate dumps that can only be read by the ClickHouse DBMS.
It might not be practical to work with this format yourself.
</Tip>

## Data types wire format {#data-types-wire-format}

Data is sent over the wire in a columnar format, which means that each column is sent separately,
and all values of a column are sent together as a single array.

Each column in a block contains a header similar to [RowBinaryWithNamesAndTypes](/reference/formats/RowBinary/RowBinaryWithNamesAndTypes).

<Note>
When using the native TCP binary protocol (or when the HTTP endpoint receives `?client_protocol_version=<n>`),
a `BlockInfo` structure is written before the column and row counts. The examples in this section use
the plain HTTP interface without a protocol version, which omits `BlockInfo`.
</Note>

### Block structure {#block-structure}

The following query returns two columns, `number` and `str`, with three rows:

```bash
curl -XPOST "http://localhost:8123?default_format=Native" --data-binary "SELECT number, toString(number) AS str FROM system.numbers LIMIT 3" > out.bin
```

The output data fits into a single ClickHouse block, and it will look like this:

```js
const data = new Uint8Array([
  // --- Block Header ---
  0x02,                   // 2 columns
  0x03,                   // 3 rows
  // -- Column 1 Header --
  0x06,                   // LEB128 - column name 'number' has 6 bytes
  0x6e, 0x75, 0x6d,       
  0x62, 0x65, 0x72,       // column name: 'number'
  0x06,                   // LEB128 - column type 'UInt64' has 6 bytes
  0x55, 0x49, 0x6e,
  0x74, 0x36, 0x34,       // 'UInt64'
  0x00, 0x00, 0x00, 0x00, 
  0x00, 0x00, 0x00, 0x00, // 0 as UInt64
  0x01, 0x00, 0x00, 0x00, 
  0x00, 0x00, 0x00, 0x00, // 1 as UInt64
  0x02, 0x00, 0x00, 0x00, 
  0x00, 0x00, 0x00, 0x00, // 2 as UInt64
  0x03,                   // LEB128 - column name 'str' has 3 bytes
  0x73, 0x74, 0x72,       // column name: 'str'
  0x06,                   // LEB128 - column type 'String' has 6 bytes
  0x53, 0x74, 0x72, 
  0x69, 0x6e, 0x67,       // 'String'
  0x01,                   // LEB128 - the string has 1 byte
  0x30,                   // '0' as String
  0x01,                   // LEB128 - the string has 1 byte
  0x31,                   // '1' as String
  0x01,                   // LEB128 - the string has 1 byte
  0x32,                   // '2' as String
])
```

### Multiple blocks {#multiple-blocks}

However, in many cases, the data will not fit into a single block, and ClickHouse will send the data as multiple blocks.
Consider the following query that fetches two rows with reduced block size to force splitting the data as one row per block:

```bash
curl -XPOST "http://localhost:8123?default_format=Native" --data-binary "SELECT number, toString(number) AS str                FROM system.numbers LIMIT 2                 SETTINGS max_block_size=1" \  > out.bin
```

The output:

```js
const data = new Uint8Array([
 
  // ----- Block 1 ----- 
  0x02,                   // 2 columns
  0x01,                   // 1 row
  0x06,                   // LEB128 - column name 'number' has 6 bytes
  0x6E, 0x75, 0x6D, 
  0x62, 0x65, 0x72,       // column name: 'number' 
  0x06,                   // LEB128 - column type 'UInt64' has 6 bytes
  0x55, 0x49, 0x6E, 
  0x74, 0x36, 0x34,       // 'UInt64' 
  0x00, 0x00, 0x00, 0x00, 
  0x00, 0x00, 0x00, 0x00, // 0 as UInt64
  0x03,                   // LEB128 - column name 'str' has 3 bytes
  0x73, 0x74, 0x72,       // column name: 'str'
  0x06,                   // LEB128 - column type 'String' has 6 bytes
  0x53, 0x74, 0x72, 
  0x69, 0x6E, 0x67,       // 'String'
  0x01,                   // LEB128 - the string has 1 byte
  0x30,                   // '0' as String
  
  // ----- Block 2 -----
  0x02,                   // 2 columns
  0x01,                   // 1 row
  0x06,                   // LEB128 - column name 'number' has 6 bytes
  0x6E, 0x75, 0x6D,  
  0x62, 0x65, 0x72,       // column name: 'number'
  0x06,                   // LEB128 - column type 'UInt64' has 6 bytes
  0x55, 0x49, 0x6E,  
  0x74, 0x36, 0x34,       // 'UInt64'
  0x01, 0x00, 0x00, 0x00,  
  0x00, 0x00, 0x00, 0x00, // 1 as UInt64
  0x03,                   // LEB128 - column name 'str' has 3 bytes
  0x73, 0x74, 0x72,       // column name: 'str'
  0x06,                   // LEB128 - column type 'String' has 6 bytes
  0x53, 0x74, 0x72,  
  0x69, 0x6E, 0x67,       // 'String'
  0x01,                   // LEB128 - the string has 1 byte
  0x31,                   // '1' as String
]);
```

### Simple data types {#simple-data-types}

The wire format for an individual value of one of the simpler data types is similar to `RowBinary`/`RowBinaryWithNamesAndTypes`.
The full list of types that match this description includes:

- (U)Int8, (U)Int16, (U)Int32, (U)Int64, (U)Int128, (U)Int256
- Float32, Float64
- Bool
- String
- FixedString(N)
- Date
- Date32
- DateTime
- DateTime64
- IPv4
- IPv6
- UUID

Refer to the descriptions of the types above in ["RowBinary data types wire format"](/reference/formats/RowBinary/RowBinary#data-types-wire-format) for more details.

### Complex data types {#complex-data-types}

The encoding of the following types differs from `RowBinary` and `RowBinaryWithNamesAndTypes`.

- Nullable
- LowCardinality
- Array
- Map
- Variant
- Dynamic
- JSON

#### Nullable {#nullable}

In the `Native` format, a nullable column will have a number of bytes equal to the number of rows in the block before the actual data. Each of these bytes indicates whether the value is `NULL` or not. For example, with this query, each odd number will be `NULL` instead:

```bash
curl -XPOST "http://localhost:8123?default_format=Native" \  --data-binary "SELECT if(number % 2 = 0, number, NULL) :: Nullable(UInt64) AS maybe_null                 FROM system.numbers LIMIT 5" \  > out.bin
```

The output will look like this:

```js
const data = new Uint8Array([
  // --- Block Header ---
  0x01,                         // LEB128 - 1 column
  0x05,                         // LEB128 - 5 rows
  
  // -- Column Header --
  0x0A,                         // LEB128 - column name has 10 bytes
  0x6D, 0x61, 0x79, 0x62, 0x65, 
  0x5F, 0x6E, 0x75, 0x6C, 0x6C, // column name: 'maybe_null'
  
  0x10,                         // LEB128 - column type has 16 bytes
  0x4E, 0x75, 0x6C, 0x6C, 
  0x61, 0x62, 0x6C, 0x65, 
  0x28, 0x55, 0x49, 0x6E, 
  0x74, 0x36, 0x34, 0x29,       // column type: 'Nullable(UInt64)'
  
  // -- Nullable mask --
  0x00,                         // Row 0 is NOT NULL
  0x01,                         // Row 1 is NULL
  0x00,                         // Row 2 is NOT NULL
  0x01,                         // Row 3 is NULL
  0x00,                         // Row 4 is NOT NULL
  
  // -- UInt64 values --
  0x00, 0x00, 0x00, 0x00, 
  0x00, 0x00, 0x00, 0x00,       // Row 0: 0 as UInt64

  // even though we still might have a proper value for this number 
  // in the block, it should be still returned as NULL to the user!
  0x01, 0x00, 0x00, 0x00,
  0x00, 0x00, 0x00, 0x00,       // Row #1: NULL
  
  0x02, 0x00, 0x00, 0x00,
  0x00, 0x00, 0x00, 0x00,       // Row #2: 2 as UInt64
  
  0x03, 0x00, 0x00, 0x00, 
  0x00, 0x00, 0x00, 0x00,       // Row #3: NULL, similar to Row #1
  
  0x04, 0x00, 0x00, 0x00, 
  0x00, 0x00, 0x00, 0x00,       // Row #4: 4 as UInt64
]);
```

It works similarly with `Nullable(String)`. The null indicator always comes from the nullable mask byte —
a mask value of `0x01` means the row is `NULL` regardless of the string content. For `NULL` rows,
the underlying string is stored as an empty string (LEB128 length `0`). Note that a non-`NULL` empty
string also has LEB128 length `0`, so only the mask byte distinguishes the two cases. For example, the following query:

```bash
curl -XPOST "http://localhost:8123?default_format=Native" \  --data-binary "SELECT if(number % 2 = 0, toString(number), NULL) :: Nullable(String) AS maybe_str                 FROM system.numbers LIMIT 5" \  > out.bin
```

The output will look like this:

```js
const data = new Uint8Array([
  // --- Block Header ---
  0x01, // LEB128 - 1 column
  0x05, // LEB128 - 5 rows

  // -- Column Header --
  0x09, // LEB128 - column name has 9 bytes
  0x6d,
  0x61,
  0x79,
  0x62,
  0x65,
  0x5f,
  0x73,
  0x74,
  0x72, // column name: 'maybe_str'

  0x10, // LEB128 - column type has 16 bytes
  0x4e,
  0x75,
  0x6c,
  0x6c,
  0x61,
  0x62,
  0x6c,
  0x65,
  0x28,
  0x53,
  0x74,
  0x72,
  0x69,
  0x6e,
  0x67,
  0x29, // column type: 'Nullable(String)'

  // -- Nullable mask --
  0x00, // Row 0 is NOT NULL
  0x01, // Row 1 is NULL
  0x00, // Row 2 is NOT NULL
  0x01, // Row 3 is NULL
  0x00, // Row 4 is NOT NULL

  // -- String values --
  0x01,
  0x30, // Row 0: LEB128 == 1, '0' as String
  0x00, // Row 1: LEB128 == 0, NULL
  0x01,
  0x32, // Row 2: LEB128 == 1, '2' as String
  0x00, // Row 3: LEB128 == 0, NULL
  0x01,
  0x34, // Row 4: LEB128 == 1, '4' as String
])
```

#### LowCardinality {#lowcardinality}

Unlike [RowBinary](/reference/formats/RowBinary/RowBinary#lowcardinality) where `LowCardinality` is transparent, the Native format uses a dictionary-based columnar encoding. A column is encoded as a version prefix, then a dictionary of unique values, and an array of integer indexes into that dictionary.

<Note>
A column can be defined as `LowCardinality(Nullable(T))`, but it is not possible to define it as `Nullable(LowCardinality(T))` — it will always result in an error from the server.
</Note>

The version prefix is a `UInt64(LE)` with value `1`, written once per column. Then, per block, the following is written:

- `UInt64(LE)` — `IndexesSerializationType` bitfield. Bits 0–7 encode the index width (0 = UInt8, 1 = UInt16, 2 = UInt32, 3 = UInt64). Bit 8 (`NeedGlobalDictionaryBit`) is never set in Native format (the server throws an exception if it is encountered). Bit 9 indicates additional dictionary keys are present. Bit 10 indicates the dictionary should be reset.
- `UInt64(LE)` — number of dictionary keys, followed by the keys bulk-serialized using the inner type encoding.
- `UInt64(LE)` — number of rows, followed by index values bulk-serialized using the appropriate UInt width.

The dictionary always contains a default value at index 0 (e.g. empty string for `String`, 0 for numeric types). For `LowCardinality(Nullable(T))`, index 0 represents `NULL`, and the keys are serialized without the `Nullable` wrapper.

For example, `LowCardinality(String)` with 5 rows `['foo', 'bar', 'baz', 'foo', 'bar']`:

```text
// Version prefix
01 00 00 00 00 00 00 00    // UInt64(LE) = 1

// IndexesSerializationType: UInt8 indexes, has keys, update dictionary
00 06 00 00 00 00 00 00    // UInt64(LE) = 0x0600

04 00 00 00 00 00 00 00    // 4 dictionary keys
00                          // key 0: "" (default)
03 66 6f 6f                 // key 1: "foo"
03 62 61 72                 // key 2: "bar"
03 62 61 7a                 // key 3: "baz"

05 00 00 00 00 00 00 00    // 5 rows
01 02 03 01 02              // indexes → "foo", "bar", "baz", "foo", "bar"
```

With `LowCardinality(Nullable(String))`, index 0 is `NULL`:

```text
01 00 00 00 00 00 00 00    // version
00 06 00 00 00 00 00 00    // IndexesSerializationType
03 00 00 00 00 00 00 00    // 3 keys
00                          // key 0: NULL
00                          // key 1: "" (default)
03 79 65 73                 // key 2: "yes"
05 00 00 00 00 00 00 00    // 5 rows
02 00 02 00 02              // indexes → "yes", NULL, "yes", NULL, "yes"
```

#### Array {#array}

Unlike [RowBinary](/reference/formats/RowBinary/RowBinary#array) where each array is prefixed with a LEB128 element count, the Native format encodes arrays as two columnar sub-streams:

- N cumulative `UInt64` offsets (little-endian, 8 bytes each). Row `i` has `offset[i] - offset[static_cast<ssize_t>(i) - 1]` elements, with `offset[-1]` implicitly 0.
- All nested elements across all rows, bulk-serialized contiguously.

For example, `Array(UInt32)` with 3 rows `[[0, 10], [1, 11], [2, 12]]`:

```text
// Offsets
02 00 00 00 00 00 00 00    // 2 (row 0: 2 elements)
04 00 00 00 00 00 00 00    // 4 (row 1: 2 elements)
06 00 00 00 00 00 00 00    // 6 (row 2: 2 elements)

// Nested UInt32 values (6 total)
00 00 00 00                 // 0
0a 00 00 00                 // 10
01 00 00 00                 // 1
0b 00 00 00                 // 11
02 00 00 00                 // 2
0c 00 00 00                 // 12
```

An empty array has the same offset as the previous row. For example, `Array(String)` with 4 rows `[[], ['0'], ['0','1'], ['0','1','2']]`:

```text
00 00 00 00 00 00 00 00    // 0 (empty)
01 00 00 00 00 00 00 00    // 1
03 00 00 00 00 00 00 00    // 3
06 00 00 00 00 00 00 00    // 6
01 30                       // "0"
01 30                       // "0"
01 31                       // "1"
01 30                       // "0"
01 31                       // "1"
01 32                       // "2"
```

#### Map {#map}

A `Map(K, V)` is encoded as `Array(Tuple(K, V))` — array offsets followed by all keys, then all values. This differs from [RowBinary](/reference/formats/RowBinary/RowBinary#map) where keys and values are interleaved per entry.

For example, `Map(String, UInt64)` with 3 rows `[{'a':0,'b':10}, {'a':1,'b':11}, {'a':2,'b':12}]`:

```text
// Array offsets
02 00 00 00 00 00 00 00    // 2
04 00 00 00 00 00 00 00    // 4
06 00 00 00 00 00 00 00    // 6

// All keys (6 Strings)
01 61                       // "a"
01 62                       // "b"
01 61                       // "a"
01 62                       // "b"
01 61                       // "a"
01 62                       // "b"

// All values (6 UInt64s)
00 00 00 00 00 00 00 00    // 0
0a 00 00 00 00 00 00 00    // 10
01 00 00 00 00 00 00 00    // 1
0b 00 00 00 00 00 00 00    // 11
02 00 00 00 00 00 00 00    // 2
0c 00 00 00 00 00 00 00    // 12
```

#### Variant {#variant}

Unlike [RowBinary](/reference/formats/RowBinary/RowBinary#variant) where each row carries its own discriminant byte followed by the value inline, the Native format separates discriminators from data.

<Warning>
As with RowBinary, the types in the definition are always sorted alphabetically, and the discriminant is the index in that sorted list. `0xFF` (255) represents `NULL`.
</Warning>

A `Variant` column is encoded as:

- `UInt64(LE)` discriminators mode prefix (`0` = BASIC, `1` = COMPACT). Native format output typically uses BASIC (`0`); COMPACT mode may appear when reading data stored with `use_compact_variant_discriminators_serialization` enabled.
- N `UInt8` discriminators, one per row.
- Each variant type's data as a separate bulk column containing only the matching rows, in discriminant order.

For example, `Variant(String, UInt32)` with 5 rows `[0::UInt32, 'hello', NULL, 3::UInt32, 'hello']` (sorted: `String` = 0, `UInt32` = 1):

```text
00 00 00 00 00 00 00 00    // discriminators mode = BASIC
01 00 ff 01 00              // UInt32, String, NULL, UInt32, String

// String (2 values, rows 1 and 4)
05 68 65 6c 6c 6f          // "hello"
05 68 65 6c 6c 6f          // "hello"

// UInt32 (2 values, rows 0 and 3)
00 00 00 00                 // 0
03 00 00 00                 // 3
```

#### Dynamic {#dynamic}

Unlike [RowBinary](/reference/formats/RowBinary/RowBinary#dynamic) where each value is self-describing (type prefix + value), the Native format serializes `Dynamic` as a structure prefix followed by a [Variant](#variant) column.

The structure prefix contains a `UInt64(LE)` serialization version, then the number of dynamic types (as VarUInt), then the type names as strings. In version V1 the type count is written twice for compatibility. The data that follows is a `Variant` column whose type list is the dynamic types plus an internal `SharedVariant` type, sorted alphabetically.

For example, `Dynamic` with 5 rows `[0::UInt32, 'hello', NULL, 3::UInt32, 'hello']`:

```text
// Structure prefix (V1)
01 00 00 00 00 00 00 00    // version = V1
02                          // num types (V1 writes twice)
02                          // num types
06 53 74 72 69 6e 67       // "String"
06 55 49 6e 74 33 32       // "UInt32"

// Variant data: Variant(SharedVariant, String, UInt32)
// discriminants: SharedVariant=0, String=1, UInt32=2
00 00 00 00 00 00 00 00    // discriminators mode = BASIC
02 01 ff 02 01              // UInt32, String, NULL, UInt32, String
// SharedVariant: 0 values
05 68 65 6c 6c 6f          // String: "hello"
05 68 65 6c 6c 6f          // String: "hello"
00 00 00 00                 // UInt32: 0
03 00 00 00                 // UInt32: 3
```

#### JSON {#json}

Unlike [RowBinary](/reference/formats/RowBinary/RowBinary#json) where each row is self-describing with path names and values, the Native format serializes `JSON` in a columnar structure. The encoding is complex and version-dependent: it consists of a structure prefix with the serialization version, dynamic path names, and shared data layout, followed by typed paths (each as a bulk column), dynamic paths (each as a [Dynamic](#dynamic) column), and shared data for overflow paths.

For simpler interoperability, consider using the setting `output_format_native_write_json_as_string=1`, which serializes JSON columns as plain JSON text strings (one `String` per row).
)DOCS_MD"});

    factory.setDocumentation("NativeWithDefaults", Documentation{
        .description = R"DOCS_MD(
| Input | Output | Alias |
|-------|--------|-------|
| ✔     | ✗      |       |

## Description {#description}

Similar to the [`Native`](/reference/formats/Native) format, but each column can mark individual values as taking the default of the column, like the per-value marker byte of the [`RowBinaryWithDefaults`](/reference/formats/RowBinary/RowBinaryWithDefaults) format. Such a value takes the `DEFAULT` expression of the target column, or the default value of the column type if the column has no `DEFAULT` expression.

Taking the default is independent of `NULL`: a `Nullable` column can carry both `NULL`s and values that take the `DEFAULT` of the column.

This format is input only.

## Wire format {#wire-format}

The data is a sequence of blocks. A block is laid out like a block of the [`Native`](/reference/formats/Native) format, with a marker and an optional defaults mask after the type of each column:

1. A `VarUInt` with the number of columns.
2. A `VarUInt` with the number of rows `N`.
3. For each column:
   1. The column name, a `String`.
   2. The column type, a `String` with the type name, or the binary encoding of the type if [`input_format_native_decode_types_in_binary_format`](/reference/settings/formats/input-format#input_format_native_decode_types_in_binary_format) is enabled.
   3. A `UInt8` marker: `0x00` if no value of the column takes the default, `0x01` if a defaults mask follows. Other values are rejected.
   4. Only if the marker is `0x01`, the defaults mask: `N` bytes, one per row. A non-zero byte means that the row takes the default.
   5. The values of the rows that don't take the default, in order, serialized like a column of that many rows in the `Native` format. If there are no such rows, there are no bytes.

The rows that take the default have no value in the data: a column whose defaults mask has `K` non-zero bytes carries `N - K` values.

The columns of the target table that are missing from a block take the default in every row, as in the `Native` format.

## Defaults vs NULL {#defaults-vs-null}

For a `Nullable(UInt32) DEFAULT 42` column, the rows `DEFAULT`, `NULL` and `7` are encoded as follows, after the name and the type of the column:

```text
01                 marker: a defaults mask follows
01 00 00           defaults mask: row 0 takes the default
01 00              null map of the two values that follow: the first one is NULL
00 00 00 00        first value, ignored because it is NULL
07 00 00 00        second value: 7
```

## Example usage {#example-usage}

```sql title="Query"
SELECT * FROM format(
    'NativeWithDefaults',
    'x UInt32 DEFAULT 42, y String',
    x'020301780655496e743332010001000100000003000000017906537472696e6700016101620163'
);
```

```response title="Response"
┌──x─┬─y─┐
│  1 │ a │
│ 42 │ b │
│  3 │ c │
└────┴───┘
```

- The block has 2 columns and 3 rows.
- Column `x` of type `UInt32` has the marker `01` and the defaults mask `00 01 00`, so its data holds only the values of rows 0 and 2: `01000000` and `03000000`. Row 1 takes `DEFAULT 42`.
- Column `y` of type `String` has the marker `00`, so its data holds the values of all 3 rows.

## Format settings {#format-settings}

| Setting | Description | Default |
|---------|-------------|---------|
| [`input_format_defaults_for_omitted_fields`](/reference/settings/formats/input-format#input_format_defaults_for_omitted_fields) | Use the `DEFAULT` expression of the target column for the values that take the default and for the columns missing from a block. If disabled, they take the default value of the column type. | `1` |
| [`input_format_native_allow_types_conversion`](/reference/settings/formats/input-format#input_format_native_allow_types_conversion) | Convert a column to the type of the target column if the types differ. The rows that take the default are not converted. | `1` |
| [`input_format_null_as_default`](/reference/settings/formats/input-format#input_format_null_as_default) | `NULL`s of a `Nullable` column inserted into a column that cannot hold `NULL` take the default like the values marked in the defaults mask: they are not converted. A `Dynamic` or `Variant` column keeps such `NULL`s, while the rows marked in the defaults mask still take the default. | `1` |
| [`input_format_skip_unknown_fields`](/reference/settings/formats/input-format#input_format_skip_unknown_fields) | Skip the columns that are not in the target table instead of throwing an exception. | `1` |
)DOCS_MD"});
}

void registerOutputFormatNative(FormatFactory & factory);
void registerOutputFormatNative(FormatFactory & factory)
{
    factory.registerOutputFormat("Native", [](
        WriteBuffer & buf,
        const Block & sample,
        const FormatSettings & settings,
        FormatFilterInfoPtr /*format_filter_info*/)
    {
        return std::make_shared<NativeOutputFormat>(buf, std::make_shared<const Block>(sample), settings, settings.client_protocol_version);
    });
    factory.markOutputFormatNotTTYFriendly("Native");
    factory.setContentType("Native", "application/octet-stream");
}


void registerNativeSchemaReader(FormatFactory & factory);
void registerNativeSchemaReader(FormatFactory & factory)
{
    for (bool with_defaults_masks : {false, true})
    {
        const String name = with_defaults_masks ? "NativeWithDefaults" : "Native";
        factory.registerSchemaReader(
            name,
            [with_defaults_masks](ReadBuffer & buf, const FormatSettings & settings)
            {
                return std::make_shared<NativeSchemaReader>(buf, settings, with_defaults_masks);
            });
        factory.registerAdditionalInfoForSchemaCacheGetter(name, [](const FormatSettings & settings)
        {
            return fmt::format("decode_types_in_binary_format={}", settings.native.decode_types_in_binary_format);
        });
    }
}


}
