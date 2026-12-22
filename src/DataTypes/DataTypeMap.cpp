#include <Common/StringUtils.h>
#include <Formats/FormatSettings.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeMapHelpers.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesNumber.h>
#include <Common/SipHash.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/Serializations/SerializationMap.h>
#include <DataTypes/Serializations/SerializationMapKeyValue.h>
#include <DataTypes/Serializations/SerializationMapKeysOrValues.h>
#include <DataTypes/Serializations/SerializationNamed.h>
#include <DataTypes/Serializations/SerializationNumber.h>
#include <DataTypes/Serializations/SerializationTuple.h>
#include <DataTypes/Serializations/SerializationInfoSettings.h>
#include <Parsers/IAST.h>
#include <IO/WriteBufferFromString.h>
#include <IO/ReadBufferFromString.h>
#include <IO/Operators.h>
#include <DataTypes/Serializations/SerializationArray.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
}

DataTypeMap::DataTypeMap(const DataTypePtr & nested_)
    : nested(nested_)
{
    const auto * type_array = typeid_cast<const DataTypeArray *>(nested.get());
    if (!type_array)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Expected Array(Tuple(key, value)) type, got {}", nested->getName());

    const auto * type_tuple = typeid_cast<const DataTypeTuple *>(type_array->getNestedType().get());
    if (!type_tuple)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Expected Array(Tuple(key, value)) type, got {}", nested->getName());

    if (type_tuple->getElements().size() != 2)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Expected Array(Tuple(key, value)) type, got {}", nested->getName());

    if (type_tuple->hasExplicitNames())
    {
        const auto & names = type_tuple->getElementNames();
        if (names[0] != "keys" || names[1] != "values")
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Expected Tuple(key, value) with explicit names 'keys', 'values', got explicit names '{}', '{}'", names[0], names[1]);
    }
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Expected Tuple(key, value) with explicit names 'keys', 'values', got without explicit names");

    key_type = type_tuple->getElement(0);
    value_type = type_tuple->getElement(1);
    assertKeyType();
}

DataTypeMap::DataTypeMap(const DataTypes & elems_)
{
    chassert(elems_.size() == 2);
    key_type = elems_[0];
    value_type = elems_[1];

    assertKeyType();

    nested = make_intrusive<DataTypeArray>(
        make_intrusive<DataTypeTuple>(DataTypes{key_type, value_type}, Names{"keys", "values"}));
}

DataTypeMap::DataTypeMap(const DataTypePtr & key_type_, const DataTypePtr & value_type_)
    : key_type(key_type_), value_type(value_type_)
    , nested(make_intrusive<DataTypeArray>(
        make_intrusive<DataTypeTuple>(DataTypes{key_type_, value_type_}, Names{"keys", "values"})))
{
    assertKeyType();
}

void DataTypeMap::assertKeyType() const
{
    if (!isValidKeyType(key_type))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Map cannot have a key of type {}", key_type->getName());
}


std::string DataTypeMap::doGetName() const
{
    WriteBufferFromOwnString s;
    s << "Map(" << key_type->getName() << ", " << value_type->getName() << ")";

    return s.str();
}

std::string DataTypeMap::doGetPrettyName(size_t indent) const
{
    WriteBufferFromOwnString s;
    s << "Map(" << key_type->getPrettyName(indent) << ", " << value_type->getPrettyName(indent) << ')';
    return s.str();
}

MutableColumnPtr DataTypeMap::createColumn() const
{
    return ColumnMap::create(nested->createColumn());
}

Field DataTypeMap::getDefault() const
{
    return Map();
}

SerializationPtr DataTypeMap::doGetSerialization(const SerializationInfoSettings & settings) const
{
    SerializationPtr key_serialization;
    SerializationPtr value_serialization;
    if (settings.propagate_types_serialization_versions_to_nested_types)
    {
        key_serialization = key_type->getSerialization(settings);
        value_serialization = value_type->getSerialization(settings);
    }
    else
    {
        key_serialization = key_type->getDefaultSerialization();
        value_serialization = value_type->getDefaultSerialization();
    }

    /// Don't use nested->getSerialization() to avoid creating exponentially growing number of serializations for deep nested maps.
    /// Instead, reuse already created serializations for keys and values.
    auto key_serialization_named = std::static_pointer_cast<const SerializationNamed>(SerializationNamed::create(key_serialization, "keys", SubstreamType::TupleElement));
    auto value_serialization_named = std::static_pointer_cast<const SerializationNamed>(SerializationNamed::create(value_serialization, "values", SubstreamType::TupleElement));
    auto nested_serialization = SerializationArray::create(SerializationTuple::create(SerializationTuple::ElementSerializations{key_serialization_named, value_serialization_named}, DataTypes{key_type, value_type}, true), getNestedDataType());
    return SerializationMap::create(key_serialization, value_serialization, key_type, value_type, nested_serialization, settings.map_serialization_version);
}

bool DataTypeMap::equals(const IDataType & rhs) const
{
    if (!typeidEquals(typeid(rhs), typeid(*this)))
        return false;

    const DataTypeMap & rhs_map = static_cast<const DataTypeMap &>(rhs);
    return nested->equals(*rhs_map.nested);
}

bool DataTypeMap::isValidKeyType(DataTypePtr key_type)
{
    return !isNullableOrLowCardinalityNullable(key_type);
}

DataTypePtr DataTypeMap::getNestedTypeWithUnnamedTuple() const
{
    const auto & from_array = assert_cast<const DataTypeArray &>(*nested);
    const auto & from_tuple = assert_cast<const DataTypeTuple &>(*from_array.getNestedType());
    return make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(from_tuple.getElements()));
}

DataTypePtr DataTypeMap::getNestedDataType() const
{
    return assert_cast<const DataTypeArray &>(*nested).getNestedType();
}

void DataTypeMap::updateHashImpl(SipHash & hash) const
{
    key_type->updateHash(hash);
    value_type->updateHash(hash);
}

DataTypePtr DataTypeMap::doCloneWithChildren(const DataTypes & new_children) const
{
    return make_intrusive<DataTypeMap>(new_children[0], new_children[1]);
}

std::optional<DataTypeMap::ParsedDynamicSubcolumn> DataTypeMap::tryParseSubcolumnKey(std::string_view subcolumn_name) const
{
    bool exists_only = false;
    std::string_view serialized_key;
    if (subcolumn_name.starts_with(KEY_SUBCOLUMN_PREFIX))
    {
        serialized_key = subcolumn_name.substr(KEY_SUBCOLUMN_PREFIX.size());
    }
    else if (subcolumn_name.starts_with(EXISTS_SUBCOLUMN_PREFIX))
    {
        exists_only = true;
        serialized_key = subcolumn_name.substr(EXISTS_SUBCOLUMN_PREFIX.size());
    }
    else
    {
        return std::nullopt;
    }

    auto key_column = key_type->createColumn();
    ReadBufferFromString buf(serialized_key);
    if (!key_type->getDefaultSerialization()->tryDeserializeWholeText(*key_column, buf, getDefaultFormatSettings()) || !buf.eof())
        return std::nullopt;

    return ParsedDynamicSubcolumn{std::move(key_column), exists_only};
}

bool DataTypeMap::canResolveDynamicSubcolumn(std::string_view subcolumn_name) const
{
    return tryParseSubcolumnKey(subcolumn_name).has_value();
}

/// Resolves a dynamic subcolumn like `m.key_<k>` (key value) or `m.exists_<k>` (key presence,
/// reading only keys without values) by parsing the key from the subcolumn name, creating a
/// `SerializationMapKeyValue` that reads the bucket of the key (or all buckets when the key
/// has a float zero or a `JSON`/`Dynamic` value), and optionally pre-extracting from an existing column.
std::unique_ptr<IDataType::SubcolumnInfo> DataTypeMap::getDynamicSubcolumnInfo(std::string_view subcolumn_name, const SubstreamData & data, size_t /*initial_array_level*/, bool throw_if_null) const
{
    /// Only subcolumns of the form `key_<serialized_key>` or `exists_<serialized_key>` are supported.
    auto parsed = tryParseSubcolumnKey(subcolumn_name);
    if (!parsed)
    {
        if (throw_if_null)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Type {} doesn't have subcolumn {}", getName(), subcolumn_name);
        return nullptr;
    }

    auto & [key_column, exists_only] = *parsed;

    /// Create a serialization that reads the bucket containing the requested key.
    auto map_serialization_ptr = removeNamedSerialization(data.serialization);
    const auto & map_serialization = removeNamedSerializationAndCast<SerializationMap>(map_serialization_ptr);
    const auto map_version = map_serialization.getMapSerializationVersion();

    /// The bucket of a key is the hash of its bits. The two zeros are equal, but their bits differ,
    /// so the other zero may be in another bucket. A key with a float zero at any depth, e.g. in a `Tuple`
    /// or in a path of a `JSON`, reads all buckets. So does a key with a `JSON` or `Dynamic` value:
    /// older versions put such keys into buckets by another hash of them.
    bool read_whole_map = map_version == MergeTreeMapSerializationVersion::WITH_BUCKETS
        && (key_type->hasDynamicStructure() || anyFieldSatisfies((*key_column)[0], isFloatZeroField));

    SerializationPtr subcolumn_serialization;
    DataTypePtr result_type;
    if (exists_only)
    {
        auto keys_array_serialization = SerializationArray::create(
            SerializationNamed::create(map_serialization.getKeySerialization(), "keys", ISerialization::Substream::TupleElement),
            key_type);
        if (read_whole_map)
            keys_array_serialization = SerializationMapKeysOrValues::create(keys_array_serialization, map_version);
        subcolumn_serialization = SerializationMapKeyValue::create(
            SerializationNumber<UInt8>::create(),
            keys_array_serialization,
            map_version,
            key_column->getPtr(),
            make_intrusive<DataTypeArray>(key_type),
            read_whole_map,
            /*exists_only_=*/ true);
        result_type = make_intrusive<DataTypeUInt8>();
    }
    else
    {
        subcolumn_serialization = SerializationMapKeyValue::create(
            map_serialization.getValueSerialization(),
            read_whole_map ? map_serialization_ptr : map_serialization.getNestedSerialization(),
            map_version,
            key_column->getPtr(),
            read_whole_map ? getPtr() : nested,
            read_whole_map,
            /*exists_only_=*/ false);
        result_type = value_type;
    }

    auto res = std::make_unique<SubcolumnInfo>();
    res->data = SubstreamData(std::move(subcolumn_serialization)).withType(std::move(result_type));

    res->substreams_path.emplace_back(exists_only ? ISerialization::Substream::MapKeyExists : ISerialization::Substream::MapKeyValue);
    res->substreams_path.back().name_of_substream = subcolumn_name;

    /// If a column is available, pre-extract the values or presence flags for the requested key.
    if (data.column)
    {
        const auto & column_map = assert_cast<const ColumnMap &>(*data.column);
        if (exists_only)
        {
            auto exists_column = ColumnUInt8::create();
            extractKeyExistsFromMap(*column_map.getNestedColumnPtr(), *key_column->getPtr(), *exists_column, 0, data.column->size());
            res->data.column = std::move(exists_column);
        }
        else
        {
            auto value_column = value_type->createColumn();
            extractKeyValueFromMap(*column_map.getNestedColumnPtr(), *key_column->getPtr(), *value_column, 0, data.column->size());
            res->data.column = std::move(value_column);
        }
    }

    return res;
}

static DataTypePtr create(const ASTPtr & arguments)
{
    if (!arguments || arguments->children.size() != 2)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Map data type family must have two arguments: key and value types");

    DataTypes nested_types;
    nested_types.reserve(arguments->children.size());

    for (const ASTPtr & child : arguments->children)
        nested_types.emplace_back(DataTypeFactory::instance().get(child));

    return make_intrusive<DataTypeMap>(nested_types);
}


void registerDataTypeMap(DataTypeFactory & factory)
{
    factory.registerDataType("Map", create, DataTypeFactory::Case::Sensitive, Documentation{
            .description = R"DOCS_MD(
Data type `Map(K, V)` stores key-value pairs. It can also be written as `MAP(K, V)`.

Unlike other databases, maps are not unique in ClickHouse, i.e. a map can contain two elements with the same key.
(The reason for that is that maps are internally implemented as `Array(Tuple(K, V))`.)

You can use syntax `m[k]` to obtain the value for key `k` in map `m`.
Also, `m[k]` scans the map, i.e. the runtime of the operation is linear in the size of the map.

**Parameters**

- `K` — The type of the Map keys. Arbitrary type except [Nullable](/reference/data-types/nullable) and [LowCardinality](/reference/data-types/lowcardinality) nested with [Nullable](/reference/data-types/nullable) types.
- `V` — The type of the Map values. Arbitrary type.

**Examples**

Create a table with a column of type map:

```sql title="Query"
CREATE TABLE tab (m Map(String, UInt64)) ENGINE=Memory;
INSERT INTO tab VALUES ({'key1':1, 'key2':10}), ({'key1':2,'key2':20}), ({'key1':3,'key2':30});
```

To select `key2` values:

```sql title="Query"
SELECT m['key2'] FROM tab;
```

```text title="Response"
┌─arrayElement(m, 'key2')─┐
│                      10 │
│                      20 │
│                      30 │
└─────────────────────────┘
```

If the requested key `k` is not contained in the map, `m[k]` returns the value type's default value, e.g. `0` for integer types and `''` for string types.
To check whether a key exists in a map, you can use function [mapContains](/reference/functions/regular-functions/tuple-map-functions#mapContainsKey).

```sql title="Query"
CREATE TABLE tab (m Map(String, UInt64)) ENGINE=Memory;
INSERT INTO tab VALUES ({'key1':100}), ({});
SELECT m['key1'] FROM tab;
```

```text title="Response"
┌─arrayElement(m, 'key1')─┐
│                     100 │
│                       0 │
└─────────────────────────┘
```

## Converting Tuple to Map {#converting-tuple-to-map}

Values of type `Tuple()` can be cast to values of type `Map()` using function [CAST](/reference/functions/regular-functions/type-conversion-functions#CAST):

**Example**

```sql title="Query"
SELECT CAST(([1, 2, 3], ['Ready', 'Steady', 'Go']), 'Map(UInt8, String)') AS map;
```

```text title="Response"
┌─map───────────────────────────┐
│ {1:'Ready',2:'Steady',3:'Go'} │
└───────────────────────────────┘
```

## Reading subcolumns of Map {#reading-subcolumns-of-map}

To avoid reading the entire map, you can use subcolumns `keys`, `values`, and `exists_<serialized_key>` in some cases.

`exists_<serialized_key>` is a read-only `UInt8` dynamic subcolumn that returns `1` if the map contains the key encoded by `<serialized_key>` (using the key type's default text serialization) and `0` otherwise — including returning `1` when the key is present with the value type's default value. Reading `exists_<serialized_key>` reads only the key streams and skips map values.

**Example**

```sql title="Query"
CREATE TABLE tab (m Map(String, UInt64)) ENGINE = Memory;
INSERT INTO tab VALUES (map('key1', 0, 'key2', 2, 'key3', 3));

SELECT m.keys FROM tab; --     same as mapKeys(m)
SELECT m.values FROM tab; --   same as mapValues(m)
SELECT m.exists_key1, m.exists_missing FROM tab;
```

```text title="Response"
┌─m.keys─────────────────┐
│ ['key1','key2','key3'] │
└────────────────────────┘

┌─m.values─┐
│ [0,2,3]  │
└──────────┘

┌─m.exists_key1─┬─m.exists_missing─┐
│             1 │                0 │
└───────────────┴──────────────────┘
```

## Bucketed Map Serialization in MergeTree {#bucketed-map-serialization}

By default, a `Map` column in MergeTree is stored as a single `Array(Tuple(K, V))` stream.
Reading a single key with `m['key']` requires scanning the entire column — every key-value pair for every row — even if only one key is needed.
For maps with many distinct keys this becomes a bottleneck.

Bucketed serialization (`with_buckets`) splits the key-value pairs into multiple independent substreams (buckets) by hashing the key.
When a query accesses `m['key']`, only the bucket that contains that key is read from disk, skipping all other buckets.

### Enabling Bucketed Serialization {#enabling-bucketed-serialization}

```sql
CREATE TABLE tab (id UInt64, m Map(String, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    map_serialization_version = 'with_buckets',
    max_buckets_in_map = 32,
    map_buckets_strategy = 'sqrt';
```

To avoid slowing down inserts, you can keep `basic` serialization for zero-level parts (created during `INSERT`) and only use `with_buckets` for merged parts:

```sql
CREATE TABLE tab (id UInt64, m Map(String, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'basic',
    max_buckets_in_map = 32,
    map_buckets_strategy = 'sqrt';
```

### How It Works {#how-it-works}

When a data part is written with `with_buckets` serialization:

1. The average number of keys per row is computed from the block statistics.
2. The number of buckets is determined by the configured strategy (see [Settings](#bucketed-map-settings)).
3. Each key-value pair is assigned to a bucket by hashing the key: `bucket = hash(key) % num_buckets`.
4. Each bucket is stored as an independent substream with its own keys, values, and offsets.
5. A `buckets_info` metadata stream records the bucket count and statistics.

When a query reads a specific key (`m['key']`), the optimizer rewrites the expression to a key subcolumn (`m.key_<serialized_key>`).
The serialization layer computes which bucket the requested key belongs to and reads only that single bucket from disk.
This rewrite happens only for tables that use `with_buckets` serialization: with `basic` serialization reading a key subcolumn
reads the whole `Map` anyway.

Similarly, for constant-key presence checks (`mapContains`, `mapContainsKey`, `has`, and `notHas`) on direct `MergeTree` tables with `with_buckets` serialization and `optimize_functions_to_subcolumns = 1`, the optimizer rewrites the predicate to `m.exists_<serialized_key>` (or `not(m.exists_<serialized_key>)`), reading only the target bucket's keys and offsets streams without reading values or `bucket_indexes`. The rewrite falls back to `m.keys` for non-constant keys, `NULL` or `NaN` needles, `Variant`/`Dynamic`/`JSON` or non-round-trip keys, wrapper storages (such as `Merge`, `Buffer`, `Alias`, or materialized views), or when `m.keys` is referenced by a key or skipping index. When `exists_<serialized_key>` is read explicitly for a floating-point zero (`0.0`/`-0.0`) or `Dynamic`/`JSON` key on a `with_buckets` part, keys are scanned across all buckets without reading values.

When the full map is read (e.g., `SELECT m`), all buckets are read and reassembled into the original map. This is slower than `basic` serialization due to the overhead of reading and merging multiple substreams.

A `Map` whose key type contains `JSON` or `Dynamic` is always written in one bucket, and a lookup of one of its keys reads the whole map.

<Note>
Since version 26.8, `with_buckets` serialization preserves the original key order: an additional `bucket_indexes` substream records which bucket every key-value pair was taken from, so the map is reassembled in the order it was written instead of in bucket order.

Parts written by earlier versions do not contain that substream. Their maps are still reassembled in bucket order, and the original key order cannot be restored for them because it was never stored on disk — rewriting such a part (by a merge or `OPTIMIZE FINAL`) freezes the bucket order it currently has instead of recovering the insertion order. With `basic` serialization, the key order from inserted maps has always been preserved.
</Note>

The bucket count can vary between parts. When parts with different bucket counts are merged, the new part's bucket count is recalculated from the merged statistics. Parts with `basic` and `with_buckets` serialization can coexist in the same table and are merged transparently.

### Settings {#bucketed-map-settings}

| Setting | Default | Description |
|---------|---------|-------------|
| `map_serialization_version` | `basic` | Serialization format for `Map` columns. `basic` stores as a single array stream. `with_buckets` splits keys into buckets for faster single-key reads. |
| `map_serialization_version_for_zero_level_parts` | `basic` | Serialization format for zero-level parts (created by `INSERT`). Allows keeping `basic` for inserts to avoid write overhead, while merged parts use `with_buckets`. |
| `max_buckets_in_map` | `32` | Upper bound on the number of buckets. The actual count depends on `map_buckets_strategy`. The maximum allowed value is 256. |
| `map_buckets_strategy` | `sqrt` | Strategy for computing bucket count from average map size: `constant` — always use `max_buckets_in_map`; `sqrt` — use `round(coefficient * sqrt(avg_size))`; `linear` — use `round(coefficient * avg_size)`. Result is clamped to `[1, max_buckets_in_map]`. |
| `map_buckets_coefficient` | `1.0` | Multiplier for `sqrt` and `linear` strategies. Ignored when strategy is `constant`. |
| `map_buckets_min_avg_size` | `32` | Minimum average keys per row to enable bucketing. If the average is below this threshold, a single bucket is used regardless of other settings. Set to `0` to disable the threshold. |

### Performance Trade-offs {#performance-trade-offs}

The following table summarizes the performance impact of `with_buckets` compared to `basic` serialization at various map sizes (10 to 10,000 keys per row). The bucket count was determined by the `sqrt` strategy capped at 32. The exact numbers depend on key/value types, data distribution, and hardware.

| Operation | 10 keys | 100 keys | 1,000 keys | 10,000 keys | Notes |
|-----------|---------|----------|------------|-------------|-------|
| **Single key lookup** (`m['key']`) | 1.6–3.2x faster | 4.5–7.7x faster | 16–39x faster | 21–49x faster | Reads only one bucket instead of the entire column. |
| **5 key lookups** | ~1x | 1.5–3.1x faster | 2.9–8.3x faster | 4.5–6.7x faster | Each key reads its own bucket; some buckets may overlap. |
| **PREWHERE** (`SELECT m WHERE m['key'] = ...`) | 1.5–3.0x faster | 2.9–7.3x faster | 5.3–31x faster | 20–45x faster | PREWHERE filter reads only one bucket; full map read only for matching rows. Speedup depends on selectivity — fewer matching granules means less full-map I/O. |
| **Full map scan** (`SELECT m`) | ~2x slower | ~2x slower | ~2x slower | ~2x slower | Must read and reassemble all buckets. |
| **INSERT** | 1.5–2.5x slower | 1.5–2.5x slower | 1.5–2.5x slower | 1.5–2.5x slower | Overhead of hashing keys and writing to multiple substreams. |

### Recommendations {#recommendations}

- **Small maps (< 32 keys on average):** Keep `basic` serialization. The overhead of bucketing is not justified for small maps. The default `map_buckets_min_avg_size = 32` enforces this automatically.
- **Medium maps (32–100 keys):** Use `with_buckets` with `sqrt` strategy if queries frequently access individual keys. The speedup is 4–8x for single-key lookups.
- **Large maps (100+ keys):** Use `with_buckets`. Single-key lookups are 16–49x faster. Consider `map_serialization_version_for_zero_level_parts = 'basic'` to keep insert speed close to the baseline.
- **Full map scans dominate the workload:** Keep `basic`. Bucketed serialization adds ~2x overhead for full scans.
- **Mixed workload (some key lookups, some full scans):** Use `with_buckets` with zero-level parts set to `basic`. The `PREWHERE` optimization reads only the relevant bucket for the filter, then reads the full map only for matching rows, giving a significant net speedup.

### Alternative Approaches {#map-alternatives}

If bucketed `Map` serialization does not fit your use case, there are two alternative approaches for improving key-level access performance:

#### Using the JSON Data Type {#using-the-json-data-type}

The [JSON](/reference/data-types/newjson) data type stores each frequent path as a separate dynamic subcolumn. Paths that exceed the `max_dynamic_paths` limit go into a [shared data structure](/reference/data-types/newjson#shared-data-structure), which can use `advanced` serialization for optimized single-path reads. See the [blog post](https://clickhouse.com/blog/json-data-type-gets-even-better) for a detailed overview of the `advanced` serialization.

| Aspect             | `Map` with buckets                                                                             | `JSON`                                                                                                                                                           |
|--------------------|------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Single key read    | Reads one bucket (may contain other keys). All key-value pairs in the bucket are deserialized. | Frequent paths are read directly from dynamic subcolumns. Infrequent paths go to shared data; with `advanced` serialization, only the exact path's data is read. |
| Value types        | All values share the same type `V`                                                             | Each path can have its own type. Paths without a type hint use `Dynamic`.                                                                                        |
| Skip index support | Works with some index types created on `mapKeys`/`mapValues`                                   | Skip indexes can only be created on specific path subcolumns, not on all paths/values at once.                                                                   |
| Full column read   | ~2x slower than `basic` due to bucket reassembly                                               | Overhead from `Dynamic` type encoding and path reconstruction.                                                                                                   |
| Storage overhead   | Minimal additional metadata                                                                    | Higher due to `Dynamic` type encoding, path name storage, and additional metadata in `advanced` serialization.                                                   |
| Schema flexibility | Fixed key and value types at table creation                                                    | Fully dynamic — keys and value types can vary per row. Typed path hints can be declared for known paths.                                                         |

Use `JSON` when different keys need different value types, when the set of keys varies significantly across rows, or when frequently accessed keys are known in advance and can be declared as typed paths for direct subcolumn access.

#### Manual Sharding into Multiple Map Columns {#manual-sharding-into-multiple-map-columns}

You can manually split a single `Map` into multiple columns by key hash at the application level:

```sql
CREATE TABLE tab (
    id UInt64,
    m0 Map(String, UInt64),
    m1 Map(String, UInt64),
    m2 Map(String, UInt64),
    m3 Map(String, UInt64)
) ENGINE = MergeTree ORDER BY id;
```

During insertion, route each key-value pair to the column `m{hash(key) % 4}`. During queries, read from the specific column: `m{hash('target_key') % 4}['target_key']`.

| Aspect | `Map` with buckets | Manual sharding |
|--------|-------------------|-----------------|
| Ease of use | Transparent — handled by the storage engine | Requires application-level routing logic for inserts and selects |
| Vertical merge | Not supported — all buckets belong to one column | Supported — each `Map` column is an independent column and can be merged vertically |
| Schema changes | Bucket count adapts automatically per part | Changing the number of shards requires rewriting data or adding new columns |
| Query syntax | `m['key']` works directly | Must compute the correct column: `m0['key']`, `m1['key']`, etc. |
| Bucket granularity | Per-part, adapts to data statistics | Fixed at table creation |

Manual sharding is beneficial when vertical merges are important for reducing memory usage during merges of tables with many columns, or when the number of shards must be fixed and controlled explicitly. For most use cases, automatic bucketed serialization is simpler and sufficient.

**See Also**

- [map()](/reference/functions/regular-functions/tuple-map-functions#map) function
- [CAST()](/reference/functions/regular-functions/type-conversion-functions#CAST) function
- [-Map combinator for Map datatype](/reference/functions/aggregate-functions/combinators#-map)

## Related content {#related-content}

- Blog: [Building an Observability Solution with ClickHouse - Part 2 - Traces](https://clickhouse.com/blog/storing-traces-and-spans-open-telemetry-in-clickhouse)
)DOCS_MD",
            .syntax = "Map(K, V)",
            .examples = {},
            .related = {"Array", "Tuple"},
        });
}

}
