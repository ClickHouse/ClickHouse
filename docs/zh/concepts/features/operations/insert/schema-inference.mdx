---
description: '介绍 ClickHouse 中从输入数据自动推断 schema 的页面'
sidebarTitle: 'Schema 推断'
slug: /concepts/features/operations/insert/schema-inference
title: '从输入数据自动推断 schema'
doc_type: 'reference'
---

对于几乎所有受支持的[输入格式](/zh/reference/formats/index)，ClickHouse 都能自动确定输入数据的结构。
本文将介绍何时会使用 schema 推断、schema 推断在不同输入格式下如何工作，以及可通过哪些设置对其进行控制。

## 用法 {#usage}

当 ClickHouse 需要读取特定数据格式的数据，但其结构未知时，就会使用 schema 推断。

## 表函数 [file](/zh/reference/functions/table-functions/file)、[s3](/zh/reference/functions/table-functions/s3)、[url](/zh/reference/functions/table-functions/url)、[hdfs](/zh/reference/functions/table-functions/hdfs)、[azureBlobStorage](/zh/reference/functions/table-functions/azureBlobStorage) {#table-functions-file-s3-url-hdfs-azureblobstorage}

这些表函数支持可选参数 `structure`，用于指定输入数据的结构。如果未指定该参数，或将其设置为 `auto`，则会根据数据自动推断结构。

**示例：**

假设 `user_files` 目录中有一个 JSONEachRow 格式的文件 `hobbies.jsonl`，内容如下：

```json
{"id" :  1, "age" :  25, "name" :  "Josh", "hobbies" :  ["football", "cooking", "music"]}
{"id" :  2, "age" :  19, "name" :  "Alan", "hobbies" :  ["tennis", "art"]}
{"id" :  3, "age" :  32, "name" :  "Lana", "hobbies" :  ["fitness", "reading", "shopping"]}
{"id" :  4, "age" :  47, "name" :  "Brayan", "hobbies" :  ["movies", "skydiving"]}
```

无需指定数据结构，ClickHouse 即可读取这些数据：

```sql
SELECT * FROM file('hobbies.jsonl')
```

```response
┌─id─┬─age─┬─name───┬─hobbies──────────────────────────┐
│  1 │  25 │ Josh   │ ['football','cooking','music']   │
│  2 │  19 │ Alan   │ ['tennis','art']                 │
│  3 │  32 │ Lana   │ ['fitness','reading','shopping'] │
│  4 │  47 │ Brayan │ ['movies','skydiving']           │
└────┴─────┴────────┴──────────────────────────────────┘
```

注意：`JSONEachRow` 格式是根据文件扩展名 `.jsonl` 自动推断出来的。

可以使用 `DESCRIBE` 查询查看自动推断出的结构：

```sql
DESCRIBE file('hobbies.jsonl')
```

```response
┌─name────┬─type────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ id      │ Nullable(Int64)         │              │                    │         │                  │                │
│ age     │ Nullable(Int64)         │              │                    │         │                  │                │
│ name    │ Nullable(String)        │              │                    │         │                  │                │
│ hobbies │ Array(Nullable(String)) │              │                    │         │                  │                │
└─────────┴─────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

## 表引擎 [File](/zh/reference/engines/table-engines/special/file)、[S3](/zh/reference/engines/table-engines/integrations/s3)、[URL](/zh/reference/engines/table-engines/special/url)、[HDFS](/zh/reference/engines/table-engines/integrations/hdfs)、[azureBlobStorage](/zh/reference/engines/table-engines/integrations/azureBlobStorage) {#table-engines-file-s3-url-hdfs-azureblobstorage}

如果 `CREATE TABLE` 查询中未指定列，表的结构将根据数据自动推断。

**示例：**

以文件 `hobbies.jsonl` 为例。我们可以基于该文件中的数据创建一个使用 `File` 引擎的表：

```sql
CREATE TABLE hobbies ENGINE=File(JSONEachRow, 'hobbies.jsonl')
```

```response
Ok.
```

```sql
SELECT * FROM hobbies
```

```response
┌─id─┬─age─┬─name───┬─hobbies──────────────────────────┐
│  1 │  25 │ Josh   │ ['football','cooking','music']   │
│  2 │  19 │ Alan   │ ['tennis','art']                 │
│  3 │  32 │ Lana   │ ['fitness','reading','shopping'] │
│  4 │  47 │ Brayan │ ['movies','skydiving']           │
└────┴─────┴────────┴──────────────────────────────────┘
```

```sql
DESCRIBE TABLE hobbies
```

```response
┌─name────┬─type────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ id      │ Nullable(Int64)         │              │                    │         │                  │                │
│ age     │ Nullable(Int64)         │              │                    │         │                  │                │
│ name    │ Nullable(String)        │              │                    │         │                  │                │
│ hobbies │ Array(Nullable(String)) │              │                    │         │                  │                │
└─────────┴─────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

## clickhouse-local {#clickhouse-local}

`clickhouse-local` 有一个可选参数 `-S/--structure`，用于指定输入数据的结构。如果未指定该参数或将其设置为 `auto`，则会根据数据自动推断结构。

**示例：**

以文件 `hobbies.jsonl` 为例。我们可以使用 `clickhouse-local` 查询该文件中的数据：

```shell
clickhouse-local --file='hobbies.jsonl' --table='hobbies' --query='DESCRIBE TABLE hobbies'
```

```response
id    Nullable(Int64)
age    Nullable(Int64)
name    Nullable(String)
hobbies    Array(Nullable(String))
```

```shell
clickhouse-local --file='hobbies.jsonl' --table='hobbies' --query='SELECT * FROM hobbies'
```

```response
1    25    Josh    ['football','cooking','music']
2    19    Alan    ['tennis','art']
3    32    Lana    ['fitness','reading','shopping']
4    47    Brayan    ['movies','skydiving']
```

## 使用插入目标表的结构 {#using-structure-from-insertion-table}

当使用表函数 `file/s3/url/hdfs` 向表中插入数据时，
可以选择直接使用插入目标表的结构，而不是从数据中提取结构。
由于 schema 推断可能需要一定时间，这样做可以提升插入性能。此外，如果表的 schema 已经过优化，这一做法也很有用，
因为这样就不会进行任何类型转换。

专门的设置 [use&#95;structure&#95;from&#95;insertion&#95;table&#95;in&#95;table&#95;functions](/zh/reference/settings/session-settings/use#use_structure_from_insertion_table_in_table_functions)
用于控制此行为。它有 3 个可选值：

* 0 - 表函数从数据中提取结构。
* 1 - 表函数使用插入目标表的结构。
* 2 - ClickHouse 自动判断是使用插入目标表的结构，还是使用 schema 推断。默认值。

**示例 1：**

创建表 `hobbies1`，其结构如下：

```sql
CREATE TABLE hobbies1
(
    `id` UInt64,
    `age` UInt8,
    `name` String,
    `hobbies` Array(String)
)
ENGINE = MergeTree
ORDER BY id;
```

然后从文件 `hobbies.jsonl` 中插入数据：

```sql
INSERT INTO hobbies1 SELECT * FROM file(hobbies.jsonl)
```

在这种情况下，文件中的所有列都会原样插入到表中，因此 ClickHouse 将直接使用插入目标表的结构，而不进行 schema 推断。

**示例 2：**

创建具有以下结构的表 `hobbies2`：

```sql
CREATE TABLE hobbies2
(
  `id` UInt64,
  `age` UInt8,
  `hobbies` Array(String)
)
  ENGINE = MergeTree
ORDER BY id;
```

然后从文件 `hobbies.jsonl` 中插入数据：

```sql
INSERT INTO hobbies2 SELECT id, age, hobbies FROM file(hobbies.jsonl)
```

在这种情况下，`SELECT` 查询中的所有列都存在于表中，因此 ClickHouse 会使用插入目标表的结构。
请注意，这仅适用于支持读取部分列子集的输入格式，例如 JSONEachRow、TSKV、Parquet 等 (因此对 TSV 格式等不适用) 。

**示例 3：**

我们创建一个结构如下的表 `hobbies3`：

```sql
CREATE TABLE hobbies3
(
  `identifier` UInt64,
  `age` UInt8,
  `hobbies` Array(String)
)
  ENGINE = MergeTree
ORDER BY identifier;
```

然后从文件 `hobbies.jsonl` 中插入数据：

```sql
INSERT INTO hobbies3 SELECT id, age, hobbies FROM file(hobbies.jsonl)
```

在这种情况下，`SELECT` 查询中使用了列 `id`，但该表中没有此列 (表中对应的列名为 `identifier`) 。
`SELECT` 查询中的列会按位置与表中的列进行匹配，因此 ClickHouse 仍会使用插入目标表的结构：文件中的列 `id` 将按列 `identifier` 的类型读取。

**示例 4：**

创建表 `hobbies4`，其结构如下：

```sql
CREATE TABLE hobbies4
(
  `id` UInt64,
  `any_hobby` Nullable(String)
)
  ENGINE = MergeTree
ORDER BY id;
```

然后从文件 `hobbies.jsonl` 中插入数据：

```sql
INSERT INTO hobbies4 SELECT id, empty(hobbies) ? NULL : hobbies[1] FROM file(hobbies.jsonl)
```

在这种情况下，`SELECT` 查询在将 `hobbies` 列插入表之前对其执行了一些操作，因此 ClickHouse 无法使用插入目标表的结构，而是会使用 schema 推断。

## Schema 推断缓存 {#schema-inference-cache}

对于大多数输入格式，schema 推断需要读取部分数据来确定其结构，这一过程可能会耗费一定时间。
为避免 ClickHouse 每次从同一文件读取数据时都重复推断相同的 schema，推断模式会被缓存；再次访问同一文件时，ClickHouse 将直接使用缓存中的 schema。

以下专用设置用于控制该缓存：

* `schema_inference_cache_max_elements_for_{file/s3/hdfs/url/azure}` - 对应表函数可缓存的 schema 的最大数量。默认值为 `4096`。这些设置需要在服务器配置中设置。
* `schema_inference_use_cache_for_{file,s3,hdfs,url,azure}` - 用于开启/关闭 schema 推断缓存。这些设置可以在查询中使用。

修改数据或更改格式设置都可能导致文件的 schema 发生变化。
因此，schema 推断缓存通过文件来源、格式名称、所用的格式设置以及文件的最后修改时间来标识 schema。

说明：在 `url` 表函数中通过 url 访问的某些文件可能不包含最后修改时间信息；针对这种情况，提供了专用设置
`schema_inference_cache_require_modification_time_for_url`。禁用此设置后，对于此类文件，即使没有最后修改时间，也可以使用缓存中的 schema。

此外，系统表 [schema&#95;inference&#95;cache](/zh/reference/system-tables/schema_inference_cache) 包含缓存中当前的所有 schema；系统查询 `SYSTEM CLEAR SCHEMA CACHE [FOR File/S3/URL/HDFS]`
则可用于清理所有数据源或特定数据源的模式缓存。

**示例：**

下面我们尝试推断 s3 中样本数据集 `github-2022.ndjson.gz` 的结构，并观察 schema 推断缓存的工作方式：

```sql
DESCRIBE TABLE s3('https://datasets-documentation.s3.eu-west-3.amazonaws.com/github/github-2022.ndjson.gz', NOSIGN)
```

```response
┌─name───────┬─type─────────────────────────────────────────┐
│ type       │ Nullable(String)                             │
│ actor      │ Tuple(                                      ↴│
│            │↳    avatar_url Nullable(String),            ↴│
│            │↳    display_login Nullable(String),         ↴│
│            │↳    id Nullable(Int64),                     ↴│
│            │↳    login Nullable(String),                 ↴│
│            │↳    url Nullable(String))                    │
│ repo       │ Tuple(                                      ↴│
│            │↳    id Nullable(Int64),                     ↴│
│            │↳    name Nullable(String),                  ↴│
│            │↳    url Nullable(String))                    │
│ created_at │ Nullable(String)                             │
│ payload    │ Tuple(                                      ↴│
│            │↳    action Nullable(String),                ↴│
│            │↳    distinct_size Nullable(Int64),          ↴│
│            │↳    pull_request Tuple(                     ↴│
│            │↳        author_association Nullable(String),↴│
│            │↳        base Tuple(                         ↴│
│            │↳            ref Nullable(String),           ↴│
│            │↳            sha Nullable(String)),          ↴│
│            │↳        head Tuple(                         ↴│
│            │↳            ref Nullable(String),           ↴│
│            │↳            sha Nullable(String)),          ↴│
│            │↳        number Nullable(Int64),             ↴│
│            │↳        state Nullable(String),             ↴│
│            │↳        title Nullable(String),             ↴│
│            │↳        updated_at Nullable(String),        ↴│
│            │↳        user Tuple(                         ↴│
│            │↳            login Nullable(String))),       ↴│
│            │↳    ref Nullable(String),                   ↴│
│            │↳    ref_type Nullable(String),              ↴│
│            │↳    size Nullable(Int64))                    │
└────────────┴──────────────────────────────────────────────┘
5 rows in set. Elapsed: 0.601 sec.
```

```sql
DESCRIBE TABLE s3('https://datasets-documentation.s3.eu-west-3.amazonaws.com/github/github-2022.ndjson.gz', NOSIGN)
```

```response
┌─name───────┬─type─────────────────────────────────────────┐
│ type       │ Nullable(String)                             │
│ actor      │ Tuple(                                      ↴│
│            │↳    avatar_url Nullable(String),            ↴│
│            │↳    display_login Nullable(String),         ↴│
│            │↳    id Nullable(Int64),                     ↴│
│            │↳    login Nullable(String),                 ↴│
│            │↳    url Nullable(String))                    │
│ repo       │ Tuple(                                      ↴│
│            │↳    id Nullable(Int64),                     ↴│
│            │↳    name Nullable(String),                  ↴│
│            │↳    url Nullable(String))                    │
│ created_at │ Nullable(String)                             │
│ payload    │ Tuple(                                      ↴│
│            │↳    action Nullable(String),                ↴│
│            │↳    distinct_size Nullable(Int64),          ↴│
│            │↳    pull_request Tuple(                     ↴│
│            │↳        author_association Nullable(String),↴│
│            │↳        base Tuple(                         ↴│
│            │↳            ref Nullable(String),           ↴│
│            │↳            sha Nullable(String)),          ↴│
│            │↳        head Tuple(                         ↴│
│            │↳            ref Nullable(String),           ↴│
│            │↳            sha Nullable(String)),          ↴│
│            │↳        number Nullable(Int64),             ↴│
│            │↳        state Nullable(String),             ↴│
│            │↳        title Nullable(String),             ↴│
│            │↳        updated_at Nullable(String),        ↴│
│            │↳        user Tuple(                         ↴│
│            │↳            login Nullable(String))),       ↴│
│            │↳    ref Nullable(String),                   ↴│
│            │↳    ref_type Nullable(String),              ↴│
│            │↳    size Nullable(Int64))                    │
└────────────┴──────────────────────────────────────────────┘

5 rows in set. Elapsed: 0.059 sec.
```

可以看到，第二个查询几乎是瞬间完成的。

接下来，我们尝试修改一些可能影响推断模式的设置：

```sql
DESCRIBE TABLE s3('https://datasets-documentation.s3.eu-west-3.amazonaws.com/github/github-2022.ndjson.gz', NOSIGN)
SETTINGS input_format_json_try_infer_named_tuples_from_objects=0, input_format_json_read_objects_as_strings = 1

┌─name───────┬─type─────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ type       │ Nullable(String) │              │                    │         │                  │                │
│ actor      │ Nullable(String) │              │                    │         │                  │                │
│ repo       │ Nullable(String) │              │                    │         │                  │                │
│ created_at │ Nullable(String) │              │                    │         │                  │                │
│ payload    │ Nullable(String) │              │                    │         │                  │                │
└────────────┴──────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘

5 rows in set. Elapsed: 0.611 sec
```

可以看到，对于同一个文件，并未使用缓存中的 schema，因为可能影响推断模式的设置已被更改。

我们来查看一下 `system.schema_inference_cache` 表的内容：

```sql
SELECT schema, format, source FROM system.schema_inference_cache WHERE storage='S3'
```

```response
┌─schema──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┬─format─┬─source───────────────────────────────────────────────────────────────────────────────────────────────────┐
│ type Nullable(String), actor Tuple(avatar_url Nullable(String), display_login Nullable(String), id Nullable(Int64), login Nullable(String), url Nullable(String)), repo Tuple(id Nullable(Int64), name Nullable(String), url Nullable(String)), created_at Nullable(String), payload Tuple(action Nullable(String), distinct_size Nullable(Int64), pull_request Tuple(author_association Nullable(String), base Tuple(ref Nullable(String), sha Nullable(String)), head Tuple(ref Nullable(String), sha Nullable(String)), number Nullable(Int64), state Nullable(String), title Nullable(String), updated_at Nullable(String), user Tuple(login Nullable(String))), ref Nullable(String), ref_type Nullable(String), size Nullable(Int64)) │ NDJSON │ datasets-documentation.s3.eu-west-3.amazonaws.com443/datasets-documentation/github/github-2022.ndjson.gz │
│ type Nullable(String), actor Nullable(String), repo Nullable(String), created_at Nullable(String), payload Nullable(String)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 │ NDJSON │ datasets-documentation.s3.eu-west-3.amazonaws.com443/datasets-documentation/github/github-2022.ndjson.gz │
└─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┴────────┴──────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

可以看到，同一个文件得到了两种不同的 schema。

我们可以通过系统查询清除模式缓存：

```sql
SYSTEM CLEAR SCHEMA CACHE FOR S3
```

```response
Ok.
```

```sql
SELECT count() FROM system.schema_inference_cache WHERE storage='S3'
```

```response
┌─count()─┐
│       0 │
└─────────┘
```

## 文本格式 {#text-formats}

对于文本格式，ClickHouse 会逐行读取数据，按照格式提取列值，
然后借助一些递归解析器和启发式方法来确定每个值的类型。schema 推断时从数据中读取的最大行数和最大字节数
分别由设置 `input_format_max_rows_to_read_for_schema_inference` (默认值为 25000) 和 `input_format_max_bytes_to_read_for_schema_inference` (默认值为 32Mb) 控制。
默认情况下，所有推断类型均为 [Nullable](/zh/reference/data-types/nullable)，但您可以通过设置 `schema_inference_make_columns_nullable` 来更改这一行为 (示例参见[设置](#settings-for-text-formats)部分) 。

### JSON 格式 {#json-formats}

在 JSON 格式中，ClickHouse 会按照 JSON 规范解析值，然后尝试为其推断最合适的数据类型。

下面我们来看看它的工作原理、可以推断出哪些类型，以及在 JSON 格式中可以使用哪些特定设置。

**示例**

本节及后续示例均使用 [format](/zh/reference/functions/table-functions/format) 表函数。

整数、浮点类型、布尔值、String：

```sql
DESC format(JSONEachRow, '{"int" : 42, "float" : 42.42, "string" : "Hello, World!"}');
```

```response
┌─name───┬─type──────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ int    │ Nullable(Int64)   │              │                    │         │                  │                │
│ float  │ Nullable(Float64) │              │                    │         │                  │                │
│ bool   │ Nullable(Bool)    │              │                    │         │                  │                │
│ string │ Nullable(String)  │              │                    │         │                  │                │
└────────┴───────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

日期、日期时间：

```sql
DESC format(JSONEachRow, '{"date" : "2022-01-01", "datetime" : "2022-01-01 00:00:00", "datetime64" : "2022-01-01 00:00:00.000"}')
```

```response
┌─name───────┬─type────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ date       │ Nullable(Date)          │              │                    │         │                  │                │
│ datetime   │ Nullable(DateTime)      │              │                    │         │                  │                │
│ datetime64 │ Nullable(DateTime64(9)) │              │                    │         │                  │                │
└────────────┴─────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

数组：

```sql
DESC format(JSONEachRow, '{"arr" : [1, 2, 3], "nested_arrays" : [[1, 2, 3], [4, 5, 6], []]}')
```

```response
┌─name──────────┬─type──────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ arr           │ Array(Nullable(Int64))        │              │                    │         │                  │                │
│ nested_arrays │ Array(Array(Nullable(Int64))) │              │                    │         │                  │                │
└───────────────┴───────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

如果数组中包含 `null`，ClickHouse 会使用其他数组元素的类型：

```sql
DESC format(JSONEachRow, '{"arr" : [null, 42, null]}')
```

```response
┌─name─┬─type───────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ arr  │ Array(Nullable(Int64)) │              │                    │         │                  │                │
└──────┴────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

如果数组包含不同类型的值，并且启用了设置 `input_format_json_infer_array_of_dynamic_from_array_of_different_types` (默认启用) ，则其类型将被推断为 `Array(Dynamic)`：

```sql
SET input_format_json_infer_array_of_dynamic_from_array_of_different_types=1;
DESC format(JSONEachRow, '{"arr" : [42, "hello", [1, 2, 3]]}');
```

```response
┌─name─┬─type───────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ arr  │ Array(Dynamic) │              │                    │         │                  │                │
└──────┴────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

命名元组：

启用设置 `input_format_json_try_infer_named_tuples_from_objects` 后，ClickHouse 会在 schema 推断过程中尝试从 JSON 对象推断出命名元组。
生成的命名元组将包含样本数据中所有对应 JSON 对象的全部元素。

```sql
SET input_format_json_try_infer_named_tuples_from_objects = 1;
DESC format(JSONEachRow, '{"obj" : {"a" : 42, "b" : "Hello"}}, {"obj" : {"a" : 43, "c" : [1, 2, 3]}}, {"obj" : {"d" : {"e" : 42}}}')
```

```response
┌─name─┬─type───────────────────────────────────────────────────────────────────────────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ obj  │ Tuple(a Nullable(Int64), b Nullable(String), c Array(Nullable(Int64)), d Tuple(e Nullable(Int64))) │              │                    │         │                  │                │
└──────┴────────────────────────────────────────────────────────────────────────────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

未命名元组：

如果禁用了设置 `input_format_json_infer_array_of_dynamic_from_array_of_different_types`，则在 JSON 格式中，包含不同类型元素的数组会被视为未命名元组。

```sql
SET input_format_json_infer_array_of_dynamic_from_array_of_different_types = 0;
DESC format(JSONEachRow, '{"tuple" : [1, "Hello, World!", [1, 2, 3]]}')
```

```response
┌─name──┬─type─────────────────────────────────────────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ tuple │ Tuple(Nullable(Int64), Nullable(String), Array(Nullable(Int64))) │              │                    │         │                  │                │
└───────┴──────────────────────────────────────────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

如果某些值为 `null` 或为空，则使用其他行中对应值的类型：

```sql
SET input_format_json_infer_array_of_dynamic_from_array_of_different_types=0;
DESC format(JSONEachRow, $$
                              {"tuple" : [1, null, null]}
                              {"tuple" : [null, "Hello, World!", []]}
                              {"tuple" : [null, null, [1, 2, 3]]}
                         $$)
```

```response
┌─name──┬─type─────────────────────────────────────────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ tuple │ Tuple(Nullable(Int64), Nullable(String), Array(Nullable(Int64))) │              │                    │         │                  │                │
└───────┴──────────────────────────────────────────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

Map：

在 JSON 中，所有值类型相同的对象可以读取为 Map 类型。
注意：仅当设置 `input_format_json_read_objects_as_strings` 和 `input_format_json_try_infer_named_tuples_from_objects` 均已禁用时，此功能才会生效。

```sql
SET input_format_json_read_objects_as_strings = 0, input_format_json_try_infer_named_tuples_from_objects = 0;
DESC format(JSONEachRow, '{"map" : {"key1" : 42, "key2" : 24, "key3" : 4}}')
```

```response
┌─name─┬─type─────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ map  │ Map(String, Nullable(Int64)) │              │                    │         │                  │                │
└──────┴──────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

嵌套复杂类型：

```sql
DESC format(JSONEachRow, '{"value" : [[[42, 24], []], {"key1" : 42, "key2" : 24}]}')
```

```response
┌─name──┬─type─────────────────────────────────────────────────────────────────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ value │ Tuple(Array(Array(Nullable(String))), Tuple(key1 Nullable(Int64), key2 Nullable(Int64))) │              │                    │         │                  │                │
└───────┴──────────────────────────────────────────────────────────────────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

如果数据中仅包含空值/空对象/空数组，导致 ClickHouse 无法确定某个键的类型，那么在启用了设置 `input_format_json_infer_incomplete_types_as_strings` 时将使用 `String` 类型，否则将抛出异常：

```sql
DESC format(JSONEachRow, '{"arr" : [null, null]}') SETTINGS input_format_json_infer_incomplete_types_as_strings = 1;
```

```response
┌─name─┬─type────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ arr  │ Array(Nullable(String)) │              │                    │         │                  │                │
└──────┴─────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

```sql
DESC format(JSONEachRow, '{"arr" : [null, null]}') SETTINGS input_format_json_infer_incomplete_types_as_strings = 0;
```

```response
Code: 652. DB::Exception: Received from localhost:9000. DB::Exception:
Cannot determine type for column 'arr' by first 1 rows of data,
most likely this column contains only Nulls or empty Arrays/Maps.
...
```

#### JSON 设置 {#json-settings}

##### input_format_json_try_infer_numbers_from_strings {#input_format_json_try_infer_numbers_from_strings}

启用此设置后，可从字符串值中推断出数值。

此设置默认禁用。

**示例：**

```sql
SET input_format_json_try_infer_numbers_from_strings = 1;
DESC format(JSONEachRow, $$
                              {"value" : "42"}
                              {"value" : "424242424242"}
                         $$)
```

```response
┌─name──┬─type────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ value │ Nullable(Int64) │              │                    │         │                  │                │
└───────┴─────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

##### input_format_json_try_infer_named_tuples_from_objects {#input_format_json_try_infer_named_tuples_from_objects}

启用此设置后，可以从 JSON 对象推断出命名元组。生成的命名元组将包含样本数据中所有对应 JSON 对象的全部元素。
当 JSON 数据不稀疏、数据样本能够涵盖所有可能的对象键时，此设置会很有用。

此设置默认启用。

**示例**

```sql title="Query"
SET input_format_json_try_infer_named_tuples_from_objects = 1;
DESC format(JSONEachRow, '{"obj" : {"a" : 42, "b" : "Hello"}}, {"obj" : {"a" : 43, "c" : [1, 2, 3]}}, {"obj" : {"d" : {"e" : 42}}}')
```

```response title="Response"
┌─name─┬─type───────────────────────────────────────────────────────────────────────────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ obj  │ Tuple(a Nullable(Int64), b Nullable(String), c Array(Nullable(Int64)), d Tuple(e Nullable(Int64))) │              │                    │         │                  │                │
└──────┴────────────────────────────────────────────────────────────────────────────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

```sql title="Query"
SET input_format_json_try_infer_named_tuples_from_objects = 1;
DESC format(JSONEachRow, '{"array" : [{"a" : 42, "b" : "Hello"}, {}, {"c" : [1,2,3]}, {"d" : "2020-01-01"}]}')
```

```markdown title="Response"
┌─name──┬─type────────────────────────────────────────────────────────────────────────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ array │ Array(Tuple(a Nullable(Int64), b Nullable(String), c Array(Nullable(Int64)), d Nullable(Date))) │              │                    │         │                  │                │
└───────┴─────────────────────────────────────────────────────────────────────────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

##### input_format_json_use_string_type_for_ambiguous_paths_in_named_tuples_inference_from_objects {#input_format_json_use_string_type_for_ambiguous_paths_in_named_tuples_inference_from_objects}

启用此设置后，从 JSON 对象推断命名元组时 (需启用 `input_format_json_try_infer_named_tuples_from_objects`) ，存在歧义的路径将使用 String 类型，而不是抛出异常。
这样即使存在歧义路径，也能将 JSON 对象读取为命名元组。

默认禁用。

**示例**

禁用此设置时：

```sql title="Query"
SET input_format_json_try_infer_named_tuples_from_objects = 1;
SET input_format_json_use_string_type_for_ambiguous_paths_in_named_tuples_inference_from_objects = 0;
DESC format(JSONEachRow, '{"obj" : {"a" : 42}}, {"obj" : {"a" : {"b" : "Hello"}}}');
```

```response title="Response"
Code: 636. DB::Exception: The table structure cannot be extracted from a JSONEachRow format file. Error:
Code: 117. DB::Exception: JSON objects have ambiguous data: in some objects path 'a' has type 'Int64' and in some - 'Tuple(b String)'. You can enable setting input_format_json_use_string_type_for_ambiguous_paths_in_named_tuples_inference_from_objects to use String type for path 'a'. (INCORRECT_DATA) (version 24.3.1.1).
You can specify the structure manually. (CANNOT_EXTRACT_TABLE_STRUCTURE)
```

启用该设置时：

```sql title="Query"
SET input_format_json_try_infer_named_tuples_from_objects = 1;
SET input_format_json_use_string_type_for_ambiguous_paths_in_named_tuples_inference_from_objects = 1;
DESC format(JSONEachRow, '{"obj" : "a" : 42}, {"obj" : {"a" : {"b" : "Hello"}}}');
SELECT * FROM format(JSONEachRow, '{"obj" : {"a" : 42}}, {"obj" : {"a" : {"b" : "Hello"}}}');
```

```response title="Response"
┌─name─┬─type──────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ obj  │ Tuple(a Nullable(String))     │              │                    │         │                  │                │
└──────┴───────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
┌─obj─────────────────┐
│ ('42')              │
│ ('{"b" : "Hello"}') │
└─────────────────────┘
```

##### input_format_json_read_objects_as_strings {#input_format_json_read_objects_as_strings}

启用此设置后，可以将嵌套 JSON 对象作为字符串读取。
使用此设置，无需借助 JSON 对象类型即可读取嵌套 JSON 对象。

此设置默认启用。

注意：仅当设置 `input_format_json_try_infer_named_tuples_from_objects` 处于禁用状态时，启用此设置才会生效。

```sql
SET input_format_json_read_objects_as_strings = 1, input_format_json_try_infer_named_tuples_from_objects = 0;
DESC format(JSONEachRow, $$
                             {"obj" : {"key1" : 42, "key2" : [1,2,3,4]}}
                             {"obj" : {"key3" : {"nested_key" : 1}}}
                         $$)
```

```response
┌─name─┬─type─────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ obj  │ Nullable(String) │              │                    │         │                  │                │
└──────┴──────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

##### input_format_json_read_numbers_as_strings {#input_format_json_read_numbers_as_strings}

启用此设置后，可将数值读取为字符串。

此设置默认启用。

**示例**

```sql
SET input_format_json_read_numbers_as_strings = 1;
DESC format(JSONEachRow, $$
                                {"value" : 1055}
                                {"value" : "unknown"}
                         $$)
```

```response
┌─name──┬─type─────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ value │ Nullable(String) │              │                    │         │                  │                │
└───────┴──────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

##### input_format_json_read_bools_as_numbers {#input_format_json_read_bools_as_numbers}

启用此设置后，可将布尔值作为数字读取。

此设置默认已启用。

**示例：**

```sql
SET input_format_json_read_bools_as_numbers = 1;
DESC format(JSONEachRow, $$
                                {"value" : true}
                                {"value" : 42}
                         $$)
```

```response
┌─name──┬─type────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ value │ Nullable(Int64) │              │                    │         │                  │                │
└───────┴─────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

##### input_format_json_read_bools_as_strings {#input_format_json_read_bools_as_strings}

启用此设置后，可将布尔值读取为字符串。

此设置默认启用。

**示例：**

```sql
SET input_format_json_read_bools_as_strings = 1;
DESC format(JSONEachRow, $$
                                {"value" : true}
                                {"value" : "Hello, World"}
                         $$)
```

```response
┌─name──┬─type─────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ value │ Nullable(String) │              │                    │         │                  │                │
└───────┴──────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

##### input_format_json_read_arrays_as_strings {#input_format_json_read_arrays_as_strings}

启用此设置后，可将 JSON 数组值作为字符串读取。

此设置默认启用。

**示例**

```sql
SET input_format_json_read_arrays_as_strings = 1;
SELECT arr, toTypeName(arr), JSONExtractArrayRaw(arr)[3] from format(JSONEachRow, 'arr String', '{"arr" : [1, "Hello", [1,2,3]]}');
```

```response
┌─arr───────────────────┬─toTypeName(arr)─┬─arrayElement(JSONExtractArrayRaw(arr), 3)─┐
│ [1, "Hello", [1,2,3]] │ String          │ [1,2,3]                                   │
└───────────────────────┴─────────────────┴───────────────────────────────────────────┘
```

##### input_format_json_infer_incomplete_types_as_strings {#input_format_json_infer_incomplete_types_as_strings}

启用此设置后，在 schema 推断过程中，如果某个 JSON 键在数据样本中仅包含 `Null`/`{}`/`[]`，则会对其使用 String 类型。
在 JSON 格式中，只要启用了所有相应设置 (默认均已启用) ，任何值都可以作为 String 读取。因此，在 schema 推断过程中对类型未知的键使用 String 类型，
即可避免诸如 `Cannot determine type for column 'column_name' by first 25000 rows of data, most likely this column contains only Nulls or empty Arrays/Maps` 之类的错误。

示例：

```sql title="Query"
SET input_format_json_infer_incomplete_types_as_strings = 1, input_format_json_try_infer_named_tuples_from_objects = 1;
DESCRIBE format(JSONEachRow, '{"obj" : {"a" : [1,2,3], "b" : "hello", "c" : null, "d" : {}, "e" : []}}');
SELECT * FROM format(JSONEachRow, '{"obj" : {"a" : [1,2,3], "b" : "hello", "c" : null, "d" : {}, "e" : []}}');
```

```markdown title="Response"
┌─name─┬─type───────────────────────────────────────────────────────────────────────────────────────────────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ obj  │ Tuple(a Array(Nullable(Int64)), b Nullable(String), c Nullable(String), d Nullable(String), e Array(Nullable(String))) │              │                    │         │                  │                │
└──────┴────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘

┌─obj────────────────────────────┐
│ ([1,2,3],'hello',NULL,'{}',[]) │
└────────────────────────────────┘
```

### CSV {#csv}

在 CSV 格式中，ClickHouse 根据分隔符从行中提取列值。除数字和字符串外，ClickHouse 要求所有类型的值都用双引号括起来。如果值位于双引号中，ClickHouse 会尝试使用递归解析器解析
引号内的数据，然后尝试为其确定最合适的数据类型。如果值不在双引号中，ClickHouse 会尝试将其解析为数字，
如果该值不是数字，则 ClickHouse 会将其视为字符串。

如果您不希望 ClickHouse 借助解析器和启发式方法来尝试确定复杂类型，可以禁用设置 `input_format_csv_use_best_effort_in_schema_inference`，
此时 ClickHouse 会将所有列都视为字符串类型。

如果启用了设置 `input_format_csv_detect_header`，ClickHouse 会在推断 schema 时尝试检测包含列名 (可能还包括类型) 的请求头。此设置默认启用。

**示例：**

整数、浮点类型、布尔值、字符串：

```sql
DESC format(CSV, '42,42.42,true,"Hello,World!"')
```

```response
┌─name─┬─type──────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Nullable(Int64)   │              │                    │         │                  │                │
│ c2   │ Nullable(Float64) │              │                    │         │                  │                │
│ c3   │ Nullable(Bool)    │              │                    │         │                  │                │
│ c4   │ Nullable(String)  │              │                    │         │                  │                │
└──────┴───────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

不带引号的字符串：

```sql
DESC format(CSV, 'Hello world!,World hello!')
```

```response
┌─name─┬─type─────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Nullable(String) │              │                    │         │                  │                │
│ c2   │ Nullable(String) │              │                    │         │                  │                │
└──────┴──────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

日期、日期时间：

```sql
DESC format(CSV, '"2020-01-01","2020-01-01 00:00:00","2022-01-01 00:00:00.000"')
```

```response
┌─name─┬─type────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Nullable(Date)          │              │                    │         │                  │                │
│ c2   │ Nullable(DateTime)      │              │                    │         │                  │                │
│ c3   │ Nullable(DateTime64(9)) │              │                    │         │                  │                │
└──────┴─────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

数组：

```sql
DESC format(CSV, '"[1,2,3]","[[1, 2], [], [3, 4]]"')
```

```response
┌─name─┬─type──────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Array(Nullable(Int64))        │              │                    │         │                  │                │
│ c2   │ Array(Array(Nullable(Int64))) │              │                    │         │                  │                │
└──────┴───────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

```sql
DESC format(CSV, $$"['Hello', 'world']","[['Abc', 'Def'], []]"$$)
```

```response
┌─name─┬─type───────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Array(Nullable(String))        │              │                    │         │                  │                │
│ c2   │ Array(Array(Nullable(String))) │              │                    │         │                  │                │
└──────┴────────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

如果数组中包含 null，ClickHouse 会使用其他数组元素的类型：

```sql
DESC format(CSV, '"[NULL, 42, NULL]"')
```

```response
┌─name─┬─type───────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Array(Nullable(Int64)) │              │                    │         │                  │                │
└──────┴────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

Map：

```sql
DESC format(CSV, $$"{'key1' : 42, 'key2' : 24}"$$)
```

```response
┌─name─┬─type─────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Map(String, Nullable(Int64)) │              │                    │         │                  │                │
└──────┴──────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

嵌套数组和 Map：

```sql
DESC format(CSV, $$"[{'key1' : [[42, 42], []], 'key2' : [[null], [42]]}]"$$)
```

```response
┌─name─┬─type──────────────────────────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Array(Map(String, Array(Array(Nullable(Int64))))) │              │                    │         │                  │                │
└──────┴───────────────────────────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

如果数据中仅包含空值，导致 ClickHouse 无法确定引号内值的类型，ClickHouse 会将其视为 String：

```sql
DESC format(CSV, '"[NULL, NULL]"')
```

```response
┌─name─┬─type─────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Nullable(String) │              │                    │         │                  │                │
└──────┴──────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

禁用设置 `input_format_csv_use_best_effort_in_schema_inference` 时的示例：

```sql
SET input_format_csv_use_best_effort_in_schema_inference = 0
DESC format(CSV, '"[1,2,3]",42.42,Hello World!')
```

```response
┌─name─┬─type─────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Nullable(String) │              │                    │         │                  │                │
│ c2   │ Nullable(String) │              │                    │         │                  │                │
│ c3   │ Nullable(String) │              │                    │         │                  │                │
└──────┴──────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

表头自动检测示例 (启用 `input_format_csv_detect_header` 时) ：

仅包含列名：

```sql
SELECT * FROM format(CSV,
$$"number","string","array"
42,"Hello","[1, 2, 3]"
43,"World","[4, 5, 6]"
$$)
```

```response
┌─number─┬─string─┬─array───┐
│     42 │ Hello  │ [1,2,3] │
│     43 │ World  │ [4,5,6] │
└────────┴────────┴─────────┘
```

名称和类型：

```sql
DESC format(CSV,
$$"number","string","array"
"UInt32","String","Array(UInt16)"
42,"Hello","[1, 2, 3]"
43,"World","[4, 5, 6]"
$$)
```

```response
┌─name───┬─type──────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ number │ UInt32        │              │                    │         │                  │                │
│ string │ String        │              │                    │         │                  │                │
│ array  │ Array(UInt16) │              │                    │         │                  │                │
└────────┴───────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

请注意，只有当至少存在一个非 String 类型的列时，才能检测到请求头。如果所有列均为 String 类型，则不会检测请求头：

```sql
SELECT * FROM format(CSV,
$$"first_column","second_column"
"Hello","World"
"World","Hello"
$$)
```

```response
┌─c1───────────┬─c2────────────┐
│ first_column │ second_column │
│ Hello        │ World         │
│ World        │ Hello         │
└──────────────┴───────────────┘
```

#### CSV 设置 {#csv-settings}

##### input_format_csv_try_infer_numbers_from_strings {#input_format_csv_try_infer_numbers_from_strings}

启用此设置后，可以从字符串值中推断出数值。

此设置默认禁用。

**示例：**

```sql
SET input_format_json_try_infer_numbers_from_strings = 1;
DESC format(CSV, '42,42.42');
```

```response
┌─name─┬─type──────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Nullable(Int64)   │              │                    │         │                  │                │
│ c2   │ Nullable(Float64) │              │                    │         │                  │                │
└──────┴───────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

### TSV/TSKV {#tsv-tskv}

在 TSV/TSKV 格式中，ClickHouse 会根据制表分隔符从行中提取列值，然后使用
递归解析器解析提取出的值，以确定最合适的类型。如果无法确定类型，ClickHouse 会将该值视为 String。

如果您不希望 ClickHouse 借助解析器和启发式方法来尝试确定复杂类型，可以禁用设置 `input_format_tsv_use_best_effort_in_schema_inference`，
此时 ClickHouse 会将所有列都视为字符串。

如果启用了设置 `input_format_tsv_detect_header`，ClickHouse 会在推断 schema 时尝试检测包含列名 (可能还包含类型) 的请求头。该设置默认启用。

**示例：**

整数、浮点类型、布尔值、字符串：

```sql
DESC format(TSV, '42    42.42    true    Hello,World!')
```

```response
┌─name─┬─type──────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Nullable(Int64)   │              │                    │         │                  │                │
│ c2   │ Nullable(Float64) │              │                    │         │                  │                │
│ c3   │ Nullable(Bool)    │              │                    │         │                  │                │
│ c4   │ Nullable(String)  │              │                    │         │                  │                │
└──────┴───────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

```sql
DESC format(TSKV, 'int=42    float=42.42    bool=true    string=Hello,World!\n')
```

```response
┌─name───┬─type──────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ int    │ Nullable(Int64)   │              │                    │         │                  │                │
│ float  │ Nullable(Float64) │              │                    │         │                  │                │
│ bool   │ Nullable(Bool)    │              │                    │         │                  │                │
│ string │ Nullable(String)  │              │                    │         │                  │                │
└────────┴───────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

日期、日期时间：

```sql
DESC format(TSV, '2020-01-01    2020-01-01 00:00:00    2022-01-01 00:00:00.000')
```

```response
┌─name─┬─type────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Nullable(Date)          │              │                    │         │                  │                │
│ c2   │ Nullable(DateTime)      │              │                    │         │                  │                │
│ c3   │ Nullable(DateTime64(9)) │              │                    │         │                  │                │
└──────┴─────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

数组：

```sql
DESC format(TSV, '[1,2,3]    [[1, 2], [], [3, 4]]')
```

```response
┌─name─┬─type──────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Array(Nullable(Int64))        │              │                    │         │                  │                │
│ c2   │ Array(Array(Nullable(Int64))) │              │                    │         │                  │                │
└──────┴───────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

```sql
DESC format(TSV, '[''Hello'', ''world'']    [[''Abc'', ''Def''], []]')
```

```response
┌─name─┬─type───────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Array(Nullable(String))        │              │                    │         │                  │                │
│ c2   │ Array(Array(Nullable(String))) │              │                    │         │                  │                │
└──────┴────────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

如果 array 中包含 null，ClickHouse 会使用其他数组元素的类型：

```sql
DESC format(TSV, '[NULL, 42, NULL]')
```

```response
┌─name─┬─type───────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Array(Nullable(Int64)) │              │                    │         │                  │                │
└──────┴────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

元组：

```sql
DESC format(TSV, $$(42, 'Hello, world!')$$)
```

```response
┌─name─┬─type─────────────────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Tuple(Nullable(Int64), Nullable(String)) │              │                    │         │                  │                │
└──────┴──────────────────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

Map：

```sql
DESC format(TSV, $${'key1' : 42, 'key2' : 24}$$)
```

```response
┌─name─┬─type─────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Map(String, Nullable(Int64)) │              │                    │         │                  │                │
└──────┴──────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

嵌套数组、元组和 Map：

```sql
DESC format(TSV, $$[{'key1' : [(42, 'Hello'), (24, NULL)], 'key2' : [(NULL, ','), (42, 'world!')]}]$$)
```

```response
┌─name─┬─type────────────────────────────────────────────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Array(Map(String, Array(Tuple(Nullable(Int64), Nullable(String))))) │              │                    │         │                  │                │
└──────┴─────────────────────────────────────────────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

如果数据仅包含空值，导致 ClickHouse 无法确定其类型，ClickHouse 会将其视为 String 类型：

```sql
DESC format(TSV, '[NULL, NULL]')
```

```response
┌─name─┬─type─────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Nullable(String) │              │                    │         │                  │                │
└──────┴──────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

禁用 `input_format_tsv_use_best_effort_in_schema_inference` 设置时的示例：

```sql
SET input_format_tsv_use_best_effort_in_schema_inference = 0
DESC format(TSV, '[1,2,3]    42.42    Hello World!')
```

```response
┌─name─┬─type─────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Nullable(String) │              │                    │         │                  │                │
│ c2   │ Nullable(String) │              │                    │         │                  │                │
│ c3   │ Nullable(String) │              │                    │         │                  │                │
└──────┴──────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

请求头自动检测示例 (启用 `input_format_tsv_detect_header` 时) ：

仅包含列名：

```sql
SELECT * FROM format(TSV,
$$number    string    array
42    Hello    [1, 2, 3]
43    World    [4, 5, 6]
$$);
```

```response
┌─number─┬─string─┬─array───┐
│     42 │ Hello  │ [1,2,3] │
│     43 │ World  │ [4,5,6] │
└────────┴────────┴─────────┘
```

名称和类型：

```sql
DESC format(TSV,
$$number    string    array
UInt32    String    Array(UInt16)
42    Hello    [1, 2, 3]
43    World    [4, 5, 6]
$$)
```

```response
┌─name───┬─type──────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ number │ UInt32        │              │                    │         │                  │                │
│ string │ String        │              │                    │         │                  │                │
│ array  │ Array(UInt16) │              │                    │         │                  │                │
└────────┴───────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

请注意，只有在至少一列为非 String 类型时，才能检测到请求头。如果所有列均为 String 类型，则无法检测到请求头：

```sql
SELECT * FROM format(TSV,
$$first_column    second_column
Hello    World
World    Hello
$$)
```

```response
┌─c1───────────┬─c2────────────┐
│ first_column │ second_column │
│ Hello        │ World         │
│ World        │ Hello         │
└──────────────┴───────────────┘
```

### 值 {#values}

在 Values format 中，ClickHouse 从行中提取列值，然后使用递归解析器进行解析，其方式与解析字面量类似。

**示例：**

整数、浮点类型、布尔值、String：

```sql
DESC format(Values, $$(42, 42.42, true, 'Hello,World!')$$)
```

```response
┌─name─┬─type──────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Nullable(Int64)   │              │                    │         │                  │                │
│ c2   │ Nullable(Float64) │              │                    │         │                  │                │
│ c3   │ Nullable(Bool)    │              │                    │         │                  │                │
│ c4   │ Nullable(String)  │              │                    │         │                  │                │
└──────┴───────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

日期、日期时间：

```sql
 DESC format(Values, $$('2020-01-01', '2020-01-01 00:00:00', '2022-01-01 00:00:00.000')$$)
```

```response
┌─name─┬─type────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Nullable(Date)          │              │                    │         │                  │                │
│ c2   │ Nullable(DateTime)      │              │                    │         │                  │                │
│ c3   │ Nullable(DateTime64(9)) │              │                    │         │                  │                │
└──────┴─────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

数组：

```sql
DESC format(Values, '([1,2,3], [[1, 2], [], [3, 4]])')
```

```response
┌─name─┬─type──────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Array(Nullable(Int64))        │              │                    │         │                  │                │
│ c2   │ Array(Array(Nullable(Int64))) │              │                    │         │                  │                │
└──────┴───────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

如果 array 包含 null，ClickHouse 将使用其他数组元素的类型：

```sql
DESC format(Values, '([NULL, 42, NULL])')
```

```response
┌─name─┬─type───────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Array(Nullable(Int64)) │              │                    │         │                  │                │
└──────┴────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

元组：

```sql
DESC format(Values, $$((42, 'Hello, world!'))$$)
```

```response
┌─name─┬─type─────────────────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Tuple(Nullable(Int64), Nullable(String)) │              │                    │         │                  │                │
└──────┴──────────────────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

Map：

```sql
DESC format(Values, $$({'key1' : 42, 'key2' : 24})$$)
```

```response
┌─name─┬─type─────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Map(String, Nullable(Int64)) │              │                    │         │                  │                │
└──────┴──────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

嵌套数组、元组和 Map：

```sql
DESC format(Values, $$([{'key1' : [(42, 'Hello'), (24, NULL)], 'key2' : [(NULL, ','), (42, 'world!')]}])$$)
```

```response
┌─name─┬─type────────────────────────────────────────────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Array(Map(String, Array(Tuple(Nullable(Int64), Nullable(String))))) │              │                    │         │                  │                │
└──────┴─────────────────────────────────────────────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

如果数据仅包含空值，导致 ClickHouse 无法确定类型，则会抛出异常：

```sql
DESC format(Values, '([NULL, NULL])')
```

```response
Code: 652. DB::Exception: Received from localhost:9000. DB::Exception:
Cannot determine type for column 'c1' by first 1 rows of data,
most likely this column contains only Nulls or empty Arrays/Maps.
...
```

禁用设置 `input_format_tsv_use_best_effort_in_schema_inference` 时的示例：

```sql
SET input_format_tsv_use_best_effort_in_schema_inference = 0
DESC format(TSV, '[1,2,3]    42.42    Hello World!')
```

```response
┌─name─┬─type─────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Nullable(String) │              │                    │         │                  │                │
│ c2   │ Nullable(String) │              │                    │         │                  │                │
│ c3   │ Nullable(String) │              │                    │         │                  │                │
└──────┴──────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

### CustomSeparated {#custom-separated}

在 CustomSeparated format 中，ClickHouse 首先根据指定的分隔符从行中提取所有列值，然后尝试根据转义规则推断
每个值的数据类型。

如果启用了 `input_format_custom_detect_header` 设置，ClickHouse 会在推断 schema 时尝试检测包含列名 (也可能包含类型) 的请求头。此设置默认启用。

**示例**

```sql
SET format_custom_row_before_delimiter = '<row_before_delimiter>',
       format_custom_row_after_delimiter = '<row_after_delimiter>\n',
       format_custom_row_between_delimiter = '<row_between_delimiter>\n',
       format_custom_result_before_delimiter = '<result_before_delimiter>\n',
       format_custom_result_after_delimiter = '<result_after_delimiter>\n',
       format_custom_field_delimiter = '<field_delimiter>',
       format_custom_escaping_rule = 'Quoted'

DESC format(CustomSeparated, $$<result_before_delimiter>
<row_before_delimiter>42.42<field_delimiter>'Some string 1'<field_delimiter>[1, NULL, 3]<row_after_delimiter>
<row_between_delimiter>
<row_before_delimiter>NULL<field_delimiter>'Some string 3'<field_delimiter>[1, 2, NULL]<row_after_delimiter>
<result_after_delimiter>
$$)
```

```response
┌─name─┬─type───────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Nullable(Float64)      │              │                    │         │                  │                │
│ c2   │ Nullable(String)       │              │                    │         │                  │                │
│ c3   │ Array(Nullable(Int64)) │              │                    │         │                  │                │
└──────┴────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

请求头自动检测示例 (已启用 `input_format_custom_detect_header` 时) ：

```sql
SET format_custom_row_before_delimiter = '<row_before_delimiter>',
       format_custom_row_after_delimiter = '<row_after_delimiter>\n',
       format_custom_row_between_delimiter = '<row_between_delimiter>\n',
       format_custom_result_before_delimiter = '<result_before_delimiter>\n',
       format_custom_result_after_delimiter = '<result_after_delimiter>\n',
       format_custom_field_delimiter = '<field_delimiter>',
       format_custom_escaping_rule = 'Quoted'

DESC format(CustomSeparated, $$<result_before_delimiter>
<row_before_delimiter>'number'<field_delimiter>'string'<field_delimiter>'array'<row_after_delimiter>
<row_between_delimiter>
<row_before_delimiter>42.42<field_delimiter>'Some string 1'<field_delimiter>[1, NULL, 3]<row_after_delimiter>
<row_between_delimiter>
<row_before_delimiter>NULL<field_delimiter>'Some string 3'<field_delimiter>[1, 2, NULL]<row_after_delimiter>
<result_after_delimiter>
$$)
```

```response
┌─number─┬─string────────┬─array──────┐
│  42.42 │ Some string 1 │ [1,NULL,3] │
│   ᴺᵁᴸᴸ │ Some string 3 │ [1,2,NULL] │
└────────┴───────────────┴────────────┘
```

### Template {#template}

使用 Template 格式时，ClickHouse 首先根据指定的模板从行中提取所有列值，然后尝试根据每个值的转义规则推断其
数据类型。

**示例**

假设有一个文件 `resultset`，内容如下：

```bash
<result_before_delimiter>
${data}<result_after_delimiter>
```

以及一个文件 `row_format`，内容如下：

```text
<row_before_delimiter>${column_1:CSV}<field_delimiter_1>${column_2:Quoted}<field_delimiter_2>${column_3:JSON}<row_after_delimiter>
```

接下来，我们可以执行以下查询：

```sql
SET format_template_rows_between_delimiter = '<row_between_delimiter>\n',
       format_template_row = 'row_format',
       format_template_resultset = 'resultset_format'

DESC format(Template, $$<result_before_delimiter>
<row_before_delimiter>42.42<field_delimiter_1>'Some string 1'<field_delimiter_2>[1, null, 2]<row_after_delimiter>
<row_between_delimiter>
<row_before_delimiter>\N<field_delimiter_1>'Some string 3'<field_delimiter_2>[1, 2, null]<row_after_delimiter>
<result_after_delimiter>
$$)
```

```response
┌─name─────┬─type───────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ column_1 │ Nullable(Float64)      │              │                    │         │                  │                │
│ column_2 │ Nullable(String)       │              │                    │         │                  │                │
│ column_3 │ Array(Nullable(Int64)) │              │                    │         │                  │                │
└──────────┴────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

### Regexp {#regexp}

与 Template 类似，ClickHouse 在处理 Regexp 格式时，首先根据指定的正则表达式从行中提取所有列值，然后尝试根据指定的转义规则推断
每个值的数据类型。

**示例**

```sql
SET format_regexp = '^Line: value_1=(.+?), value_2=(.+?), value_3=(.+?)',
       format_regexp_escaping_rule = 'CSV'

DESC format(Regexp, $$Line: value_1=42, value_2="Some string 1", value_3="[1, NULL, 3]"
Line: value_1=2, value_2="Some string 2", value_3="[4, 5, NULL]"$$)
```

```response
┌─name─┬─type───────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Nullable(Int64)        │              │                    │         │                  │                │
│ c2   │ Nullable(String)       │              │                    │         │                  │                │
│ c3   │ Array(Nullable(Int64)) │              │                    │         │                  │                │
└──────┴────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

### 文本格式设置 {#settings-for-text-formats}

#### input_format_max_rows_to_read_for_schema_inference/input_format_max_bytes_to_read_for_schema_inference {#input-format-max-rows-to-read-for-schema-inference}

这些设置控制 schema 推断过程中读取的数据量。
读取的行数/字节数越多，schema 推断耗时就越长，但正确判断类型的可能性也越大 (尤其是数据中包含大量空值时) 。

默认值：

* `input_format_max_rows_to_read_for_schema_inference` 的默认值为 `25000`。
* `input_format_max_bytes_to_read_for_schema_inference` 的默认值为 `33554432` (32 Mb) 。

#### column_names_for_schema_inference {#column-names-for-schema-inference}

为不包含显式列名的格式指定 schema 推断时使用的列名列表。指定的列名将替代默认列名 `c1,c2,c3,...`。格式为：`column1,column2,column3,...`。

**示例**

```sql
DESC format(TSV, 'Hello, World!    42    [1, 2, 3]') settings column_names_for_schema_inference = 'str,int,arr'
```

```response
┌─name─┬─type───────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ str  │ Nullable(String)       │              │                    │         │                  │                │
│ int  │ Nullable(Int64)        │              │                    │         │                  │                │
│ arr  │ Array(Nullable(Int64)) │              │                    │         │                  │                │
└──────┴────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

#### schema_inference_hints {#schema-inference-hints}

在 schema 推断中使用的列名和类型列表，用于替代自动推断的类型。格式：&#39;column&#95;name1 column&#95;type1, column&#95;name2 column&#95;type2, ...&#39;。
此设置可用于为无法自动推断类型的列指定类型，也可用于优化 schema。

**示例**

```sql
DESC format(JSONEachRow, '{"id" : 1, "age" : 25, "name" : "Josh", "status" : null, "hobbies" : ["football", "cooking"]}') SETTINGS schema_inference_hints = 'age LowCardinality(UInt8), status Nullable(String)', allow_suspicious_low_cardinality_types=1
```

```response
┌─name────┬─type────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ id      │ Nullable(Int64)         │              │                    │         │                  │                │
│ age     │ LowCardinality(UInt8)   │              │                    │         │                  │                │
│ name    │ Nullable(String)        │              │                    │         │                  │                │
│ status  │ Nullable(String)        │              │                    │         │                  │                │
│ hobbies │ Array(Nullable(String)) │              │                    │         │                  │                │
└─────────┴─────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

#### schema_inference_make_columns_nullable $ {#schema-inference-make-columns-nullable}

对于不包含可空性信息的格式，控制是否在 schema 推断中将推断类型设为 `Nullable`。可选值：

* 0 - 推断类型始终不会是 `Nullable`，
* 1 - 所有推断类型都将是 `Nullable`，
* 2 或 &#39;auto&#39; - 对于文本格式，只有当列在 schema 推断过程中解析的样本中包含 `NULL` 时，推断类型才会是 `Nullable`；对于强类型格式 (Parquet、ORC、Arrow) ，是否允许为空由文件元数据决定，
* 3 - 对于文本格式，使用 `Nullable`；对于强类型格式，使用文件元数据。

默认值：3。

**示例**

```sql
SET schema_inference_make_columns_nullable = 1;
DESC format(JSONEachRow, $$
                                {"id" :  1, "age" :  25, "name" : "Josh", "status" : null, "hobbies" : ["football", "cooking"]}
                                {"id" :  2, "age" :  19, "name" :  "Alan", "status" : "married", "hobbies" :  ["tennis", "art"]}
                         $$)
```

```response
┌─name────┬─type────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ id      │ Nullable(Int64)         │              │                    │         │                  │                │
│ age     │ Nullable(Int64)         │              │                    │         │                  │                │
│ name    │ Nullable(String)        │              │                    │         │                  │                │
│ status  │ Nullable(String)        │              │                    │         │                  │                │
│ hobbies │ Array(Nullable(String)) │              │                    │         │                  │                │
└─────────┴─────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

```sql
SET schema_inference_make_columns_nullable = 'auto';
DESC format(JSONEachRow, $$
                                {"id" :  1, "age" :  25, "name" : "Josh", "status" : null, "hobbies" : ["football", "cooking"]}
                                {"id" :  2, "age" :  19, "name" :  "Alan", "status" : "married", "hobbies" :  ["tennis", "art"]}
                         $$)
```

```response
┌─name────┬─type─────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ id      │ Int64            │              │                    │         │                  │                │
│ age     │ Int64            │              │                    │         │                  │                │
│ name    │ String           │              │                    │         │                  │                │
│ status  │ Nullable(String) │              │                    │         │                  │                │
│ hobbies │ Array(String)    │              │                    │         │                  │                │
└─────────┴──────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

```sql
SET schema_inference_make_columns_nullable = 0;
DESC format(JSONEachRow, $$
                                {"id" :  1, "age" :  25, "name" : "Josh", "status" : null, "hobbies" : ["football", "cooking"]}
                                {"id" :  2, "age" :  19, "name" :  "Alan", "status" : "married", "hobbies" :  ["tennis", "art"]}
                         $$)
```

```response

┌─name────┬─type──────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ id      │ Int64         │              │                    │         │                  │                │
│ age     │ Int64         │              │                    │         │                  │                │
│ name    │ String        │              │                    │         │                  │                │
│ status  │ String        │              │                    │         │                  │                │
│ hobbies │ Array(String) │              │                    │         │                  │                │
└─────────┴───────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

#### input_format_try_infer_integers {#input-format-try-infer-integers}

<Note>
  此设置不适用于 `JSON` 数据类型。
</Note>

启用后，ClickHouse 在对文本格式进行 schema 推断时，会尝试将数值推断为整数而非浮点数。
如果样本数据中该列的所有数值都是整数，则结果类型为 `Int64`；如果至少有一个数值是浮点数，则结果类型为 `Float64`。
如果样本数据仅包含整数，且至少有一个正整数超出 `Int64` 的表示范围，ClickHouse 将推断为 `UInt64`。

默认启用。

**示例**

```sql
SET input_format_try_infer_integers = 0
DESC format(JSONEachRow, $$
                                {"number" : 1}
                                {"number" : 2}
                         $$)
```

```response
┌─name───┬─type──────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ number │ Nullable(Float64) │              │                    │         │                  │                │
└────────┴───────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

```sql
SET input_format_try_infer_integers = 1
DESC format(JSONEachRow, $$
                                {"number" : 1}
                                {"number" : 2}
                         $$)
```

```response
┌─name───┬─type────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ number │ Nullable(Int64) │              │                    │         │                  │                │
└────────┴─────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

```sql
DESC format(JSONEachRow, $$
                                {"number" : 1}
                                {"number" : 18446744073709551615}
                         $$)
```

```response
┌─name───┬─type─────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ number │ Nullable(UInt64) │              │                    │         │                  │                │
└────────┴──────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

```sql
DESC format(JSONEachRow, $$
                                {"number" : 1}
                                {"number" : 2.2}
                         $$)
```

```response
┌─name───┬─type──────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ number │ Nullable(Float64) │              │                    │         │                  │                │
└────────┴───────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

#### input_format_try_infer_datetimes {#input-format-try-infer-datetimes}

启用后，ClickHouse 会在对文本格式进行 schema 推断时，尝试从字符串字段推断出 `DateTime` 或 `DateTime64` 类型。
如果样本数据中某一列的所有字段都成功解析为日期时间，则结果类型为 `DateTime`；如果其中任一日期时间包含小数部分，则为 `DateTime64(9)`。
如果至少有一个字段未能解析为日期时间，则结果类型为 `String`。

默认启用。

**示例**

```sql
SET input_format_try_infer_datetimes = 0;
DESC format(JSONEachRow, $$
                                {"datetime" : "2021-01-01 00:00:00", "datetime64" : "2021-01-01 00:00:00.000"}
                                {"datetime" : "2022-01-01 00:00:00", "datetime64" : "2022-01-01 00:00:00.000"}
                         $$)
```

```response
┌─name───────┬─type─────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ datetime   │ Nullable(String) │              │                    │         │                  │                │
│ datetime64 │ Nullable(String) │              │                    │         │                  │                │
└────────────┴──────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

```sql
SET input_format_try_infer_datetimes = 1;
DESC format(JSONEachRow, $$
                                {"datetime" : "2021-01-01 00:00:00", "datetime64" : "2021-01-01 00:00:00.000"}
                                {"datetime" : "2022-01-01 00:00:00", "datetime64" : "2022-01-01 00:00:00.000"}
                         $$)
```

```response
┌─name───────┬─type────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ datetime   │ Nullable(DateTime)      │              │                    │         │                  │                │
│ datetime64 │ Nullable(DateTime64(9)) │              │                    │         │                  │                │
└────────────┴─────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

```sql
DESC format(JSONEachRow, $$
                                {"datetime" : "2021-01-01 00:00:00", "datetime64" : "2021-01-01 00:00:00.000"}
                                {"datetime" : "unknown", "datetime64" : "unknown"}
                         $$)
```

```response
┌─name───────┬─type─────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ datetime   │ Nullable(String) │              │                    │         │                  │                │
│ datetime64 │ Nullable(String) │              │                    │         │                  │                │
└────────────┴──────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

#### input_format_try_infer_datetimes_only_datetime64 {#input-format-try-infer-datetimes-only-datetime64}

启用此设置后，只要 `input_format_try_infer_datetimes` 已启用，ClickHouse 就会始终将日期时间值推断为 `DateTime64(9)`，即使这些值不包含小数部分。

默认禁用。

**示例**

```sql
SET input_format_try_infer_datetimes = 1;
SET input_format_try_infer_datetimes_only_datetime64 = 1;
DESC format(JSONEachRow, $$
                                {"datetime" : "2021-01-01 00:00:00", "datetime64" : "2021-01-01 00:00:00.000"}
                                {"datetime" : "2022-01-01 00:00:00", "datetime64" : "2022-01-01 00:00:00.000"}
                         $$)
```

```response
┌─name───────┬─type────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ datetime   │ Nullable(DateTime64(9)) │              │                    │         │                  │                │
│ datetime64 │ Nullable(DateTime64(9)) │              │                    │         │                  │                │
└────────────┴─────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

注意：schema 推断过程中的日期时间解析遵循 [date&#95;time&#95;input&#95;format](/zh/reference/settings/formats/date-time#date_time_input_format) 设置。

#### input_format_try_infer_dates {#input-format-try-infer-dates}

启用后，ClickHouse 会在对文本格式进行 schema 推断时，尝试将字符串字段的类型推断为 `Date`。
如果样本数据中某一列的所有字段都能成功解析为日期，则结果类型为 `Date`；
如果至少有一个字段无法解析为日期，则结果类型为 `String`。

默认启用。

**示例**

```sql
SET input_format_try_infer_datetimes = 0, input_format_try_infer_dates = 0
DESC format(JSONEachRow, $$
                                {"date" : "2021-01-01"}
                                {"date" : "2022-01-01"}
                         $$)
```

```response
┌─name─┬─type─────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ date │ Nullable(String) │              │                    │         │                  │                │
└──────┴──────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

```sql
SET input_format_try_infer_dates = 1
DESC format(JSONEachRow, $$
                                {"date" : "2021-01-01"}
                                {"date" : "2022-01-01"}
                         $$)
```

```response
┌─name─┬─type───────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ date │ Nullable(Date) │              │                    │         │                  │                │
└──────┴────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

```sql
DESC format(JSONEachRow, $$
                                {"date" : "2021-01-01"}
                                {"date" : "unknown"}
                         $$)
```

```response
┌─name─┬─type─────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ date │ Nullable(String) │              │                    │         │                  │                │
└──────┴──────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

#### input_format_try_infer_exponent_floats {#input-format-try-infer-exponent-floats}

启用后，ClickHouse 将尝试在文本格式中将以指数形式表示的数字推断为浮点数 (JSON 除外，JSON 中以指数形式表示的数字始终会被推断为浮点数) 。

默认禁用。

**示例**

```sql
SET input_format_try_infer_exponent_floats = 1;
DESC format(CSV,
$$1.1E10
2.3e-12
42E00
$$)
```

```response
┌─name─┬─type──────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ c1   │ Nullable(Float64) │              │                    │         │                  │                │
└──────┴───────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

## 自描述格式 {#self-describing-formats}

自描述格式在数据本身中包含了数据结构信息，
这些信息可以采用带有描述信息的头部、二进制类型树或某种表的形式。
为了从此类格式的文件中自动推断 schema，ClickHouse 会读取数据中包含
类型信息的部分，并将其转换为 ClickHouse 表的 schema。

### 带有 -WithNamesAndTypes 后缀的格式 {#formats-with-names-and-types}

ClickHouse 支持一些带有 -WithNamesAndTypes 后缀的文本格式。此后缀表示实际数据之前有两行额外内容，分别包含列名和类型。
对此类格式进行 schema 推断时，ClickHouse 会读取前两行并提取列名和类型。

**示例**

```sql
DESC format(TSVWithNamesAndTypes,
$$num    str    arr
UInt8    String    Array(UInt8)
42    Hello, World!    [1,2,3]
$$)
```

```response
┌─name─┬─type─────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ num  │ UInt8        │              │                    │         │                  │                │
│ str  │ String       │              │                    │         │                  │                │
│ arr  │ Array(UInt8) │              │                    │         │                  │                │
└──────┴──────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

### 带有元数据的 JSON 格式 {#json-with-metadata}

某些 JSON 输入格式 ([JSON](/zh/reference/formats/JSON/JSON)、[JSONCompact](/zh/reference/formats/JSON/JSONCompact)、[JSONColumnsWithMetadata](/zh/reference/formats/JSON/JSONColumnsWithMetadata)) 包含记录列名和类型的元数据。
在对此类格式进行 schema 推断时，ClickHouse 会读取这些元数据。

**示例**

```sql
DESC format(JSON, $$
{
    "meta":
    [
        {
            "name": "num",
            "type": "UInt8"
        },
        {
            "name": "str",
            "type": "String"
        },
        {
            "name": "arr",
            "type": "Array(UInt8)"
        }
    ],

    "data":
    [
        {
            "num": 42,
            "str": "Hello, World",
            "arr": [1,2,3]
        }
    ],

    "rows": 1,

    "statistics":
    {
        "elapsed": 0.005723915,
        "rows_read": 1,
        "bytes_read": 1
    }
}
$$)
```

```response
┌─name─┬─type─────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ num  │ UInt8        │              │                    │         │                  │                │
│ str  │ String       │              │                    │         │                  │                │
│ arr  │ Array(UInt8) │              │                    │         │                  │                │
└──────┴──────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

### Avro {#avro}

读取 Avro 格式时，ClickHouse 从数据中读取其模式，并根据以下类型映射将其转换为 ClickHouse schema：

| Avro 数据类型                          | ClickHouse 数据类型                                                       |
| ---------------------------------- | --------------------------------------------------------------------- |
| `boolean`                          | [Bool](/zh/reference/data-types/boolean)                                 |
| `int`                              | [Int32](/zh/reference/data-types/int-uint)                               |
| `int (date)` *                     | [Date32](/zh/reference/data-types/date32)                                |
| `long`                             | [Int64](/zh/reference/data-types/int-uint)                               |
| `float`                            | [Float32](/zh/reference/data-types/float)                                |
| `double`                           | [Float64](/zh/reference/data-types/float)                                |
| `bytes`, `string`                  | [String](/zh/reference/data-types/string)                                |
| `fixed`                            | [FixedString(N)](/zh/reference/data-types/fixedstring)                   |
| `enum`                             | [Enum](/zh/reference/data-types/enum)                                    |
| `array(T)`                         | [Array(T)](/zh/reference/data-types/array)                               |
| `union(null, T)`, `union(T, null)` | [Nullable(T)](/zh/reference/data-types/date)                             |
| `null`                             | [Nullable(Nothing)](/zh/reference/data-types/special-data-types/nothing) |
| `string (uuid)` *                  | [UUID](/zh/reference/data-types/uuid)                                    |
| `binary (decimal)` *               | [Decimal(P, S)](/zh/reference/data-types/decimal)                        |

* [Avro 逻辑类型](https://avro.apache.org/docs/1.12.0/specification/#logical-types)

不支持其他 Avro 类型。

### Parquet {#parquet}

读取 Parquet 格式时，ClickHouse 从数据中读取其模式，并按以下类型映射将其转换为 ClickHouse schema：

| Parquet 数据类型                 | ClickHouse 数据类型                                |
| ---------------------------- | ---------------------------------------------- |
| `BOOL`                       | [Bool](/zh/reference/data-types/boolean)          |
| `UINT8`                      | [UInt8](/zh/reference/data-types/int-uint)        |
| `INT8`                       | [Int8](/zh/reference/data-types/int-uint)         |
| `UINT16`                     | [UInt16](/zh/reference/data-types/int-uint)       |
| `INT16`                      | [Int16](/zh/reference/data-types/int-uint)        |
| `UINT32`                     | [UInt32](/zh/reference/data-types/int-uint)       |
| `INT32`                      | [Int32](/zh/reference/data-types/int-uint)        |
| `UINT64`                     | [UInt64](/zh/reference/data-types/int-uint)       |
| `INT64`                      | [Int64](/zh/reference/data-types/int-uint)        |
| `FLOAT`                      | [Float32](/zh/reference/data-types/float)         |
| `DOUBLE`                     | [Float64](/zh/reference/data-types/float)         |
| `DATE`                       | [Date32](/zh/reference/data-types/date32)         |
| `TIME (ms)`                  | [日期时间](/zh/reference/data-types/datetime)         |
| `TIMESTAMP`, `TIME (us, ns)` | [DateTime64](/zh/reference/data-types/datetime64) |
| `STRING`, `BINARY`           | [String](/zh/reference/data-types/string)         |
| `DECIMAL`                    | [Decimal](/zh/reference/data-types/decimal)       |
| `LIST`                       | [Array](/zh/reference/data-types/array)           |
| `STRUCT`                     | [Tuple](/zh/reference/data-types/tuple)           |
| `MAP`                        | [Map](/zh/reference/data-types/map)               |

不支持其他 Parquet 类型。

### Arrow {#arrow}

读取 Arrow 格式时，ClickHouse 从数据中读取其模式，并根据以下类型映射将其转换为 ClickHouse schema：

| Arrow 数据类型                      | ClickHouse 数据类型                                |
| ------------------------------- | ---------------------------------------------- |
| `BOOL`                          | [Bool](/zh/reference/data-types/boolean)          |
| `UINT8`                         | [UInt8](/zh/reference/data-types/int-uint)        |
| `INT8`                          | [Int8](/zh/reference/data-types/int-uint)         |
| `UINT16`                        | [UInt16](/zh/reference/data-types/int-uint)       |
| `INT16`                         | [Int16](/zh/reference/data-types/int-uint)        |
| `UINT32`                        | [UInt32](/zh/reference/data-types/int-uint)       |
| `INT32`                         | [Int32](/zh/reference/data-types/int-uint)        |
| `UINT64`                        | [UInt64](/zh/reference/data-types/int-uint)       |
| `INT64`                         | [Int64](/zh/reference/data-types/int-uint)        |
| `FLOAT`, `HALF_FLOAT`           | [Float32](/zh/reference/data-types/float)         |
| `DOUBLE`                        | [Float64](/zh/reference/data-types/float)         |
| `DATE32`                        | [Date32](/zh/reference/data-types/date32)         |
| `DATE64`                        | [日期时间](/zh/reference/data-types/datetime)         |
| `TIMESTAMP`, `TIME32`, `TIME64` | [DateTime64](/zh/reference/data-types/datetime64) |
| `STRING`, `BINARY`              | [String](/zh/reference/data-types/string)         |
| `DECIMAL128`, `DECIMAL256`      | [Decimal](/zh/reference/data-types/decimal)       |
| `LIST`                          | [Array](/zh/reference/data-types/array)           |
| `STRUCT`                        | [Tuple](/zh/reference/data-types/tuple)           |
| `MAP`                           | [Map](/zh/reference/data-types/map)               |

不支持其他 Arrow 类型。

### ORC {#orc}

读取 ORC 格式时，ClickHouse 从数据中读取其模式，并按以下类型映射将其转换为 ClickHouse schema：

| ORC 数据类型                             | ClickHouse 数据类型                                |
| ------------------------------------ | ---------------------------------------------- |
| `Boolean`                            | [Bool](/zh/reference/data-types/boolean)          |
| `Tinyint`                            | [Int8](/zh/reference/data-types/int-uint)         |
| `Smallint`                           | [Int16](/zh/reference/data-types/int-uint)        |
| `Int`                                | [Int32](/zh/reference/data-types/int-uint)        |
| `Bigint`                             | [Int64](/zh/reference/data-types/int-uint)        |
| `Float`                              | [Float32](/zh/reference/data-types/float)         |
| `Double`                             | [Float64](/zh/reference/data-types/float)         |
| `Date`                               | [Date32](/zh/reference/data-types/date32)         |
| `Timestamp`                          | [DateTime64](/zh/reference/data-types/datetime64) |
| `String`, `Char`, `Varchar`,`BINARY` | [String](/zh/reference/data-types/string)         |
| `Decimal`                            | [Decimal](/zh/reference/data-types/decimal)       |
| `List`                               | [Array](/zh/reference/data-types/array)           |
| `Struct`                             | [Tuple](/zh/reference/data-types/tuple)           |
| `Map`                                | [Map](/zh/reference/data-types/map)               |
| `Union`                              | [Variant](/zh/reference/data-types/variant)       |

不支持其他 ORC 类型。

### Native {#native}

Native 格式用于 ClickHouse 内部，其数据中包含 schema。
在 schema 推断过程中，ClickHouse 直接从数据中读取 schema，不进行任何转换。

## 使用外部 schema 的格式 {#formats-with-external-schema}

此类格式需要在单独的文件中以特定的 schema 语言描述数据结构。
为从此类格式的文件中自动推断 schema，ClickHouse 会从单独的文件中读取外部 schema，并将其转换为 ClickHouse 表结构。

### Protobuf {#protobuf}

在对 Protobuf 格式进行 schema 推断时，ClickHouse 使用以下类型映射：

| Protobuf 数据类型                 | ClickHouse 数据类型                          |
| ----------------------------- | ---------------------------------------- |
| `bool`                        | [UInt8](/zh/reference/data-types/int-uint)  |
| `float`                       | [Float32](/zh/reference/data-types/float)   |
| `double`                      | [Float64](/zh/reference/data-types/float)   |
| `int32`, `sint32`, `sfixed32` | [Int32](/zh/reference/data-types/int-uint)  |
| `int64`, `sint64`, `sfixed64` | [Int64](/zh/reference/data-types/int-uint)  |
| `uint32`, `fixed32`           | [UInt32](/zh/reference/data-types/int-uint) |
| `uint64`, `fixed64`           | [UInt64](/zh/reference/data-types/int-uint) |
| `string`, `bytes`             | [String](/zh/reference/data-types/string)   |
| `enum`                        | [Enum](/zh/reference/data-types/enum)       |
| `repeated T`                  | [Array(T)](/zh/reference/data-types/array)  |
| `message`, `group`            | [Tuple](/zh/reference/data-types/tuple)     |

### CapnProto {#capnproto}

对 CapnProto 格式进行 schema 推断时，ClickHouse 使用以下类型映射：

| CapnProto 数据类型                     | ClickHouse 数据类型                               |
| ---------------------------------- | --------------------------------------------- |
| `Bool`                             | [UInt8](/zh/reference/data-types/int-uint)       |
| `Int8`                             | [Int8](/zh/reference/data-types/int-uint)        |
| `UInt8`                            | [UInt8](/zh/reference/data-types/int-uint)       |
| `Int16`                            | [Int16](/zh/reference/data-types/int-uint)       |
| `UInt16`                           | [UInt16](/zh/reference/data-types/int-uint)      |
| `Int32`                            | [Int32](/zh/reference/data-types/int-uint)       |
| `UInt32`                           | [UInt32](/zh/reference/data-types/int-uint)      |
| `Int64`                            | [Int64](/zh/reference/data-types/int-uint)       |
| `UInt64`                           | [UInt64](/zh/reference/data-types/int-uint)      |
| `Float32`                          | [Float32](/zh/reference/data-types/float)        |
| `Float64`                          | [Float64](/zh/reference/data-types/float)        |
| `Text`, `Data`                     | [String](/zh/reference/data-types/string)        |
| `enum`                             | [Enum](/zh/reference/data-types/enum)            |
| `List`                             | [Array](/zh/reference/data-types/array)          |
| `struct`                           | [Tuple](/zh/reference/data-types/tuple)          |
| `union(T, Void)`, `union(Void, T)` | [Nullable(T)](/zh/reference/data-types/nullable) |

## 强类型二进制格式 {#strong-typed-binary-formats}

在此类格式中，每个已序列化的值都包含其类型信息 (可能还包含名称信息) ，但不包含整张表的信息。
对此类格式进行 schema 推断时，ClickHouse 会逐行读取数据 (最多读取 `input_format_max_rows_to_read_for_schema_inference` 行或 `input_format_max_bytes_to_read_for_schema_inference` 字节) ，从数据中提取
每个值的类型 (可能还包括名称) ，然后将这些类型转换为 ClickHouse 类型。

### MsgPack {#msgpack}

MsgPack 格式的行之间没有分隔符。要对此格式使用 schema 推断，应通过设置 `input_format_msgpack_number_of_columns` 指定表中的列数。
ClickHouse 使用以下类型映射：

| MessagePack 数据类型 (`INSERT`)                                        | ClickHouse 数据类型                              |
| ------------------------------------------------------------------ | -------------------------------------------- |
| `int N`, `uint N`, `negative fixint`, `positive fixint`            | [Int64](/zh/reference/data-types/int-uint)      |
| `bool`                                                             | [UInt8](/zh/reference/data-types/int-uint)      |
| `fixstr`, `str 8`, `str 16`, `str 32`, `bin 8`, `bin 16`, `bin 32` | [String](/zh/reference/data-types/string)       |
| `float 32`                                                         | [Float32](/zh/reference/data-types/float)       |
| `float 64`                                                         | [Float64](/zh/reference/data-types/float)       |
| `uint 16`                                                          | [Date](/zh/reference/data-types/date)           |
| `uint 32`                                                          | [日期时间](/zh/reference/data-types/datetime)       |
| `uint 64`                                                          | [DateTime64](/zh/reference/data-types/datetime) |
| `fixarray`, `array 16`, `array 32`                                 | [Array](/zh/reference/data-types/array)         |
| `fixmap`, `map 16`, `map 32`                                       | [Map](/zh/reference/data-types/map)             |

默认情况下，所有推断类型均封装在 `Nullable` 中，但可以通过设置 `schema_inference_make_columns_nullable` 更改此行为。

### BSONEachRow {#bsoneachrow}

在 BSONEachRow 中，每行数据都表示为一个 BSON 文档。在 schema 推断过程中，ClickHouse 逐个读取 BSON 文档，从中提取
值、名称和类型，再按照以下类型映射将这些类型转换为 ClickHouse 类型：

| BSON 类型                                                                  | ClickHouse 类型                                                                        |
| ------------------------------------------------------------------------ | ------------------------------------------------------------------------------------ |
| `\x08` 布尔类型                                                              | [Bool](/zh/reference/data-types/boolean)                                                |
| `\x10` int32                                                             | [Int32](/zh/reference/data-types/int-uint)                                              |
| `\x12` int64                                                             | [Int64](/zh/reference/data-types/int-uint)                                              |
| `\x01` 双精度浮点数                                                            | [Float64](/zh/reference/data-types/float)                                               |
| `\x09` 日期时间                                                              | [DateTime64](/zh/reference/data-types/datetime64)                                       |
| `\x05` 二进制数据 (二进制子类型为 `\x00`) 、`\x02` 字符串、`\x0E` 符号、`\x0D` JavaScript 代码 | [String](/zh/reference/data-types/string)                                               |
| `\x07` ObjectId，                                                         | [FixedString(12)](/zh/reference/data-types/fixedstring)                                 |
| `\x05` 二进制数据 (UUID 子类型为 `\x04`，大小 = 16)                                  | [UUID](/zh/reference/data-types/uuid)                                                   |
| `\x04` array                                                             | [Array](/zh/reference/data-types/array)/[Tuple](/zh/reference/data-types/tuple) (嵌套类型不同时)  |
| `\x03` 文档                                                                | [命名元组](/zh/reference/data-types/tuple)/[Map](/zh/reference/data-types/map) (键为 String 类型)  |

默认情况下，所有推断类型均封装在 `Nullable` 中，但可以通过 `schema_inference_make_columns_nullable` 设置更改此行为。

## schema 固定的格式 {#formats-with-constant-schema}

此类格式的数据始终具有相同的 schema。

### LineAsString {#line-as-string}

使用此格式时，ClickHouse 将数据中的整行内容读入一个 `String` 类型的列。此格式的推断类型始终为 `String`，列名为 `line`。

**示例**

```sql
DESC format(LineAsString, 'Hello\nworld!')
```

```response
┌─name─┬─type───┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ line │ String │              │                    │         │                  │                │
└──────┴────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

### JSONAsString {#json-as-string}

使用此格式时，ClickHouse 会将数据中的整个 JSON 对象读取到一个 `String` 类型的列中。此格式的推断类型始终为 `String`，列名为 `json`。

**示例**

```sql
DESC format(JSONAsString, '{"x" : 42, "y" : "Hello, World!"}')
```

```response
┌─name─┬─type───┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ json │ String │              │                    │         │                  │                │
└──────┴────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

### JSONAsObject {#json-as-object}

使用此格式时，ClickHouse 会将数据中的整个 JSON 对象读取到单个 `JSON` 类型的列中。此格式的推断类型始终为 `JSON`，列名为 `json`。

**示例**

```sql
DESC format(JSONAsObject, '{"x" : 42, "y" : "Hello, World!"}');
```

```response
┌─name─┬─type─┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ json │ JSON │              │                    │         │                  │                │
└──────┴──────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

## schema 推断模式 {#schema-inference-modes}

对一组数据文件进行 schema 推断时，可使用 2 种模式：`default` 和 `union`。
具体模式由 `schema_inference_mode` 设置控制。

### 默认模式 {#default-schema-inference-mode}

在默认模式下，ClickHouse 假定所有文件的 schema 相同，并尝试逐个读取文件以推断 schema，直到推断成功。

示例：

假设有 3 个文件 `data1.jsonl`、`data2.jsonl` 和 `data3.jsonl`，内容如下：

`data1.jsonl`：

```json
{"field1" :  1, "field2" :  null}
{"field1" :  2, "field2" :  null}
{"field1" :  3, "field2" :  null}
```

`data2.jsonl`：

```json
{"field1" :  4, "field2" :  "Data4"}
{"field1" :  5, "field2" :  "Data5"}
{"field1" :  6, "field2" :  "Data5"}
```

`data3.jsonl`：

```json
{"field1" :  7, "field2" :  "Data7", "field3" :  [1, 2, 3]}
{"field1" :  8, "field2" :  "Data8", "field3" :  [4, 5, 6]}
{"field1" :  9, "field2" :  "Data9", "field3" :  [7, 8, 9]}
```

下面尝试对这 3 个文件进行 schema 推断：

```sql title="Query"
:) DESCRIBE file('data{1,2,3}.jsonl') SETTINGS schema_inference_mode='default'
```

```response title="Response"
┌─name───┬─type─────────────┐
│ field1 │ Nullable(Int64)  │
│ field2 │ Nullable(String) │
└────────┴──────────────────┘
```

如上所示，结果中没有来自文件 `data3.jsonl` 的 `field3` 字段。
这是因为 ClickHouse 首先尝试从文件 `data1.jsonl` 推断 schema，但由于字段 `field2` 中的值全为空值而失败，
随后尝试从 `data2.jsonl` 推断 schema 并成功，因此未读取文件 `data3.jsonl` 中的数据。

### 联合模式 {#default-schema-inference-mode-1}

在联合模式下，ClickHouse 假定各文件的 schema 可能不同，因此会推断所有文件的 schema，再将它们合并为一个统一的 schema。

假设有 3 个文件 `data1.jsonl`、`data2.jsonl` 和 `data3.jsonl`，内容如下：

`data1.jsonl`：

```json
{"field1" :  1}
{"field1" :  2}
{"field1" :  3}
```

`data2.jsonl`：

```json
{"field2" :  "Data4"}
{"field2" :  "Data5"}
{"field2" :  "Data5"}
```

`data3.jsonl`：

```json
{"field3" :  [1, 2, 3]}
{"field3" :  [4, 5, 6]}
{"field3" :  [7, 8, 9]}
```

下面尝试对这 3 个文件进行 schema 推断：

```sql title="Query"
:) DESCRIBE file('data{1,2,3}.jsonl') SETTINGS schema_inference_mode='union'
```

```response title="Response"
┌─name───┬─type───────────────────┐
│ field1 │ Nullable(Int64)        │
│ field2 │ Nullable(String)       │
│ field3 │ Array(Nullable(Int64)) │
└────────┴────────────────────────┘
```

可以看到，我们获得了所有文件中的全部字段。

注意：

* 由于部分文件可能缺少最终 schema 中的某些列，联合模式仅支持可读取列子集的格式 (如 JSONEachRow、Parquet、TSVWithNames 等) ，不支持其他格式 (如 CSV、TSV、JSONCompactEachRow 等) 。
* 如果 ClickHouse 无法从某个文件中推断出 schema，则会抛出异常。
* 如果文件数量很多，读取所有文件的 schema 可能会耗费大量时间。

## 自动格式检测 {#automatic-format-detection}

如果未指定数据格式，且无法通过文件扩展名确定，ClickHouse 将尝试根据文件内容检测其格式。

**示例：**

假设 `data` 的内容如下：

```csv
"a","b"
1,"Data1"
2,"Data2"
3,"Data3"
```

无需指定格式或结构，即可查看和查询此文件：

```sql
:) desc file(data);
```

```response
┌─name─┬─type─────────────┐
│ a    │ Nullable(Int64)  │
│ b    │ Nullable(String) │
└──────┴──────────────────┘
```

```sql
:) select * from file(data);
```

```response
┌─a─┬─b─────┐
│ 1 │ Data1 │
│ 2 │ Data2 │
│ 3 │ Data3 │
└───┴───────┘
```

<Note>
  ClickHouse 只能自动识别部分格式，且识别过程需要一定时间，因此建议始终显式指定格式。
</Note>