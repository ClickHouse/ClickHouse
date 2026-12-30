---
description: '使用 clickhouse-local 在无需服务器的情况下处理数据指南'
sidebarTitle: 'clickhouse-local'
slug: /operations/utilities/clickhouse-local
title: 'clickhouse-local'
doc_type: 'reference'
---

## 何时使用 clickhouse-local，而不是 ClickHouse {#when-to-use-clickhouse-local-vs-clickhouse}

`clickhouse-local` 是 ClickHouse 的一个易用版本，非常适合那些希望使用 SQL 快速处理本地和远程文件、又不想安装完整数据库服务器的开发者。借助 `clickhouse-local`，开发者可以直接在命令行中使用 SQL 命令 (采用 [ClickHouse SQL 方言](/zh/reference/home)) ，从而以简单高效的方式使用 ClickHouse 的各项功能，而无需完整安装 ClickHouse。`clickhouse-local` 的一大优势在于，安装 [clickhouse-client](/zh/concepts/features/tools-and-utilities/clickhouse-local) 时它就已随附安装。这意味着开发者无需经历复杂的安装流程，即可快速开始使用 `clickhouse-local`。

虽然 `clickhouse-local` 非常适合用于开发、测试和文件处理，但它并不适合为终端用户或应用程序提供服务。在这些场景中，建议使用开源版 [ClickHouse](/zh/get-started/setup/install)。ClickHouse 是一个强大的 OLAP 数据库，专为处理大规模分析型工作负载而设计。它能够快速高效地处理大型数据集上的复杂查询，因此非常适合对高性能要求极高的生产环境。此外，ClickHouse 还提供复制、分片和高可用等丰富功能，这些功能对于扩展系统以处理大型数据集并为应用程序提供服务至关重要。如果你需要处理更大规模的数据集，或为终端用户或应用程序提供服务，我们建议使用开源 ClickHouse，而不是 `clickhouse-local`。

尽管 `clickhouse-local` 可以[接受网络连接](#starting-listeners)，但每个已连接的客户端都将获得对本地文件的无限制访问权限、执行命令的能力以及管理员特权，因此切勿将其用于多用户场景——请参阅[多用户场景](#multi-user-scenarios)。

请阅读下方文档，了解 `clickhouse-local` 的示例用例，例如[查询本地文件](#query_data_in_file)或[读取 S3 中的 Parquet 文件](#query-data-in-a-parquet-file-in-aws-s3)。

## 下载 clickhouse-local {#download-clickhouse-local}

`clickhouse-local` 使用与运行 ClickHouse 服务器 和 `clickhouse-client` 相同的 `clickhouse` 二进制文件执行。下载最新版本最简单的方法是使用以下命令：

```bash
curl https://clickhouse.com/ | sh
```

<Note>
  你刚下载的二进制文件可以运行各种 ClickHouse 工具和实用工具。如果你想将 ClickHouse 作为数据库服务器运行，请参阅[快速入门](/zh/get-started/setup/install)。
</Note>

## 使用 SQL 查询文件中的数据 {#query_data_in_file}

`clickhouse-local` 的一个常见用途是对文件执行临时查询：无需先将数据插入表中。`clickhouse-local` 可以将文件中的数据流式导入临时表，并执行你的 SQL。

如果文件与 `clickhouse-local` 位于同一台机器上，只需指定要加载的文件即可。下面的 `reviews.tsv` 文件包含部分 Amazon 产品评论样本：

```bash
./clickhouse local -q "SELECT * FROM 'reviews.tsv'"
```

此命令是以下命令的简写：

```bash
./clickhouse local -q "SELECT * FROM file('reviews.tsv')"
```

ClickHouse 会根据文件扩展名识别该文件使用的是制表符分隔格式。如果你需要显式指定格式，只需添加 [ClickHouse 众多输入格式之一](/zh/reference/formats/index)：

```bash
./clickhouse local -q "SELECT * FROM file('reviews.tsv', 'TabSeparated')"
```

`file` 表函数 会创建一个表，你可以使用 `DESCRIBE` 查看推断出的 schema：

```bash
./clickhouse local -q "DESCRIBE file('reviews.tsv')"
```

<Tip>
  允许在文件名中使用通配符 (参见[通配符替换](/zh/reference/functions/table-functions/file#globs-in-path)) 。

  示例：

  ```bash
  ./clickhouse local -q "SELECT * FROM 'reviews*.jsonl'"
  ./clickhouse local -q "SELECT * FROM 'review_?.csv'"
  ./clickhouse local -q "SELECT * FROM 'review_{1..3}.csv'"
  ```
</Tip>

数据不必位于本地：可使用 URL 替代文件名，URL 协议会选择相应的表引擎 (`http://` 和 `https://` 的读取方式与 [url](/zh/reference/functions/table-functions/url) 函数相同，`s3://` 与 [s3](/zh/reference/functions/table-functions/s3) 函数相同，`file://` 与 [file](/zh/reference/functions/table-functions/file) 函数相同) ：

```bash
./clickhouse local -q "SELECT * FROM 'https://datasets-documentation.s3.eu-west-3.amazonaws.com/aapl_stock.csv' LIMIT 3"
./clickhouse local -q "SELECT count() FROM 's3://clickhouse-public-datasets/hits_compatible/athena_partitioned/hits_1.parquet'"
```

```response
marketplace    Nullable(String)
customer_id    Nullable(Int64)
review_id    Nullable(String)
product_id    Nullable(String)
product_parent    Nullable(Int64)
product_title    Nullable(String)
product_category    Nullable(String)
star_rating    Nullable(Int64)
helpful_votes    Nullable(Int64)
total_votes    Nullable(Int64)
vine    Nullable(String)
verified_purchase    Nullable(String)
review_headline    Nullable(String)
review_body    Nullable(String)
review_date    Nullable(Date)
```

我们来找出评分最高的产品：

```bash
./clickhouse local -q "SELECT
    argMax(product_title,star_rating),
    max(star_rating)
FROM file('reviews.tsv')"
```

```response
Monopoly Junior Board Game    5
```

## 查询 AWS S3 中 Parquet 文件的数据 {#query-data-in-a-parquet-file-in-aws-s3}

如果你在 S3 中有一个文件，可以使用 `clickhouse-local` 和 `s3` 表函数直接在原位置查询该文件 (无需先将数据插入 ClickHouse 表中) 。我们在一个公共 bucket 中有一个名为 `house_0.parquet` 的文件，其中包含英国已售房产的价格数据。让我们来看看它有多少行：

```bash
./clickhouse local -q "
SELECT count()
FROM s3('https://datasets-documentation.s3.eu-west-3.amazonaws.com/house_parquet/house_0.parquet')"
```

文件中有 270 万行：

```response
2772030
```

查看 ClickHouse 根据文件推断出的 schema 往往很有帮助：

```bash
./clickhouse local -q "DESCRIBE s3('https://datasets-documentation.s3.eu-west-3.amazonaws.com/house_parquet/house_0.parquet')"
```

```response
price    Nullable(Int64)
date    Nullable(UInt16)
postcode1    Nullable(String)
postcode2    Nullable(String)
type    Nullable(String)
is_new    Nullable(UInt8)
duration    Nullable(String)
addr1    Nullable(String)
addr2    Nullable(String)
street    Nullable(String)
locality    Nullable(String)
town    Nullable(String)
district    Nullable(String)
county    Nullable(String)
```

来看看哪些街区最贵：

```bash
./clickhouse local -q "
SELECT
    town,
    district,
    count() AS c,
    round(avg(price)) AS price,
    bar(price, 0, 5000000, 100)
FROM s3('https://datasets-documentation.s3.eu-west-3.amazonaws.com/house_parquet/house_0.parquet')
GROUP BY
    town,
    district
HAVING c >= 100
ORDER BY price DESC
LIMIT 10"
```

```response
LONDON    CITY OF LONDON    886    2271305    █████████████████████████████████████████████▍
LEATHERHEAD    ELMBRIDGE    206    1176680    ███████████████████████▌
LONDON    CITY OF WESTMINSTER    12577    1108221    ██████████████████████▏
LONDON    KENSINGTON AND CHELSEA    8728    1094496    █████████████████████▉
HYTHE    FOLKESTONE AND HYTHE    130    1023980    ████████████████████▍
CHALFONT ST GILES    CHILTERN    113    835754    ████████████████▋
AMERSHAM    BUCKINGHAMSHIRE    113    799596    ███████████████▉
VIRGINIA WATER    RUNNYMEDE    356    789301    ███████████████▊
BARNET    ENFIELD    282    740514    ██████████████▊
NORTHWOOD    THREE RIVERS    184    731609    ██████████████▋
```

<Tip>
  当您准备好将文件数据插入 ClickHouse 时，请启动 ClickHouse 服务器，并将 `file` 和 `s3` 表函数的结果插入 `MergeTree` 表。更多详情，请参阅[快速入门](/zh/get-started/setup/install)。
</Tip>

## 格式转换 {#format-conversions}

你可以使用 `clickhouse-local` 在不同格式之间进行数据转换。示例：

```bash
$ clickhouse-local --input-format JSONLines --output-format CSV --query "SELECT * FROM table" < data.json > data.csv
```

可根据文件扩展名自动识别格式：

```bash
$ clickhouse-local --query "SELECT * FROM table" < data.json > data.csv
```

作为简写，你也可以使用 `--copy` 参数这样写：

```bash
$ clickhouse-local --copy < data.json > data.csv
```

## 用法 {#usage}

默认情况下，`clickhouse-local` 可以访问同一主机上 ClickHouse 服务器的数据，且不依赖服务器配置。它还支持通过 `--config-file` 参数加载服务器配置。数据存储在主目录下专门存放应用程序数据的目录中 (在 Linux 上为 `$XDG_DATA_HOME/clickhouse-local` 或 `~/.local/share/clickhouse-local`，在 macOS 上为 `~/Library/Application Support/clickhouse-local`) ，因此多次运行之间数据会保留。可传入 `--path` 以使用其他位置，或传入 `--tmp` 以使用一个唯一的临时目录，该目录会在退出时删除。同一目录同一时间只能由一个实例使用。

如果未指定 `--config-file`，`clickhouse-local` 会依次在以下位置查找配置文件，并使用找到的第一个文件：

1. `./config.xml`、`./config.yaml`、`./config.yml`
2. `./clickhouse-local.xml`、`./clickhouse-local.yaml`、`./clickhouse-local.yml`
3. `$HOME/.clickhouse-local/config.xml`、`$HOME/.clickhouse-local/config.yaml`、`$HOME/.clickhouse-local/config.yml`
4. `/etc/clickhouse-local/config.xml`、`/etc/clickhouse-local/config.yaml`、`/etc/clickhouse-local/config.yml`

配置文件可以使用 XML 或 YAML 编写，格式与 ClickHouse 服务器相同，参见[“配置文件”](/zh/operations/configuration-files)。

基本用法 (Linux) ：

```bash
$ clickhouse-local --structure "table_structure" --input-format "format_of_incoming_data" --query "query"
```

基本用法 (Mac) ：

```bash
$ ./clickhouse local --structure "table_structure" --input-format "format_of_incoming_data" --query "query"
```

<Note>
  也可通过 WSL2 在 Windows 上使用 `clickhouse-local`。
</Note>

参数：

* `-S`, `--structure` — 输入数据的表结构。
* `--input-format` — 输入格式，默认为 `TSV`。
* `-F`, `--file` — 数据路径，默认为 `stdin`。
* `-q`, `--query` — 要执行的查询，以 `;` 作为分隔符。`--query` 可以指定多次，例如 `--query "SELECT 1" --query "SELECT 2"`。不能与 `--queries-file` 同时使用。
* `--queries-file` - 包含待执行查询的文件路径。`--queries-file` 可以指定多次，例如 `--query queries1.sql --query queries2.sql`。不能与 `--query` 同时使用。
* `--multiquery, -n` – 指定后，可在 `--query` 选项后列出多个以分号分隔的查询。为方便起见，也可以省略 `--query`，直接在 `--multiquery` 后传入查询。
* `-N`, `--table` — 用于存放输出数据的表名，默认为 `table`。
* `-f`, `--format`, `--output-format` — 输出格式，默认为 `TSV`。
* `-d`, `--database` — 默认数据库，默认为 `_local`。
* `--stacktrace` — 发生异常时是否转储调试输出。
* `--echo [ <bool> ]` — 在执行前打印每个查询。接受可选的布尔值。在交互模式中默认启用，在批次模式中默认禁用。注意：由于 `--echo` 现在接受可选值，紧跟在单独的 `--echo` 后面的查询位置参数会被当作它的值；请改用 `--echo --query "..."`、`--echo -q "..."`、`--echo=false`，或通过管道传入 `stdin`。
* `--echo-formatted [ <bool> ]` — 格式化回显的查询。接受可选的布尔值。在交互模式中默认启用，在批次模式中默认禁用。
* `--echo-query-id [ <bool> ]` — 在执行前打印 `query_id`。接受可选的布尔值。在交互模式中默认启用，在批次模式中默认禁用。
* `--echo-query-separator <string>` — 在格式化回显的查询前打印此分隔符 (需要 `--echo-formatted`) ，这样更容易区分输入的查询与其重新格式化后的回显。默认为空 (禁用) 。
* `--highlight`, `--hilite` `<bool>` — 切换命令提示符和回显查询的语法高亮。默认启用。仅在输出到终端时应用高亮。
* `--hints <bool>` — 当光标位于输入末尾时，显示输入时自动补全提示 (内联 &quot;ghost&quot; 文本) ，给出最佳匹配建议。可使用 Up/Down (或 Ctrl-Up/Ctrl-Down) 浏览提示；使用 Tab 或 Right 接受内联提示；`Enter` 仅在已显式选中某个提示后才会接受该提示，否则会运行查询；`Tab` 还会打开经典补全列表。需要启用 `--highlight` (提示需要颜色) 。建议提示还需要建议机制，因此 `--disable_suggestion` 会将其关闭；客户端的 [`/`-commands](/zh/interfaces/client#slash-commands) 是静态列表，只要启用 `--hints` 和 `--highlight` 就会持续显示提示。即使关闭提示，`Tab` 也可补全 `/`-commands。默认启用。
* `--verbose` — 输出更多查询执行细节。
* `--logger.console` — 输出到控制台。
* `--logger.log` — 日志文件名。
* `--logger.level` — 日志级别。
* `--ignore-error` — 查询失败时不中止处理：错误会报告到 `stderr`，然后继续处理下一个查询。由于错误会被忽略，即使部分查询失败，进程仍会以成功状态码退出。
* `-c`, `--config-file` — 配置文件路径，其格式与 ClickHouse 服务器 相同。未指定时，`clickhouse-local` 会自行查找其主配置文件，参见[“配置文件”](#configuration-files)；仅当所查找的文件均不存在时，配置才为空。
* `--path` — 数据目录。默认使用用户主目录下专门存放应用数据的目录 (Linux 上为 `$XDG_DATA_HOME/clickhouse-local` 或 `~/.local/share/clickhouse-local`，macOS 上为 `~/Library/Application Support/clickhouse-local`) ，数据在多次运行之间会保留。
* `--tmp` — 为数据使用一个唯一的临时目录，退出时会自动删除该目录 (旧版本中的默认行为即是如此) 。如果指定了 `--path`，则此选项不生效。
* `--no-system-tables` — 不加载系统表。
* `--help` — `clickhouse-local` 的参数参考。
* `-V`, `--version` — 打印版本信息并退出。

此外，每个 ClickHouse 配置变量也都有对应的参数，这些参数通常比 `--config-file` 更常用。

### 配置文件 {#configuration-files}

传入 `--config-file` 时，`clickhouse-local` 会使用该路径；如果文件不存在，则会报错并退出。

省略 `--config-file` 时，`clickhouse-local` 会按以下顺序使用找到的第一个配置文件：

1. `./config.xml`、`./config.yaml` 或 `./config.yml`
2. `./clickhouse-local.xml`、`./clickhouse-local.yaml` 或 `./clickhouse-local.yml`
3. `~/.clickhouse-local/config.xml`、`~/.clickhouse-local/config.yaml` 或 `~/.clickhouse-local/config.yml`
4. `/etc/clickhouse-local/config.xml`、`/etc/clickhouse-local/config.yaml` 或 `/etc/clickhouse-local/config.yml`

与 `clickhouse-server` 一样，主配置文件同级的合并目录中的 `.xml`、`.yaml`、`.yml` 和 `.conf` 文件也会被合并进主配置文件：`config.xml` 对应 `config.d` 和 `conf.d`，`clickhouse-local.yaml` 对应 `clickhouse-local.d` 和 `conf.d`，以此类推。

即使没有主配置文件，当前目录下的合并目录依然生效：`./config.d` 和 `./conf.d` 会被合并到内置于二进制文件 中的最小配置里。这使得目录本身具有自描述性——例如，使用

```yaml title="config.d/datasets.yaml"
storage_configuration:
  disks:
    datasets:
      type: object_storage
      object_storage_type: s3
      metadata_type: plain_rewritable
      endpoint: https://data.clickhouse.com/public-datasets/db/
      no_sign_request: true
      readonly: true
      skip_access_check: true
```

在该目录下启动的每个 `clickhouse-local` 都会拥有 `datasets` disk，无需为其创建 `config.xml`。

## 命令 {#commands}

### LS 命令 {#ls-command}

列出当前工作目录中 clickhouse-local 可访问的所有文件。

你可以在交互模式下这样运行：

```sql title="Query"
ClickHouse local version 26.3.1.1.

:) ls

SELECT _file AS file
FROM file('*', 'One')
ORDER BY file ASC
```

```text title="Response"
┌─file────────┐
│ file1.csv   │
│ file2.json  │
│ file3.xml   │
└─────────────┘
```

你也可以通过 `-q` 参数将其作为查询执行：

```sh
./clickhouse-local -q ls
```

```text title="Response"
file1.csv
file2.json
file3.xml
```

### CLEAR 命令 {#clear-command}

清除终端屏幕 (类似于 Linux 上的 `clear` 命令，或许多终端中的 Ctrl+L) 。这是一个客户端侧操作：不会发送到 SQL 引擎。

在 `clickhouse-local` 中，该元命令会在 **交互式** 模式以及 **`-q`** 和 **`--queries-file`** 输入中被识别 (与 `-q` 走相同的客户端路径，思路上类似 `ls`) ，因此单独输入 `clear` 不会产生 `UNKNOWN_IDENTIFIER` 错误。远程 **`clickhouse-client --queries-file`** 的行为保持不变：文件内容仍然只会作为 SQL 执行 (不支持文本级元命令) 。

在 `clickhouse-client` 中，它仅在 **交互式** 模式下可被识别。使用 **`-q`** 或查询文件时，`clear` 仍会按 SQL 解析，因此自动化场景会保持之前的报错行为，而不会让拼写错误变成无提示的空操作。

支持的形式：`clear`、`CLEAR`、`/clear` (可选的末尾 `;` 会被忽略) 。如果标准输出不是终端 (例如通过管道传递输出时) ，该元命令在可识别的情况下仍会被接受，但不会输出控制序列。

对于 `clickhouse-local` 和 `-q`：

```sh
./clickhouse-local -q clear
```

## 示例 {#examples}

```bash title="Query"
$ echo -e "1,2\n3,4" | clickhouse-local --structure "a Int64, b Int64" \
    --input-format "CSV" --query "SELECT * FROM table"
Read 2 rows, 32.00 B in 0.000 sec., 5182 rows/sec., 80.97 KiB/sec.
1   2
3   4
```

前一个示例与以下内容相同：

```bash title="Query"
$ echo -e "1,2\n3,4" | clickhouse-local -n --query "
    CREATE TABLE table (a Int64, b Int64) ENGINE = File(CSV, stdin);
    SELECT a, b FROM table;
    DROP TABLE table;"
Read 2 rows, 32.00 B in 0.000 sec., 4987 rows/sec., 77.93 KiB/sec.
1   2
3   4
```

你无需使用 `stdin` 或 `--file` 参数，也可以通过 [`file` 表函数](/zh/reference/functions/table-functions/file) 打开任意多个文件：

```bash title="Query"
$ echo 1 | tee 1.tsv
1

$ echo 2 | tee 2.tsv
2

$ clickhouse-local --query "
    select * from file('1.tsv', TSV, 'a int') t1
    cross join file('2.tsv', TSV, 'b int') t2"
1    2
```

现在让我们输出每个 Unix 用户对应的 memory user：

```bash title="Query"
$ ps aux | tail -n +2 | awk '{ printf("%s\t%s\n", $1, $4) }' \
    | clickhouse-local --structure "user String, mem Float64" \
        --query "SELECT user, round(sum(mem), 2) as memTotal
            FROM table GROUP BY user ORDER BY memTotal DESC FORMAT Pretty"
```

```text title="Response"
Read 186 rows, 4.15 KiB in 0.035 sec., 5302 rows/sec., 118.34 KiB/sec.
┏━━━━━━━━━━┳━━━━━━━━━━┓
┃ user     ┃ memTotal ┃
┡━━━━━━━━━━╇━━━━━━━━━━┩
│ bayonet  │    113.5 │
├──────────┼──────────┤
│ root     │      8.8 │
├──────────┼──────────┤
...
```

## 启动 TCP 和 HTTP 监听器 {#starting-listeners}

`clickhouse-local` 可以转换为一个轻量级服务器，用于接受 TCP (native protocol) 和 HTTP 连接。当你希望让其他 ClickHouse 工具或应用程序访问正在运行的 `clickhouse-local` 实例中的数据库和表时，这会很有用。请注意，每个传入连接都会获得各自独立的会话：交互式 `clickhouse-local` 会话中的临时表和会话级设置对外部连接不可见。

使用 `SYSTEM START LISTEN` 打开监听器，使用 `SYSTEM STOP LISTEN` 关闭它：

```bash
clickhouse-local \
    --listen_host 127.0.0.1 \
    --tcp_port 9000 \
    --http_port 8123 \
    --query "
        SYSTEM START LISTEN TCP;
        SYSTEM START LISTEN HTTP;
        SELECT * FROM url('http://127.0.0.1:8123/?query=SELECT+42', LineAsString);
        SYSTEM STOP LISTEN TCP;
        SYSTEM STOP LISTEN HTTP;
    "
```

`--listen_host`、`--tcp_port` 和 `--http_port` 选项用于配置绑定地址和端口。默认端口为：TCP 使用 `9000`，HTTP 使用 `8123`。

HTTP 监听器会使用与默认 `clickhouse-server` 配置相同的宽松请求头响应 CORS 预检请求，因此 Web 应用程序无需额外配置即可从浏览器对其执行查询，包括从 `file://` URL 打开的 Web UI，其源为 `null`。要对此进行限制，请在通过 `--config-file` 传入的配置文件中定义自己的 `http_options_response` 部分；这将完全替换默认设置。

<Warning>
  **安全**

  默认情况下，`clickhouse-local` 使用临时用户配置运行，因此它开启的任何监听器都不进行身份验证。除非你已通过将 `users_config` 设置指向自定义 `users.xml` (例如通过 `--config-file`) 显式配置用户和访问控制，否则请绑定到回环地址 (`127.0.0.1` 或 `::1`) 。如果在未启用身份验证的情况下监听非回环地址，任何能够访问所选端口的人不仅可以获取本地实例的数据，还可以访问文件，并能以运行 `clickhouse-local` 的 OS 用户的特权执行命令，参见[多用户场景](#multi-user-scenarios)。

  请注意，浏览器仍可访问回环地址：只要 HTTP 监听器处于打开状态，你访问的任何网页都可以查询本地实例，并且借助默认 CORS 请求头读取结果。
</Warning>

### 多用户场景 {#multi-user-scenarios}

<Note>
  `clickhouse-local` 的监听器仅面向单个用户，即启动它并使用自己的工具进行连接的那个用户。对于多用户场景，例如多个人员或应用拥有不同的特权，或者存在任何您不会允许其登录您 OS 账户的客户端，请改用 [`clickhouse-server`](/zh/get-started/setup/install)。
</Note>

`clickhouse-local` 是一个面向其运行用户本地环境的工具，因此它取消了 `clickhouse-server` 对查询施加的限制。这一点适用于整个进程：监听器接受的每个连接都拥有与 `clickhouse-local` 自身会话相同的能力。已连接的客户端可以执行以下操作：

* **读写任意文件。** `clickhouse-server` 将文件访问限制在 [`user_files_path`](/zh/reference/settings/server-settings/settings/user#user_files_path) 目录内。`clickhouse-local` 没有这样的目录：查询可以读取、列出、创建和覆盖运行 `clickhouse-local` 的 OS 用户可访问的所有文件。可借助 [`file`](/zh/reference/functions/table-functions/file) 和 [`filesystem`](/zh/reference/functions/table-functions/filesystem) 表函数、[`file`](/zh/reference/functions/regular-functions/files#file) 函数、[`File`](/zh/reference/engines/table-engines/special/file) 表引擎、[`Filesystem`](/zh/reference/engines/database-engines/filesystem) 和 [`SQLite`](/zh/reference/engines/database-engines/sqlite) 数据库引擎来实现，甚至只需将路径用作表名即可，例如 `SELECT * FROM '/path/to/data.csv'`。可访问的文件包括私钥、云服务凭据、shell 配置文件以及进程的环境变量 (`/proc/self/environ`) 。
* **运行命令。** `clickhouse-server` 仅接受管理员编写的配置文件中使用 [`EXECUTABLE`](/zh/reference/statements/create/dictionary/sources/executable-file) 和 [`EXECUTABLE_POOL`](/zh/reference/statements/create/dictionary/sources/executable-pool) 数据源的字典，并拒绝通过查询创建此类字典。而 `clickhouse-local` 允许执行 `CREATE DICTIONARY ... SOURCE(EXECUTABLE(COMMAND '...'))`，且命令由 shell 执行，因此查询可以运行任意程序。
* **以管理员身份操作。** 除非通过 `users_config` 配置了用户，否则唯一的用户是 `default`：它没有密码，允许从任意地址连接，并拥有管理员特权，包括访问管理。每个连接都可以读取、修改和删除实例中的所有数据，更改任意设置 (不存在设置约束或配额) ，在 `system.processes` 中查看并终止其他会话的查询，关闭监听器，以及通过 `SYSTEM SHUTDOWN` 终止进程。它还可以创建用户；若数据目录是持久化的，这些用户会保存在其中，重启后依然存在。
* **连接任意主机。** `clickhouse-local` 不应用 [`remote_url_allow_hosts`](/zh/reference/settings/server-settings/settings/remote#remote_url_allow_hosts) 限制，因此面向外部数据源的表函数和引擎 (例如 `url`、`s3`、`remote`、`mysql` 和 `postgresql`) 可以从您的机器向任意地址发送请求，包括回环接口上和内部网络中的服务。
* **使用内省函数。** [内省函数](/zh/reference/functions/regular-functions/introspection)默认处于启用状态 (参见 [`allow_introspection_functions`](/zh/reference/settings/session-settings/allow#allow_introspection_functions)) ，因此客户端可以将进程的堆栈跟踪 (例如 `system.stack_trace` 中的堆栈跟踪) 解析为符号名称和源码位置。

为用户配置密码和受限特权只是增加了身份验证，并不能恢复上述限制。被授予文件访问权限 (对 `FILE` 的 `READ` 和 `WRITE`) 的用户将能访问整个文件系统，而不仅限于某个专用目录；若再获得 `CREATE DICTIONARY` 授权，还能运行命令。`file` 函数根本不检查授权，因此即使没有任何文件授权的用户也能读取所有文件。

此外，这些监听器不支持 TLS：`clickhouse-local` 中的 `SYSTEM START LISTEN` 仅开启普通的 `TCP` 和 `HTTP` 监听器，因此密码、查询和数据均以明文形式在网络上传输。

所有这些操作都以运行 `clickhouse-local` 的 OS 用户的特权执行，该用户通常就是你的个人账户；而 `clickhouse-server` 通常运行在一个专用账户下，该账户除了自身数据之外不拥有任何其他内容。在由多个 OS 用户共享的机器上，回环地址对所有用户都可访问：在默认无需身份验证的配置下，该机器上的其他用户只要连接到该监听器，就能读取你的文件，并以你的账户身份执行命令。

## 相关内容 {#related-content-1}

* [使用 clickhouse-local 从本地文件中提取、转换并查询数据](https://clickhouse.com/blog/extracting-converting-querying-local-files-with-sql-clickhouse-local)
* [将数据导入 ClickHouse - 第 1 部分](https://clickhouse.com/blog/getting-data-into-clickhouse-part-1)
* [探索海量真实世界数据集：ClickHouse 中 100 多年的天气记录](https://clickhouse.com/blog/real-world-data-noaa-climate-data)
* 博客：[使用 clickhouse-local 从本地文件中提取、转换并查询数据](https://clickhouse.com/blog/extracting-converting-querying-local-files-with-sql-clickhouse-local)