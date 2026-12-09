---
slug: /use-cases/AI/ai-powered-sql-generation
sidebarTitle: 'AI 驱动的 SQL 生成'
title: 'AI 驱动的 SQL 生成'
description: '本指南介绍如何使用 ClickHouse 客户端和 clickhouse-local 的 AI 助手探索数据，并根据自然语言生成和运行 SQL 查询。'
keywords: ['AI', 'SQL 生成', 'AI 助手', 'agent']
show_related_blogs: true
doc_type: 'guide'
---

[ClickHouse 客户端](/zh/concepts/features/interfaces/client)和 [clickhouse-local](/zh/concepts/features/tools-and-utilities/clickhouse-local) 内置了 [AI 助手](/zh/concepts/features/interfaces/client#ai-sql-generation)，可将自然语言问题转换为 SQL 查询，在当前连接上运行这些查询，并根据查询结果给出回答。在交互式提示符下，只需在问题前加上 `?` 前缀即可提问。

该助手是一个 agent：它不会盲目地只生成一条查询，而是借助以下工具逐步得出答案：

* `list_databases` - 列出服务器上的数据库
* `list_tables` - 列出某个数据库中的表
* `show_create_table` - 读取某个表的 `CREATE TABLE` 语句
* `consult_documentation` - 在内嵌文档 (`system.documentation` 表) 中查找某个实体
* `read_query_log` - 从 `system.user_query_log` 中读取你之前执行过的查询
* `run_readonly_query` - 在沙箱中直接运行只读查询，无需确认 (`readonly = 1`，时间上限 30 秒，数据量上限 10 GiB)
* `run_query` - 运行其他任意查询，需经你确认后执行

此外，它还能获取你在当前会话中最近运行的查询及其已截断的结果和错误消息，因此你可以直接询问“我上一条查询”或“那个错误”。它运行的查询会在你的终端中显示并执行，效果与你亲手输入完全相同。各工具具体允许执行哪些操作，请参阅[参考文档](/zh/concepts/features/interfaces/client#ai-sql-generation-usage)。

## 前置条件 {#prerequisites}

该助手需要配置模型提供商。最快捷的方式是直接开始提问：若尚未进行任何配置，首次提问时会引导您设置提供商，可以粘贴 Anthropic 或 OpenAI 的 API key、通过 Anthropic 的 `ant` 命令行工具登录，或使用您自己的模型服务器 (例如 Ollama) 。您也可以随时通过 `? login` 重新执行相同的设置，详见[以交互方式选择提供商](/zh/concepts/features/interfaces/client#ai-sql-generation-login)。

也可以通过环境变量设置 API key：

```bash
export ANTHROPIC_API_KEY=your_api_key
# or
export OPENAI_API_KEY=your_api_key
```

助手使用提供商的默认模型。输入 `? model` 可查看该提供商提供的模型并选择其他模型，或输入 `? model <name>` 按名称指定模型，详见[选择模型](/zh/concepts/features/interfaces/client#ai-sql-generation-model)。

或者，您也可以[提供配置文件](/zh/concepts/features/interfaces/client#ai-sql-generation-configuration)。若以上均未设置，助手将使用您所连接的服务器上的 [`aiGenerate`](/zh/sql-reference/functions/ai-functions) 函数。这要求服务器满足两个条件：已为 AI 函数配置默认凭证 (即 `ai_function_text_default_credentials` 设置) ，且 AI 函数未被禁用 (即 `allow_ai_functions` 设置，默认启用) ，详见[提供商](/zh/concepts/features/interfaces/client#ai-sql-generation-providers)。

## 连接到 ClickHouse SQL playground {#connecting-to-the-clickhouse-sql-playground}

我们将使用 [ClickHouse SQL playground](https://sql.clickhouse.com/) 来体验此功能。

我们可以使用以下命令连接到 ClickHouse SQL playground：

```bash
clickhouse client -mn \
--host sql-clickhouse.clickhouse.com \
--secure \
--user demo --password ''
```

<Note>
  我们假设你已安装 ClickHouse；如尚未安装，请参阅[安装指南](/zh/get-started/setup/install)
</Note>

## 用自然语言向 ClickHouse 提问 {#asking-clickhouse-questions-in-natural-language}

现在可以开始提问了！

### 查找房价高昂的住房市场 {#finding-expensive-housing-markets}

我们先来问一个关于房价的问题。SQL 试验场中包含一个英国房价数据集，AI 助手会自行发现该数据集：

```sql
? Can you tell me the most expensive place to buy a house in 2021?
```

按下 Enter 键后，助手会在运行过程中输出其工具调用和思考过程。输出大致如下 (已精简) ：

```text
⚙ list_databases
  ✓ amazon, bluesky, country, covid, default, dns, ...
⚙ list_tables (database: uk)
  ✓ uk_codes, uk_postcode_to_iso, uk_price_paid, ...
⚙ show_create_table (database: uk, table: uk_price_paid)
  ✓ CREATE TABLE uk.uk_price_paid (`price` UInt32, `date` Date, `postcode1` LowCardinality(String), ...
The uk_price_paid table has the prices and the locations. Let me average the prices per town for 2021.

:) SELECT town, district, county, round(avg(price), 2) AS avg_price, count() AS total_sales
   FROM uk.uk_price_paid
   WHERE date >= '2021-01-01' AND date <= '2021-12-31'
   GROUP BY town, district, county
   HAVING total_sales >= 10
   ORDER BY avg_price DESC
   LIMIT 10

┌─town───────────┬─district───────────────┬─county──────────┬──avg_price─┬─total_sales─┐
│ ILKLEY         │ HARROGATE              │ NORTH YORKSHIRE │    4310200 │          10 │
│ LONDON         │ CITY OF LONDON         │ GREATER LONDON  │ 4008117.32 │         311 │
│ LONDON         │ CITY OF WESTMINSTER    │ GREATER LONDON  │ 2847409.81 │        3984 │
│ LONDON         │ KENSINGTON AND CHELSEA │ GREATER LONDON  │  2331433.1 │        2594 │
│ EAST MOLESEY   │ RICHMOND UPON THAMES   │ GREATER LONDON  │ 2244845.83 │          12 │
│ LEATHERHEAD    │ ELMBRIDGE              │ SURREY          │ 2051836.42 │         102 │
│ VIRGINIA WATER │ RUNNYMEDE              │ SURREY          │ 1914137.53 │         169 │
│ REIGATE        │ MOLE VALLEY            │ SURREY          │ 1715780.89 │          18 │
│ BROADWAY       │ TEWKESBURY             │ GLOUCESTERSHIRE │ 1633421.05 │          19 │
│ OXFORD         │ SOUTH OXFORDSHIRE      │ OXFORDSHIRE     │ 1628319.07 │         405 │
└────────────────┴────────────────────────┴─────────────────┴────────────┴─────────────┘

Ilkley had the highest average price in 2021, but from only 10 sales. Among places with many sales,
the City of London stands out at about £4.0 million on average over 311 sales.
```

助手执行了以下步骤：

1. 模式发现 - 浏览了各个数据库，以及相关数据库中的表
2. 表分析 - 读取了 `uk_price_paid` 表的结构
3. 查询执行 - 根据你的问题和它发现的 schema 构建并运行了查询。该查询只读取一张普通表，因此作为只读查询直接运行，无需征得确认，其结果的显示方式与你亲自输入该查询时相同
4. 回答 - 读取查询结果并回答了问题

### 继续追问 {#finding-expensive-properties-in-greater-london}

在同一会话中，对话会在多次提问之间保留上下文，因此追问时无需重复之前已经说过的内容，助手也无需再次发现 schema：

```sql
? What about Greater London, across the years?
```

```text
The same table has the county. Let me break the Greater London prices down by district and year.

:) SELECT district, toYear(date) AS year, round(avg(price), 2) AS avg_price, count() AS total_sales
   FROM uk.uk_price_paid
   WHERE county = 'GREATER LONDON'
   GROUP BY district, year
   HAVING total_sales >= 10
   ORDER BY avg_price DESC
   LIMIT 10

┌─district────────────┬─year─┬───avg_price─┬─total_sales─┐
│ CITY OF LONDON      │ 2019 │ 14504772.73 │         299 │
│ CITY OF LONDON      │ 2017 │  6351366.11 │         367 │
│ CITY OF LONDON      │ 2016 │  5596348.25 │         243 │
│ CITY OF LONDON      │ 2023 │  5576333.72 │         252 │
│ CITY OF LONDON      │ 2018 │  4905094.54 │         523 │
│ CITY OF LONDON      │ 2021 │  4008117.32 │         311 │
│ CITY OF LONDON      │ 2025 │  3954212.39 │          56 │
│ CITY OF LONDON      │ 2014 │  3914057.39 │         416 │
│ CITY OF LONDON      │ 2022 │  3700867.19 │         290 │
│ CITY OF WESTMINSTER │ 2018 │  3562457.76 │        3346 │
└─────────────────────┴──────┴─────────────┴─────────────┘

The City of London is the most expensive district of Greater London in almost every year,
peaking in 2019 at about £14.5 million on average.
```

如需开始新的对话，请输入 `? clear`。

### 修改数据的查询 {#queries-that-change-data}

助手只会自动运行只读查询。其他任何操作——写入操作、DDL、`SET`，或可能访问服务器外部的读取操作 (例如表函数或使用 external engine 的表) ——都会先显示在提示符处，经您确认后才会运行。唯一的例外是读取 schema：对于基于外部系统 (`MySQL`、`PostgreSQL`、数据湖目录) 的数据库中的表，助手会直接从该系统拉取表定义，无需询问。它只读取元数据，且其中的凭证会被掩码处理——请参阅[安全](/zh/concepts/features/interfaces/client#ai-sql-generation-security)。确认提示如下所示：

```text
Run this query? [Y/n]
```

助手使用您的连接所具有的权限执行操作，因此凡是您自己无权执行的操作，它也无法执行。在 SQL 试验场中，`demo` 用户为只读用户，因此即使已确认，此类查询也会执行失败。