---
slug: /concepts/features/security/secret-masking
sidebarTitle: '机密信息脱敏'
title: '机密信息脱敏'
description: 'ClickHouse 会在查询日志、系统表、服务器日志和错误消息中隐藏哪些凭证'
doc_type: 'reference'
keywords: ['security', 'secrets', 'credentials', 'masking', 'password', 'token', 'query_log', 'SHOW CREATE']
---

ClickHouse 会隐藏查询、表和字典定义、设置以及 URL 中出现的凭证，被隐藏的值将替换为 `[HIDDEN]`。

## 哪些内容会被脱敏 {#what-is-masked}

* URL 中的 userinfo 部分 ([RFC 3986，第 3.2.1 节](https://datatracker.ietf.org/doc/html/rfc3986#section-3.2.1)) ：`https://user:password@host/` 会显示为 `https://[HIDDEN]@host/`。整个 userinfo 都会被隐藏，因为单凭用户名本身就可能是一个令牌。
* 预签名或签名 URL 的参数：AWS S3 (SigV2 和 SigV4，例如 `X-Amz-Signature`、`X-Amz-Credential`、`X-Amz-Security-Token`、`AWSAccessKeyId`、`Signature`) 、Google Cloud Storage (`X-Goog-*`、`GoogleAccessId`) 以及 Azure SAS (`sig`) 。
* 名称属于常见凭证名称的 URL 查询参数：即名称中包含 `secret`、`password`、`passwd`、`token`、`credential`、`signature` 或 `key`，或名称恰好为 `sig` 的参数。匹配时不区分大小写，并在百分号解码后进行。例如 `access_token`、`api_key` 和 `client_secret`。
* 已知连接字符串中的机密字段：Azure (`AccountKey`、`SharedAccessSignature`) 、MongoDB，以及 ODBC 的 `connection_string`。
* 由函数、表函数、表引擎、数据库引擎或字典源声明为机密的参数、设置和字典源字段，例如 `s3` 的访问密钥、`mysql` 的密码，或字典源的 `password`。机密参数以字面量形式直接传入时会被脱敏。

## 适用范围 {#where-it-applies}

凡是可能显示凭证的地方，都会应用相同的脱敏处理：

* `SHOW CREATE`，以及 `system.tables` 的 `create_table_query` 和 `engine_full` 列。
* `system.query_log`、`system.processes` 和服务器日志中的查询文本。字符串字面量中的 URL 同样会被脱敏。
* 错误消息：返回给客户端的消息、`system.query_log.exception`、`system.errors`、`system.error_log`、`system.dictionaries` 的 `last_exception` 列，以及 `system.kafka_consumers` 中的异常。
* 日志消息：服务器日志、发送给客户端的日志以及 `system.text_log`，包括其 `value1` 至 `value10` 列。
* `EXPLAIN` 的输出 (除非用户有权查看机密信息，见下文) ，以及 `system.query_log.query_plan` 中的文本。
* 其他显示 URL 的系统表，例如 `system.schema_inference_cache`。

在错误和日志消息中，无论消息来源如何，上述 URL 和连接字符串规则都适用于文本中的所有 URL 和连接字符串。对于查询在其文本中隐藏的值 (例如 `encrypt` 的私钥或声明为机密的参数) ，只要长度不少于 8 字节，在该查询的错误和日志消息中同样会被隐藏。

当 [`display_secrets_in_show_and_select`](/zh/reference/settings/server-settings/settings/other#display_secrets_in_show_and_select) 和 [`format_display_secrets_in_show_and_select`](/zh/reference/settings/formats/format#format_display_secrets_in_show_and_select) 均已启用时，拥有 `displaySecretsInShowAndSelect` 特权的用户可以在 `SHOW CREATE` 的结果中以及对系统表执行 `SELECT` 时看到这些值。

## 哪些内容不会被脱敏 {#what-is-not-masked}

脱敏是根据凭证所在的位置来识别凭证的，而不是根据其形式。凭证若出现在其他任何位置，都会原样显示：

* 名称不在上述列表中的查询参数，例如 `https://example.com/data.csv?Pr1vate=xxx`。
* 位于 URL 路径中的凭证，例如 `https://example.com/xxx/data.csv`。
* 表函数或引擎中拼写错误或无法识别的参数名称。
* 不符合 RFC 3986 规范的 URL。
* 无法解析的查询。其文本仅会依据 URL 和连接字符串规则以及 [`query_masking_rules`](/zh/reference/settings/server-settings/settings/query#query_masking_rules) 进行脱敏。
* 在错误消息或 `system.query_log.query_plan` 中经过变换后显示的查询值，例如经过编码、截断、拆分，或由 `extractURLParameter` 等函数提取出的值。
* 以表达式而非字面量形式编写的机密参数，例如 `CAST('...' AS Tuple(UInt64, UInt64))` 或来自 `WITH` 的值。查询文本会隐藏该表达式，但错误消息或日志消息中仍可能显示其中的值。
* 为规避脱敏而刻意编写的凭证，例如包含已转义字符的 URL (如 `'https:\x2f\x2fuser:password@host/'`) ，或通过 `concat` 拼接而成的 URL。脱敏旨在防止意外泄露，但无法阻止用户故意以脱敏无法识别的形式写入凭证。

## 如何传递凭证 {#how-to-pass-credentials}

请通过 ClickHouse 指定的方式传递凭证：

* 表函数或引擎的专用参数，例如 `s3` 的访问密钥参数。
* HTTP 请求头：对于在请求头中接收令牌的服务，可使用 `url` 的 `headers` 参数或 `HTTP` 字典源的 `headers` 传递。
* [命名集合](/zh/concepts/features/configuration/server-config/named-collections)，可确保凭证完全不出现在查询中。

## 自定义脱敏规则 {#custom-masking-rules}

如需隐藏其他敏感内容 (例如查询文本和日志消息中的个人数据) ，请在服务器配置中设置 [`query_masking_rules`](/zh/reference/settings/server-settings/settings/query#query_masking_rules)。