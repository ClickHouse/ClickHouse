---
description: 'ClickHouse PostgreSQL 线协议接口文档'
sidebarTitle: 'PostgreSQL 接口'
slug: /concepts/features/connect-to-clickhouse/protocols/compatibility/postgresql
title: 'PostgreSQL 接口'
doc_type: 'reference'
---

import { CloudNotSupportedBadge } from "/snippets/zh/components/CloudNotSupportedBadge/CloudNotSupportedBadge.jsx";

<CloudNotSupportedBadge />

<Tip>
  欢迎了解我们的 [ClickHouse Managed Postgres](/zh/products/managed-postgres/overview) 服务。该服务基于与计算资源物理共置的 NVMe 存储，对于磁盘受限的工作负载，其性能相比使用 EBS 等网络附加存储的替代方案最高可提升 10 倍；此外，您还可以通过 ClickPipes 中的 Postgres 变更数据捕获连接器将 Postgres 数据复制到 ClickHouse。
</Tip>

ClickHouse 支持 PostgreSQL 线协议，因此您可以使用 Postgres 客户端连接到 ClickHouse。从某种意义上说，ClickHouse 可以伪装成一个 PostgreSQL 实例，这样一来，即使某些 PostgreSQL 客户端应用程序 (例如亚马逊 Redshift) 尚未获得 ClickHouse 的直接支持，您也可以用它们连接到 ClickHouse。

要启用 PostgreSQL 线协议，请在服务器的配置文件中添加 [postgresql&#95;port](/zh/reference/settings/server-settings/settings/postgresql#postgresql_port) 设置。例如，您可以在 `config.d` 文件夹中新建一个 XML 文件来定义该端口：

```xml
<clickhouse>
    <postgresql_port>9005</postgresql_port>
</clickhouse>
```

启动 ClickHouse 服务器，然后查找一条类似下方所示、包含 **Listening for PostgreSQL compatibility protocol** 的日志消息：

```response
{} <Information> Application: Listening for PostgreSQL compatibility protocol: 127.0.0.1:9005
```

## 将 psql 连接到 ClickHouse {#connect-psql-to-clickhouse}

以下命令演示了如何将 PostgreSQL 客户端 `psql` 连接到 ClickHouse：

```bash
psql -p [port] -h [hostname] -U [username] [database_name]
```

例如：

```bash
psql -p 9005 -h 127.0.0.1 -U alice default
```

<Note>
  `psql` 客户端要求使用密码登录，因此无法以未设置密码的 `default` 用户进行连接。请为 `default` 用户设置密码，或改用其他用户登录。
</Note>

`psql` 客户端会提示输入密码：

```response
Password for user alice:
psql (14.2, server 22.3.1.1)
WARNING: psql major version 14, server major version 22.
         Some psql features might not work.
Type "help" for help.

default=>
```

大功告成！现在，您的 PostgreSQL 客户端已连接到 ClickHouse，所有命令和查询都会在 ClickHouse 上执行。

<Note>
  PostgreSQL 协议目前仅支持明文密码。
</Note>

## COPY {#copy}

引入版本：v25.8.0

通过 PostgreSQL 协议连接时，ClickHouse 可以执行 PostgreSQL 的 `COPY` 语句，在表与客户端之间传输行数据。其他接口不支持 `COPY`，会返回 `UNKNOWN_TYPE_OF_QUERY`。

```sql
COPY table_name [(column [, ...])] TO STDOUT [[WITH] (option [, ...])]
COPY (query) TO STDOUT [[WITH] (option [, ...])]
COPY table_name [(column [, ...])] FROM STDIN [[WITH] (option [, ...])]
```

* `COPY ... TO STDOUT` 将表中的行或查询结果发送给客户端。`COPY ... FROM STDIN` 插入客户端发送的行。只有在客户端发送完所有行且这些行全部解析完成后，才会执行插入；因此，如果复制操作被客户端中止，或者数据无法解析，则不会插入任何行。
* 数据采用 PostgreSQL 文本格式 (制表符分隔，为默认格式) 或 CSV 格式 (`FORMAT csv`) 。`HEADER` 会在输出时添加包含列名的首行，在读取时则跳过该行。不支持二进制格式。
* `DELIMITER` 和 `QUOTE` 仅接受对应格式的默认值 (`QUOTE` 仅适用于 CSV) ；`NULL` 仅接受 `'\N'`，在使用 CSV 时也可为空字符串 (即 CSV 的默认值) 。不支持其他选项，例如 `ENCODING` 或 `FORCE_QUOTE`。不支持与服务器上的文件或程序之间的复制。
* `COPY` 只能以简单查询的方式运行，即 `psql` 发送它的方式。通过扩展查询协议 (`Parse`、`Bind` 和 `Execute` 消息) 发送的 `COPY` 会被拒绝，并返回错误 `COPY is not supported in extended PostgreSQL protocol queries`。

例如，使用 `psql` 时：

```bash
psql -p 9005 -h 127.0.0.1 -U alice default -c "COPY (SELECT number, number * 2 AS doubled FROM numbers(3)) TO STDOUT WITH (FORMAT csv, HEADER)"
```

```response
"number","doubled"
0,0
1,2
2,4
```

`psql` 的 `\copy` 命令通过 `COPY ... FROM STDIN` 加载本地文件：

```bash
psql -p 9005 -h 127.0.0.1 -U alice default -c "\copy events FROM 'events.csv' WITH (FORMAT csv)"
```

```response
COPY 3
```

## 使用 SSL {#using-ssl}

如果您的 ClickHouse 实例已配置 SSL/TLS，则 `postgresql_port` 也将沿用相同的设置 (安全客户端和非安全客户端共用该端口) 。

各客户端使用 SSL 连接的方法各不相同。以下命令演示了如何传入证书和私钥，使 `psql` 安全地连接到 ClickHouse：

```bash
psql "port=9005 host=127.0.0.1 user=alice dbname=default sslcert=/path/to/certificate.pem sslkey=/path/to/key.pem sslrootcert=/path/to/rootcert.pem sslmode=verify-ca"
```

## 使用 SCRAM-SHA-256 配置 ClickHouse 用户身份验证 {#using-scram-sha256}

为确保 ClickHouse 中用户身份验证的安全性，建议使用 SCRAM-SHA-256 协议。请在 users.xml 文件中指定 `password_scram_sha256_hex` 元素来配置用户。密码哈希必须使用 num&#95;iterations=4096 生成。

请确保 psql 客户端支持 SCRAM-SHA-256，并在建立连接时协商使用该机制。

以下是用户 `user_with_sha256` (密码为 `abacaba`) 的配置示例：

```xml
<user_with_sha256>
    <password_scram_sha256_hex>04e7a70338d7af7bb6142fe7e19fef46d9b605f3e78b932a60e8200ef9154976</password_scram_sha256_hex>
</user_with_sha256>
```

有关 SSL 设置的更多详情，请参阅 [PostgreSQL 文档](https://jdbc.postgresql.org/documentation/head/ssl-client.html)。