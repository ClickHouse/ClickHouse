---
sidebarTitle: 'Spring 集成'
keywords: ['java', 'jdbc', 'spring', 'spring boot', 'JdbcTemplate', 'RowSet', 'ZonedDateTime']
description: '将 Spring 应用程序与 ClickHouse 集成'
slug: /integrations/language-clients/java/spring-jdbc-template
title: '将 Spring 与 ClickHouse 集成'
doc_type: 'guide'
integration:
  - support_level: 'core'
  - category: 'language_client'
---

本指南从多个方面介绍如何将 Spring 应用程序与 ClickHouse 集成，包括配置、
数据访问 API、类型转换，以及相关 Spring 抽象层的局限性。

## `JdbcTemplate` {#jdbc-template}

`JdbcTemplate` 是 Spring 提供的抽象层，用于执行 JDBC 操作并管理相关资源。本节重点介绍其读取类 API：回调函数、行映射器、便捷查询方法以及行集。API 的选择至关重要，因为每种 API 都以不同方式封装了从驱动程序的 `ResultSet` 中迭代、映射、缓冲和返回数据的逻辑。

### 读取数据的方式 {#jdbc-template-reading-data}

`JdbcTemplate` 基于同一个 JDBC 驱动程序结果提供了多种数据获取 API：

| API                                             | 与驱动程序结果的交互方式                   | 具体行为或限制                         |
| ----------------------------------------------- | ---------------------------- | ------------------------------- |
| `RowCallbackHandler`                            | 接收定位在当前行的活动 `ResultSet`      | 由 Spring 推进游标；回调函数不返回值          |
| `ResultSetExtractor`                            | 接收完整的活动 `ResultSet`          | 由 extractor 控制游标迭代并构造返回值        |
| `RowMapper`                                     | 每行接收一次活动 `ResultSet`         | Spring 将每个映射后的对象收集到返回的 `List` 中 |
| `queryForObject`, `queryForList`, `queryForMap` | 使用 Spring 内置的结果映射            | 应用程序无法选择由哪些 JDBC getter 执行转换    |
| `queryForRowSet` (`SqlRowSet`)                  | 将驱动程序结果中的值复制到 `CachedRowSet` 中 | 读取操作与驱动程序断开连接，使用已缓存的 Java 对象      |

建议优先使用以下 `query` 重载，因为它们直接操作驱动程序的活动 `ResultSet`，无需先将其复制到行集中：

* `RowCallbackHandler`：适用于高效、相互独立的逐行处理。
* `ResultSetExtractor`：适用于需要完全控制迭代和结果构造的场景。
* `RowMapper`：适用于确实需要返回列表的场景。与依赖特定的 `CachedRowSet` 实现相比，直接访问 JDBC 结果能让类型转换
  更可预测、更可移植。

<Warning>
  **使用 `queryForRowSet()` 时的时间戳处理**

  `queryForRowSet()` 与其他 `queryFor*` 方法不同：它会在返回之前将整个驱动程序 `ResultSet` 读取到一个
  断开连接的 `CachedRowSet` 中。Spring 返回的 `SqlRowSet` 不支持
  `getObject(column, Class)`，因此诸如 `getObject("event_time", ZonedDateTime.class)` 之类的调用会失败，并报错
  `Not supported yet`。

  对于 `DateTime` 和 `DateTime64`，请在连接池的
  `data-source-properties` 中配置 `jdbc_type_mappings=DateTime64=java.time.ZonedDateTime,DateTime=java.time.ZonedDateTime`。之后即可通过不带类型参数的
  `(ZonedDateTime) rowSet.getObject("event_time")` 调用读取已缓存的值。此映射会作用于该连接上的所有 `getObject(column)` 调用，
  而不仅限于行集。详情请参阅
  [Date/Time 值指南](/zh/integrations/language-clients/java/jdbc_date_time_guide)。
</Warning>

以下示例使用推荐的回调函数 API。`JdbcTemplate` 会推进游标，并针对每一行调用一次回调函数；
回调函数不应调用 `next()`：

```java
public void processSignals(JdbcTemplate jdbcTemplate, long locationId) {
    String sql = "SELECT device_id, value, event_time "
            + "FROM iot_signals "
            + "WHERE location_id = ? "
            + "ORDER BY event_time";

    jdbcTemplate.query(
        sql,
        (ResultSet rs) -> {
            String deviceId = rs.getString("device_id");
            double value = rs.getDouble("value");
            ZonedDateTime eventTime = rs.getObject("event_time", ZonedDateTime.class);
            // process the row
        },
        locationId);
}
```

有关完整的 API 及回调函数约定，请参阅
[Spring JDBC 文档](https://docs.spring.io/spring-framework/reference/data-access/jdbc/core.html)。