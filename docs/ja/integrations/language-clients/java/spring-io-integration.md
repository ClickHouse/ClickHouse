---
sidebarTitle: 'Spring とのインテグレーション'
keywords: ['java', 'jdbc', 'spring', 'spring boot', 'JdbcTemplate', 'RowSet', 'ZonedDateTime']
description: 'Spring アプリケーションと ClickHouse の統合'
slug: /integrations/language-clients/java/spring-jdbc-template
title: 'Spring と ClickHouse の統合'
doc_type: 'guide'
integration:
  - support_level: 'core'
  - category: 'language_client'
---

このガイドでは、Spring アプリケーションと ClickHouse の統合について、設定、
データアクセス API、型変換、関連する Spring の抽象化における制限事項など、さまざまな観点から説明します。

## `JdbcTemplate` {#jdbc-template}

`JdbcTemplate` は、JDBC 操作の実行とそのリソース管理を担う Spring の抽象化レイヤーです。このセクションでは、
読み取り系の API、すなわちコールバック、行マッパー、簡易クエリメソッド、行セットを取り上げます。各 API は、ドライバーの `ResultSet` からデータを反復処理し、マッピング、バッファリングして返すロジックを
それぞれ異なる形で隠蔽しているため、どの API を選ぶかが重要になります。

### データの読み取り方法 {#jdbc-template-reading-data}

`JdbcTemplate` は、同じ JDBCドライバーの結果に対して複数の取得 API を提供します。

| API                                             | ドライバーの結果との関わり方                    | 固有の動作または制限                                    |
| ----------------------------------------------- | --------------------------------- | --------------------------------------------- |
| `RowCallbackHandler`                            | 現在の行に位置する生存中の `ResultSet` を受け取る   | カーソルは Spring が進め、コールバックは値を返さない                |
| `ResultSetExtractor`                            | 生存中の `ResultSet` 全体を受け取る          | エクストラクターがカーソルの反復を制御し、戻り値を構築する                 |
| `RowMapper`                                     | 行ごとに 1 回、生存中の `ResultSet` を受け取る   | マッピングされたすべてのオブジェクトを、Spring が戻り値の `List` に収集する |
| `queryForObject`, `queryForList`, `queryForMap` | Spring の組み込みの結果マッピングを使用する         | どの JDBC ゲッターで変換を行うかをアプリケーション側で選択できない          |
| `queryForRowSet` (`SqlRowSet`)                  | ドライバーの結果の値を `CachedRowSet` にコピーする | 読み取りはドライバーから切り離され、キャッシュされた Java オブジェクトを使用する   |

以下の `query` オーバーロードは、ドライバーの生存中の `ResultSet` を行セットにコピーすることなく直接操作するため、こちらを優先して使用してください。

* 効率的かつ独立した行ごとの処理には `RowCallbackHandler`。
* 反復処理と結果の構築を完全に制御するには `ResultSetExtractor`。
* 意図してリストを返す場合は `RowMapper`。JDBC の結果に直接アクセスするため、特定の `CachedRowSet` 実装に依存する場合と比べて、型変換の挙動を予測しやすく、
  移植可能になります。

<Warning>
  **`queryForRowSet()` におけるタイムスタンプの扱い**

  `queryForRowSet()` は他の `queryFor*` メソッドとは異なり、値を返す前にドライバーの `ResultSet` 全体を
  切り離された `CachedRowSet` に読み込みます。Spring が返す `SqlRowSet` は
  `getObject(column, Class)` をサポートしていないため、`getObject("event_time", ZonedDateTime.class)` のような呼び出しは
  `Not supported yet` で失敗します。

  `DateTime` および `DateTime64` については、接続プールの `data-source-properties` で
  `jdbc_type_mappings=DateTime64=java.time.ZonedDateTime,DateTime=java.time.ZonedDateTime` を設定してください。
  これにより、キャッシュされた値を型指定なしの
  `(ZonedDateTime) rowSet.getObject("event_time")` 呼び出しで読み取れるようになります。このマッピングは行セットに限らず、
  その接続上のすべての `getObject(column)` 呼び出しに適用されます。詳細は
  [Date/Time 値ガイド](/ja/integrations/language-clients/java/jdbc_date_time_guide)を参照してください。
</Warning>

以下の例では、推奨されるコールバック API を使用します。`JdbcTemplate` がカーソルを進め、行ごとに 1 回コールバックを
呼び出すため、コールバック内で `next()` を呼び出さないでください。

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

API およびコールバックの仕様の全容については、
[Spring JDBC のドキュメント](https://docs.spring.io/spring-framework/reference/data-access/jdbc/core.html)を参照してください。