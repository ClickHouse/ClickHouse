---
sidebarTitle: 'Spring 통합'
keywords: ['java', 'jdbc', 'spring', 'spring boot', 'JdbcTemplate', 'RowSet', 'ZonedDateTime']
description: 'Spring 애플리케이션과 ClickHouse 통합'
slug: /integrations/language-clients/java/spring-jdbc-template
title: 'Spring과 ClickHouse 통합'
doc_type: 'guide'
integration:
  - support_level: 'core'
  - category: 'language_client'
---

이 가이드에서는 Spring 애플리케이션을 ClickHouse와 통합할 때 고려해야 할 여러 측면을 다룹니다. 구성,
데이터 액세스 API, 타입 변환, 그리고 관련 Spring 추상화의 제한 사항을 설명합니다.

## `JdbcTemplate` {#jdbc-template}

`JdbcTemplate`은 JDBC 작업을 실행하고 관련 리소스를 관리하는 Spring의 추상화 계층입니다. 이 섹션에서는
콜백, 행 매퍼(row mapper), 편의 쿼리 메서드, 행 집합(row set) 등 읽기 API를 중점적으로 다룹니다. API마다 드라이버의 `ResultSet`에서
데이터를 순회하고, 매핑하고, 버퍼링하고, 반환하는 로직을 각기 다른 방식으로 감추고 있으므로 어떤 API를 선택하느냐가 중요합니다.

### 데이터 읽기 방법 {#jdbc-template-reading-data}

`JdbcTemplate`은 동일한 JDBC 드라이버 결과를 대상으로 여러 가지 조회 API를 제공합니다:

| API                                             | 드라이버 결과와의 상호작용                                | 고유 동작 또는 제한 사항                              |
| ----------------------------------------------- | --------------------------------------------- | ------------------------------------------- |
| `RowCallbackHandler`                            | 현재 행(current row)에 위치한 활성 `ResultSet`을 전달받습니다 | Spring이 커서(Cursor)를 이동시키며, 콜백은 값을 반환하지 않습니다 |
| `ResultSetExtractor`                            | 활성 `ResultSet` 전체를 전달받습니다                     | 익스트랙터가 커서 반복을 제어하고 반환값을 구성합니다               |
| `RowMapper`                                     | 행마다 한 번씩 활성 `ResultSet`을 전달받습니다               | Spring이 매핑된 모든 객체를 반환되는 `List`에 담습니다        |
| `queryForObject`, `queryForList`, `queryForMap` | Spring의 내장 결과 매핑을 사용합니다                       | 변환에 사용할 JDBC getter를 애플리케이션에서 선택할 수 없습니다    |
| `queryForRowSet` (`SqlRowSet`)                  | 드라이버 결과의 값을 `CachedRowSet`으로 복사합니다            | 읽기는 드라이버와 분리된 상태에서 캐시된 Java 객체를 사용합니다       |

다음 `query` 오버로드는 드라이버의 활성 `ResultSet`을 행 집합으로 먼저 복사하지 않고 직접 처리하므로 이를 사용하는 것이 좋습니다:

* `RowCallbackHandler`: 효율적이고 독립적인 row-by-row 처리에 사용합니다.
* `ResultSetExtractor`: 반복 및 결과 구성을 완전히 제어해야 할 때 사용합니다.
* `RowMapper`: 리스트 반환이 목적일 때 사용합니다. JDBC 결과에 직접 접근하면 특정 `CachedRowSet` 구현에 의존할 때보다
  타입 변환을 더 예측 가능하고 이식 가능하게 처리할 수 있습니다.

<Warning>
  **`queryForRowSet()`의 타임스탬프 처리**

  `queryForRowSet()`은 다른 `queryFor*` 메서드와 다르게 동작합니다. 반환하기 전에 드라이버의 `ResultSet` 전체를
  연결이 분리된 `CachedRowSet`으로 읽어 들입니다. Spring이 반환하는 `SqlRowSet`은
  `getObject(column, Class)`를 지원하지 않으므로, `getObject("event_time", ZonedDateTime.class)`와 같은 호출은
  `Not supported yet` 오류와 함께 실패합니다.

  `DateTime` 및 `DateTime64`는 연결 풀의
  `data-source-properties`에 `jdbc_type_mappings=DateTime64=java.time.ZonedDateTime,DateTime=java.time.ZonedDateTime`을 구성하십시오. 그러면 캐시된 값을 타입을 지정하지 않는
  `(ZonedDateTime) rowSet.getObject("event_time")` 호출로 읽을 수 있습니다. 이 매핑은 행 집합뿐 아니라 해당 연결의 모든 `getObject(column)` 호출에
  적용됩니다. 자세한 내용은
  [Date/Time 값 가이드](/ko/integrations/language-clients/java/jdbc_date_time_guide)를 참조하십시오.
</Warning>

다음 예시는 권장되는 콜백 API를 사용합니다. `JdbcTemplate`이 커서를 이동시키며 행마다 한 번씩 콜백을
호출하므로, 콜백에서 `next()`를 호출해서는 안 됩니다:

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

API 및 콜백 계약 전체에 대한 내용은
[Spring JDBC 문서](https://docs.spring.io/spring-framework/reference/data-access/jdbc/core.html)를 참조하십시오.