---
sidebarTitle: 'Интеграция со Spring'
keywords: ['java', 'jdbc', 'spring', 'spring boot', 'JdbcTemplate', 'RowSet', 'ZonedDateTime']
description: 'Интеграция приложений Spring с ClickHouse'
slug: /integrations/language-clients/java/spring-jdbc-template
title: 'Интеграция Spring с ClickHouse'
doc_type: 'guide'
integration:
  - support_level: 'core'
  - category: 'language_client'
---

В этом руководстве рассматриваются различные аспекты интеграции приложений Spring с ClickHouse: конфигурация,
API для доступа к данным, преобразование типов, а также ограничения используемых абстракций Spring.

## `JdbcTemplate` {#jdbc-template}

`JdbcTemplate` — это абстракция Spring для выполнения операций JDBC и управления связанными с ними ресурсами. В этом разделе
рассматриваются его API для чтения: функции обратного вызова, преобразователи строк (row mappers), вспомогательные методы для запросов и наборы строк (row sets). Выбор API важен, поскольку каждый
из них скрывает свою логику итерации, сопоставления, буферизации и возврата данных из `ResultSet` драйвера.

### Способы чтения данных {#jdbc-template-reading-data}

`JdbcTemplate` предоставляет несколько API для получения данных, работающих с одним и тем же результатом драйвера JDBC:

| API                                             | Взаимодействие с результатом драйвера                          | Особенности поведения или ограничения                                           |
| ----------------------------------------------- | -------------------------------------------------------------- | ------------------------------------------------------------------------------- |
| `RowCallbackHandler`                            | Получает открытый `ResultSet`, установленный на текущую строку | Spring перемещает курсор; функция обратного вызова не возвращает значение       |
| `ResultSetExtractor`                            | Получает весь открытый `ResultSet`                             | Экстрактор управляет перемещением курсора и формирует возвращаемое значение     |
| `RowMapper`                                     | Получает открытый `ResultSet` один раз для каждой строки       | Spring собирает все сопоставленные объекты в возвращаемый `List`                |
| `queryForObject`, `queryForList`, `queryForMap` | Используют встроенное в Spring сопоставление результатов       | Приложение не выбирает, какие геттеры JDBC выполняют преобразование             |
| `queryForRowSet` (`SqlRowSet`)                  | Копирует значения из результата драйвера в `CachedRowSet`      | Чтения выполняются без связи с драйвером и используют кэшированные объекты Java |

Рекомендуется использовать эти перегрузки `query`, поскольку они работают с открытым `ResultSet` драйвера, не копируя его предварительно в набор
строк:

* `RowCallbackHandler` — для эффективной независимой построчной (row-by-row) обработки.
* `ResultSetExtractor` — для полного контроля над итерацией и формированием результата.
* `RowMapper` — когда действительно требуется вернуть список. Прямой доступ к результату JDBC делает преобразование типов более
  предсказуемым и переносимым, чем зависимость от конкретной реализации `CachedRowSet`.

<Warning>
  **Обработка временных меток при использовании `queryForRowSet()`**

  `queryForRowSet()` отличается от других методов `queryFor*`: перед возвратом он считывает весь `ResultSet` драйвера в
  отсоединённый `CachedRowSet`. Возвращаемый Spring объект `SqlRowSet` не поддерживает
  `getObject(column, Class)`, поэтому вызов вида `getObject("event_time", ZonedDateTime.class)` завершается ошибкой
  `Not supported yet`.

  Для `DateTime` и `DateTime64` задайте
  `jdbc_type_mappings=DateTime64=java.time.ZonedDateTime,DateTime=java.time.ZonedDateTime` в параметре
  `data-source-properties` пула соединений. После этого кэшированное значение можно прочитать нетипизированным вызовом
  `(ZonedDateTime) rowSet.getObject("event_time")`. Это сопоставление применяется ко всем вызовам `getObject(column)` в
  рамках соединения, а не только к наборам строк. Подробнее см.
  [руководство по значениям Date/Time](/ru/integrations/language-clients/java/jdbc_date_time_guide).
</Warning>

В следующем примере используется рекомендуемый API с функцией обратного вызова. `JdbcTemplate` перемещает курсор и вызывает функцию обратного вызова
один раз для каждой строки; сама функция обратного вызова не должна вызывать `next()`:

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

Полное описание API и контрактов функций обратного вызова см. в
[документации Spring JDBC](https://docs.spring.io/spring-framework/reference/data-access/jdbc/core.html).