---
sidebarTitle: 'Integración con Spring'
keywords: ['java', 'jdbc', 'spring', 'spring boot', 'JdbcTemplate', 'RowSet', 'ZonedDateTime']
description: 'Integración de aplicaciones Spring con ClickHouse'
slug: /integrations/language-clients/java/spring-jdbc-template
title: 'Integración de Spring con ClickHouse'
doc_type: 'guide'
integration:
  - support_level: 'core'
  - category: 'language_client'
---

Esta guía aborda distintos aspectos de la integración de aplicaciones Spring con ClickHouse, como la configuración,
las API de acceso a datos, la conversión de tipos y las limitaciones de las abstracciones de Spring que intervienen.

## `JdbcTemplate` {#jdbc-template}

`JdbcTemplate` es la abstracción de Spring para ejecutar operaciones JDBC y gestionar sus recursos. Esta sección se centra
en sus API de lectura: callbacks, mapeadores de filas, métodos de consulta de conveniencia y conjuntos de filas. La elección de la API es importante porque cada
una encapsula una lógica distinta para iterar, mapear, almacenar en búfer y devolver los datos del `ResultSet` del controlador.

### Formas de leer datos {#jdbc-template-reading-data}

`JdbcTemplate` ofrece varias API de obtención que operan sobre el mismo resultado del controlador JDBC:

| API                                             | Interacción con el resultado del controlador                        | Comportamiento o limitación específicos                                                             |
| ----------------------------------------------- | ------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| `RowCallbackHandler`                            | Recibe el `ResultSet` activo posicionado en la fila actual          | Spring avanza el cursor; el callback no devuelve ningún valor                                       |
| `ResultSetExtractor`                            | Recibe el `ResultSet` activo completo                               | El extractor controla la iteración del cursor y construye el valor de retorno                       |
| `RowMapper`                                     | Recibe el `ResultSet` activo una vez por fila                       | Spring recopila todos los objetos mapeados en la `List` devuelta                                    |
| `queryForObject`, `queryForList`, `queryForMap` | Usan la correspondencia de resultados integrada de Spring           | La aplicación no elige qué getters JDBC realizan la conversión                                      |
| `queryForRowSet` (`SqlRowSet`)                  | Copia los valores del resultado del controlador a un `CachedRowSet` | Las lecturas se realizan desconectadas del controlador y usan los objetos Java almacenados en caché |

Es preferible usar estas sobrecargas de `query`, ya que operan sobre el `ResultSet` activo del controlador sin copiarlo antes en un conjunto
de filas:

* `RowCallbackHandler` para un procesamiento row-by-row eficiente e independiente.
* `ResultSetExtractor` para tener control total sobre la iteración y la construcción del resultado.
* `RowMapper` cuando realmente se quiere devolver una lista. El acceso directo al resultado JDBC hace que la conversión de tipos sea más
  predecible y portable que depender de una implementación concreta de `CachedRowSet`.

<Warning>
  **Manejo de marcas de tiempo con `queryForRowSet()`**

  `queryForRowSet()` se diferencia de los demás métodos `queryFor*` en que lee todo el `ResultSet` del controlador en un
  `CachedRowSet` desconectado antes de devolver el resultado. El `SqlRowSet` que devuelve Spring no admite
  `getObject(column, Class)`, por lo que una llamada como `getObject("event_time", ZonedDateTime.class)` falla con
  `Not supported yet`.

  Para `DateTime` y `DateTime64`, configure
  `jdbc_type_mappings=DateTime64=java.time.ZonedDateTime,DateTime=java.time.ZonedDateTime` en las
  `data-source-properties` del grupo de conexiones. Así, el valor almacenado en caché puede leerse con la llamada sin tipo
  `(ZonedDateTime) rowSet.getObject("event_time")`. Esta correspondencia se aplica a todas las llamadas `getObject(column)` de la
  conexión, no solo a los conjuntos de filas. Consulte la
  [guía de valores Date/Time](/es/integrations/language-clients/java/jdbc_date_time_guide) para más detalles.
</Warning>

El siguiente ejemplo usa la API de callback recomendada. `JdbcTemplate` avanza el cursor e invoca el callback
una vez por cada fila; el callback no debe llamar a `next()`:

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

Para conocer la API completa y los contratos de los callbacks, consulte la
[documentación de Spring JDBC](https://docs.spring.io/spring-framework/reference/data-access/jdbc/core.html).