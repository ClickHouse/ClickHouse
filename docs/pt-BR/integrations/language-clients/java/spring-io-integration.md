---
sidebarTitle: 'Integração com Spring'
keywords: ['java', 'jdbc', 'spring', 'spring boot', 'JdbcTemplate', 'RowSet', 'ZonedDateTime']
description: 'Integração de aplicações Spring com o ClickHouse'
slug: /integrations/language-clients/java/spring-jdbc-template
title: 'Integração do Spring com o ClickHouse'
doc_type: 'guide'
integration:
  - support_level: 'core'
  - category: 'language_client'
---

Este guia aborda diferentes aspectos da integração de aplicações Spring com o ClickHouse, incluindo configuração,
APIs de acesso a dados, conversão de tipos e as limitações das abstrações do Spring envolvidas.

## `JdbcTemplate` {#jdbc-template}

`JdbcTemplate` é a abstração do Spring para executar operações JDBC e gerenciar seus recursos. Esta seção se concentra
em suas APIs de leitura: callbacks, mapeadores de linhas, métodos de conveniência para consultas e conjuntos de linhas. A escolha da API é importante porque cada
uma encapsula uma lógica diferente para iterar, mapear, fazer a bufferização e retornar os dados do `ResultSet` do driver.

### Formas de leitura de dados {#jdbc-template-reading-data}

O `JdbcTemplate` oferece várias APIs de obtenção sobre o mesmo resultado do driver JDBC:

| API                                             | Interação com o resultado do driver                            | Comportamento específico ou limitação                                                 |
| ----------------------------------------------- | -------------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| `RowCallbackHandler`                            | Recebe o `ResultSet` ativo na linha atual                      | O Spring avança o cursor; o callback não retorna valor                                |
| `ResultSetExtractor`                            | Recebe o `ResultSet` ativo completo                            | O extractor controla a iteração do cursor e constrói o valor de retorno               |
| `RowMapper`                                     | Recebe o `ResultSet` ativo uma vez por linha                   | O Spring reúne todos os objetos mapeados na `List` retornada                          |
| `queryForObject`, `queryForList`, `queryForMap` | Usam o mapeamento de resultados integrado do Spring            | A aplicação não escolhe quais getters JDBC realizam a conversão                       |
| `queryForRowSet` (`SqlRowSet`)                  | Copia os valores do resultado do driver para um `CachedRowSet` | As leituras ficam desconectadas do driver e usam os objetos Java armazenados em cache |

Prefira estas sobrecargas de `query`, pois elas operam sobre o `ResultSet` ativo do driver sem copiá-lo antes para um conjunto de
linhas:

* `RowCallbackHandler` para processamento row-by-row eficiente e independente.
* `ResultSetExtractor` para controle total sobre a iteração e a construção do resultado.
* `RowMapper` quando a intenção for de fato retornar uma lista. O acesso direto ao resultado JDBC torna a conversão de tipos mais
  previsível e portável do que depender de uma implementação específica de `CachedRowSet`.

<Warning>
  **Tratamento de timestamp com `queryForRowSet()`**

  O `queryForRowSet()` difere dos outros métodos `queryFor*`: ele lê todo o `ResultSet` do driver para um
  `CachedRowSet` desconectado antes de retornar. O `SqlRowSet` retornado pelo Spring não suporta
  `getObject(column, Class)`, portanto uma chamada como `getObject("event_time", ZonedDateTime.class)` falha com
  `Not supported yet`.

  Para `DateTime` e `DateTime64`, configure
  `jdbc_type_mappings=DateTime64=java.time.ZonedDateTime,DateTime=java.time.ZonedDateTime` nas
  `data-source-properties` do pool de conexões. Assim, o valor armazenado em cache pode ser lido com a chamada não tipada
  `(ZonedDateTime) rowSet.getObject("event_time")`. Esse mapeamento se aplica a todas as chamadas `getObject(column)` na
  conexão, não apenas a conjuntos de linhas. Consulte o
  [guia de valores Date/Time](/pt-BR/integrations/language-clients/java/jdbc_date_time_guide) para mais detalhes.
</Warning>

O exemplo a seguir usa a API de callback recomendada. O `JdbcTemplate` avança o cursor e invoca o callback
uma vez para cada linha; o callback não deve chamar `next()`:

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

Para a referência completa da API e dos contratos de callback, consulte a
[documentação do Spring JDBC](https://docs.spring.io/spring-framework/reference/data-access/jdbc/core.html).