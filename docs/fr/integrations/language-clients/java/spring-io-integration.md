---
sidebarTitle: 'Intégration avec Spring'
keywords: ['java', 'jdbc', 'spring', 'spring boot', 'JdbcTemplate', 'RowSet', 'ZonedDateTime']
description: 'Intégration des applications Spring avec ClickHouse'
slug: /integrations/language-clients/java/spring-jdbc-template
title: 'Intégrer Spring à ClickHouse'
doc_type: 'guide'
integration:
  - support_level: 'core'
  - category: 'language_client'
---

Ce guide aborde différents aspects de l’intégration des applications Spring avec ClickHouse, notamment la configuration,
les API d’accès aux données, la conversion de types et les limites des abstractions Spring concernées.

## `JdbcTemplate` {#jdbc-template}

`JdbcTemplate` est l&#39;abstraction de Spring permettant d&#39;exécuter des opérations JDBC et de gérer les ressources associées. Cette section porte
sur ses API de lecture : fonctions de rappel, row mappers, méthodes de requête utilitaires et row sets. Le choix de l&#39;API a son importance, car chacune
masque une logique différente pour itérer, mapper, mettre en tampon et renvoyer les données issues du `ResultSet` du driver.

### Méthodes de lecture des données {#jdbc-template-reading-data}

`JdbcTemplate` fournit plusieurs API de récupération reposant sur le même ensemble de résultats du driver JDBC :

| API                                             | Interaction avec l&#39;ensemble de résultats du driver                            | Comportement spécifique ou limitation                                                 |
| ----------------------------------------------- | --------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| `RowCallbackHandler`                            | Reçoit le `ResultSet` actif positionné sur la ligne en cours                      | Spring fait avancer le curseur ; la fonction de rappel ne renvoie pas de valeur       |
| `ResultSetExtractor`                            | Reçoit l&#39;intégralité du `ResultSet` actif                                     | L&#39;extracteur contrôle l&#39;itération du curseur et construit la valeur de retour |
| `RowMapper`                                     | Reçoit le `ResultSet` actif une fois par ligne                                    | Spring regroupe tous les objets mappés dans la `List` renvoyée                        |
| `queryForObject`, `queryForList`, `queryForMap` | Utilisent la correspondance des résultats intégrée à Spring                       | L&#39;application ne choisit pas les getters JDBC qui effectuent la conversion        |
| `queryForRowSet` (`SqlRowSet`)                  | Copie les valeurs de l&#39;ensemble de résultats du driver dans un `CachedRowSet` | Les lectures sont déconnectées du driver et utilisent les objets Java mis en cache    |

Privilégiez ces surcharges de `query`, car elles opèrent sur le `ResultSet` actif du driver sans le copier au préalable dans un row
set :

* `RowCallbackHandler` pour un traitement row-by-row efficace et indépendant.
* `ResultSetExtractor` pour un contrôle total de l&#39;itération et de la construction de l&#39;ensemble de résultats.
* `RowMapper` lorsque vous souhaitez effectivement renvoyer une liste. L&#39;accès direct à l&#39;ensemble de résultats JDBC rend la conversion de types plus
  prévisible et plus portable que le recours à une implémentation particulière de `CachedRowSet`.

<Warning>
  **Gestion des timestamps avec `queryForRowSet()`**

  `queryForRowSet()` se distingue des autres méthodes `queryFor*` : elle lit l&#39;intégralité du `ResultSet` du driver dans un
  `CachedRowSet` déconnecté avant de rendre la main. Le `SqlRowSet` renvoyé par Spring ne prend pas en charge
  `getObject(column, Class)` ; un appel tel que `getObject("event_time", ZonedDateTime.class)` échoue donc avec l&#39;erreur
  `Not supported yet`.

  Pour `DateTime` et `DateTime64`, configurez
  `jdbc_type_mappings=DateTime64=java.time.ZonedDateTime,DateTime=java.time.ZonedDateTime` dans les
  `data-source-properties` du pool de connexions. La valeur mise en cache peut alors être lue avec l&#39;appel non typé
  `(ZonedDateTime) rowSet.getObject("event_time")`. Cette correspondance s&#39;applique à tous les appels `getObject(column)` sur la
  connexion, et pas uniquement aux row sets. Pour plus de détails, consultez le
  [guide des valeurs Date/Time](/fr/integrations/language-clients/java/jdbc_date_time_guide).
</Warning>

L&#39;exemple suivant utilise l&#39;API de fonction de rappel recommandée. `JdbcTemplate` fait avancer le curseur et invoque la fonction de rappel
une fois par ligne ; la fonction de rappel ne doit pas appeler `next()` :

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

Pour la référence complète de l&#39;API et les contrats des fonctions de rappel, consultez la
[documentation Spring JDBC](https://docs.spring.io/spring-framework/reference/data-access/jdbc/core.html).