---
sidebarTitle: 'التكامل مع Spring'
keywords: ['java', 'jdbc', 'spring', 'spring boot', 'JdbcTemplate', 'RowSet', 'ZonedDateTime']
description: 'تكامل تطبيقات Spring مع ClickHouse'
slug: /integrations/language-clients/java/spring-jdbc-template
title: 'تكامل Spring مع ClickHouse'
doc_type: 'guide'
integration:
  - support_level: 'core'
  - category: 'language_client'
---

يتناول هذا الدليل جوانب مختلفة من تكامل تطبيقات Spring مع ClickHouse، بما في ذلك الإعداد،
وواجهات برمجة التطبيقات الخاصة بالوصول إلى البيانات، وتحويل الأنواع، وقيود تجريدات Spring المستخدمة.

## `JdbcTemplate` {#jdbc-template}

يُعدّ `JdbcTemplate` طبقة التجريد التي يوفّرها Spring لتنفيذ عمليات JDBC وإدارة مواردها. يركّز هذا القسم
على واجهات برمجة التطبيقات الخاصة بالقراءة فيه: طلبات الاستدعاء العكسي، ومحوّلات الصفوف (row mappers)، وطرق الاستعلام المختصرة، ومجموعات الصفوف (row sets). ولاختيار واجهة برمجة التطبيقات أهمية كبيرة، لأن كلًّا منها
يُخفي منطقًا مختلفًا للمرور على البيانات ومطابقتها وتخزينها مؤقتًا وإرجاعها من `ResultSet` الخاص بالمشغّل.

### طرق قراءة البيانات {#jdbc-template-reading-data}

يوفّر `JdbcTemplate` عدة واجهات برمجة تطبيقات للجلب تعمل جميعها على نتيجة برنامج تشغيل JDBC نفسها:

| واجهة برمجة التطبيقات                           | التفاعل مع نتيجة المشغّل                       | السلوك أو القيد الخاص                                                     |
| ----------------------------------------------- | ---------------------------------------------- | ------------------------------------------------------------------------- |
| `RowCallbackHandler`                            | يتلقى `ResultSet` القائم عند الصف الحالي       | يتولى Spring تحريك المؤشر؛ ولا يُعيد رد النداء أي قيمة                    |
| `ResultSetExtractor`                            | يتلقى `ResultSet` القائم بالكامل               | يتحكم المستخرج في التنقل عبر المؤشر ويُنشئ القيمة المُعادة                |
| `RowMapper`                                     | يتلقى `ResultSet` القائم مرة واحدة لكل صف      | يجمع Spring كل كائن مُطابَق في `List` المُعادة                            |
| `queryForObject`, `queryForList`, `queryForMap` | تستخدم مطابقة النتائج المدمجة في Spring        | لا يختار التطبيق دوال JDBC getter التي تُجري التحويل                      |
| `queryForRowSet` (`SqlRowSet`)                  | ينسخ القيم من نتيجة المشغّل إلى `CachedRowSet` | تكون عمليات القراءة منفصلة عن المشغّل وتستخدم كائنات Java المخزّنة مؤقتًا |

يُفضَّل استخدام دوال `query` المُحمَّلة التالية لأنها تعمل مباشرةً على `ResultSet` القائم الخاص بالمشغّل دون نسخه أولًا إلى مجموعة
صفوف:

* `RowCallbackHandler` للمعالجة الفعّالة والمستقلة صفًا بصف.
* `ResultSetExtractor` للتحكم الكامل في التنقل وإنشاء النتيجة.
* `RowMapper` عندما تكون إعادة قائمة أمرًا مقصودًا. فالوصول المباشر إلى نتيجة JDBC يجعل تحويل الأنواع أكثر
  قابلية للتنبؤ وأكثر قابلية للنقل بين المنصات مقارنةً بالاعتماد على تطبيق معيّن لـ `CachedRowSet`.

<Warning>
  **التعامل مع الطوابع الزمنية في `queryForRowSet()`**

  تختلف `queryForRowSet()` عن طرق `queryFor*` الأخرى، إذ تقرأ `ResultSet` الخاص بالمشغّل بالكامل إلى
  `CachedRowSet` منفصل قبل أن تُعيد النتيجة. ولا يدعم `SqlRowSet` الذي يُعيده Spring الدالة
  `getObject(column, Class)`، لذا يفشل استدعاء مثل `getObject("event_time", ZonedDateTime.class)` بالخطأ
  `Not supported yet`.

  بالنسبة إلى `DateTime` و`DateTime64`، هيّئ
  `jdbc_type_mappings=DateTime64=java.time.ZonedDateTime,DateTime=java.time.ZonedDateTime` في
  `data-source-properties` الخاصة بتجمّع الاتصالات. وبعد ذلك يمكن قراءة القيمة المخزّنة مؤقتًا باستخدام الاستدعاء غير محدد النوع
  `(ZonedDateTime) rowSet.getObject("event_time")`. تنطبق هذه المطابقة على كل استدعاء `getObject(column)` على
  الاتصال، وليس على مجموعات الصفوف فقط. راجع
  [دليل قيم Date/Time](/ar/integrations/language-clients/java/jdbc_date_time_guide) لمزيد من التفاصيل.
</Warning>

يستخدم المثال التالي واجهة رد النداء الموصى بها. إذ يتولى `JdbcTemplate` تحريك المؤشر واستدعاء رد النداء
مرة واحدة لكل صف، ولذلك لا ينبغي لرد النداء أن يستدعي `next()`:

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

للاطلاع على واجهة برمجة التطبيقات كاملةً وعقود دوال رد النداء، راجع
[توثيق Spring JDBC](https://docs.spring.io/spring-framework/reference/data-access/jdbc/core.html).