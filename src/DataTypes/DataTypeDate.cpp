#include <DataTypes/DataTypeDate.h>
#include <DataTypes/Serializations/SerializationDate.h>
#include <DataTypes/DataTypeFactory.h>

namespace DB
{

bool DataTypeDate::equals(const IDataType & rhs) const
{
    return typeidEquals(typeid(rhs), typeid(*this));
}

SerializationPtr DataTypeDate::doGetSerialization(const SerializationInfoSettings &) const
{
    return SerializationDate::create();
}

void registerDataTypeDate(DataTypeFactory & factory)
{
    factory.registerSimpleDataType("Date", [] { return DataTypePtr(std::make_shared<DataTypeDate>()); }, DataTypeFactory::Case::Insensitive,
        Documentation{
            .description = R"DOCS_MD(
A date. Stored in two bytes as the number of days since 1970-01-01 (unsigned). Allows storing values from just after the beginning of the Unix Epoch to the upper threshold defined by a constant at the compilation stage (currently, this is until the year 2149, but the final fully-supported year is 2148).

Supported range of values: \[1970-01-01, 2149-06-06\].

The date value is stored without the time zone.

**Example**

Creating a table with a `Date`-type column and inserting data into it:

```sql
CREATE TABLE dt
(
    `timestamp` Date,
    `event_id` UInt8
)
ENGINE = TinyLog;
```

```sql
-- Parse Date
-- - from string,
-- - from 'small' integer interpreted as number of days since 1970-01-01, and
-- - from 'big' integer interpreted as number of seconds since 1970-01-01.
INSERT INTO dt VALUES ('2019-01-01', 1), (17897, 2), (1546300800, 3);

SELECT * FROM dt;
```

```text
┌──timestamp─┬─event_id─┐
│ 2019-01-01 │        1 │
│ 2019-01-01 │        2 │
│ 2019-01-01 │        3 │
└────────────┴──────────┘
```

**See Also**

- [Functions for working with dates and times](/reference/functions/regular-functions/date-time-functions)
- [Operators for working with dates and times](/reference/operators/index#operators-for-working-with-dates-and-times)
- [`DateTime` data type](/reference/data-types/datetime)
)DOCS_MD",
            .syntax = "Date",
            .related = {"Date32", "DateTime"},
        });
}

}
