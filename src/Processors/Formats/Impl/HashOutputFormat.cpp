#include <Processors/Formats/Impl/HashOutputFormat.h>

#include <Columns/IColumn.h>
#include <Core/Block.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteBuffer.h>
#include <Processors/Port.h>


namespace DB
{

HashOutputFormat::HashOutputFormat(WriteBuffer & out_, SharedHeader header_, bool ignore_order_)
    : IOutputFormat(header_, out_)
    , ignore_order(ignore_order_)
{
}

String HashOutputFormat::getName() const
{
    return "HashOutputFormat";
}

void HashOutputFormat::consume(Chunk chunk)
{
    const auto & columns = chunk.getColumns();
    if (!ignore_order)
    {
        for (size_t i = 0, rows = chunk.getNumRows(); i < rows; ++i)
            for (const auto & column : columns)
                column->updateHashWithValue(i, hash);
        return;
    }

    for (size_t i = 0, rows = chunk.getNumRows(); i < rows; ++i)
    {
        SipHash row_hash;
        for (const auto & column : columns)
            column->updateHashWithValue(i, row_hash);
        /// Addition is commutative, so the order of rows does not matter. Unlike XOR, equal rows do not cancel out.
        sum_of_row_hashes += row_hash.get128();
    }
}

void HashOutputFormat::finalizeImpl()
{
    std::string hash_string = ignore_order ? getSipHash128AsHexString(sum_of_row_hashes) : getSipHash128AsHexString(hash);
    out.write(hash_string.data(), hash_string.size());
    out.write("\n", 1);
    out.next();
}

void registerOutputFormatHash(FormatFactory & factory);
void registerOutputFormatHash(FormatFactory & factory)
{
    factory.registerOutputFormat("Hash",
        [](WriteBuffer & buf, const Block & header, const FormatSettings & settings, FormatFilterInfoPtr /*format_filter_info*/)
        {
            return std::make_shared<HashOutputFormat>(buf, std::make_shared<const Block>(header), settings.hash.ignore_order);
        });

    factory.setDocumentation("Hash", Documentation{
        .description = R"DOCS_MD(
| Input | Output | Alias |
|-------|--------|-------|
| ✗     | ✔      |       |

## Description {#description}

The `Hash` output format calculates a single hash value for all columns and rows of the result.
This is useful for calculating a "fingerprint" of the result, for example in situations where data transfer is the bottleneck.

## Example usage {#example-usage}

### Reading data {#reading-data}

Consider a table `football` with the following data:

```text
    ┌───────date─┬─season─┬─home_team─────────────┬─away_team───────────┬─home_team_goals─┬─away_team_goals─┐
 1. │ 2022-04-30 │   2021 │ Sutton United         │ Bradford City       │               1 │               4 │
 2. │ 2022-04-30 │   2021 │ Swindon Town          │ Barrow              │               2 │               1 │
 3. │ 2022-04-30 │   2021 │ Tranmere Rovers       │ Oldham Athletic     │               2 │               0 │
 4. │ 2022-05-02 │   2021 │ Port Vale             │ Newport County      │               1 │               2 │
 5. │ 2022-05-02 │   2021 │ Salford City          │ Mansfield Town      │               2 │               2 │
 6. │ 2022-05-07 │   2021 │ Barrow                │ Northampton Town    │               1 │               3 │
 7. │ 2022-05-07 │   2021 │ Bradford City         │ Carlisle United     │               2 │               0 │
 8. │ 2022-05-07 │   2021 │ Bristol Rovers        │ Scunthorpe United   │               7 │               0 │
 9. │ 2022-05-07 │   2021 │ Exeter City           │ Port Vale           │               0 │               1 │
10. │ 2022-05-07 │   2021 │ Harrogate Town A.F.C. │ Sutton United       │               0 │               2 │
11. │ 2022-05-07 │   2021 │ Hartlepool United     │ Colchester United   │               0 │               2 │
12. │ 2022-05-07 │   2021 │ Leyton Orient         │ Tranmere Rovers     │               0 │               1 │
13. │ 2022-05-07 │   2021 │ Mansfield Town        │ Forest Green Rovers │               2 │               2 │
14. │ 2022-05-07 │   2021 │ Newport County        │ Rochdale            │               0 │               2 │
15. │ 2022-05-07 │   2021 │ Oldham Athletic       │ Crawley Town        │               3 │               3 │
16. │ 2022-05-07 │   2021 │ Stevenage Borough     │ Salford City        │               4 │               2 │
17. │ 2022-05-07 │   2021 │ Walsall               │ Swindon Town        │               0 │               3 │
    └────────────┴────────┴───────────────────────┴─────────────────────┴─────────────────┴─────────────────┘
```

Read data using the `Hash` format:

```sql
SELECT *
FROM football
FORMAT Hash
```

The query will process the data, but will not output anything.

```response
df2ec2f0669b000edff6adee264e7d68

1 rows in set. Elapsed: 0.154 sec.
```

The hash depends on the order of rows. To compare the results of queries whose row order is not defined
(for example, without `ORDER BY`, or with parallel reading), enable `output_format_hash_ignore_order`:
each row is then hashed on its own and the row hashes are added up, so the same rows in any order give the same hash.

```sql
SELECT number FROM numbers(3) ORDER BY number ASC FORMAT Hash SETTINGS output_format_hash_ignore_order = 1;
SELECT number FROM numbers(3) ORDER BY number DESC FORMAT Hash SETTINGS output_format_hash_ignore_order = 1;
```

Both queries return the same hash.

## Format settings {#format-settings}

| Setting | Description | Default |
|---------|-------------|---------|
| [`output_format_hash_ignore_order`](/operations/settings/formats#output_format_hash_ignore_order) | Calculate a hash that does not depend on the order of rows. | `false` |
)DOCS_MD"});
}

}
