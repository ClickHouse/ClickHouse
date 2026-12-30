#include <Processors/Formats/Impl/HashOutputFormat.h>

#include <Columns/IColumn.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Core/Block.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteBuffer.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Processors/Port.h>


namespace DB
{

namespace FailPoints
{
extern const char hash_output_format_cancel_mid_loop[];
}

namespace
{

/// Throws if the query is killed: by `KILL QUERY`, by a closed connection, or by the time limit
/// with `timeout_overflow_mode = 'throw'`. The exception is the one the query has to fail with.
/// Its message also tells how far the hashing got: this is what distinguishes a cancellation noticed inside a chunk
/// from the one that the executor reports by itself after the whole chunk is hashed, and the test relies on it.
void throwIfQueryIsKilled(size_t hashed_rows, size_t total_rows)
{
    auto query_context = CurrentThread::tryGetQueryContext();
    if (!query_context)
        return;

    auto process_list_element = query_context->getProcessListElementSafe();
    if (!process_list_element)
        return;

    try
    {
        process_list_element->throwIfKilled();
    }
    catch (Exception & e)
    {
        e.addMessage("after hashing {} of {} rows of a block", hashed_rows, total_rows);
        throw;
    }
}

}

HashOutputFormat::HashOutputFormat(WriteBuffer & out_, SharedHeader header_)
    : IOutputFormat(std::move(header_), out_)
{
}

String HashOutputFormat::getName() const
{
    return "HashOutputFormat";
}

void HashOutputFormat::consume(Chunk chunk)
{
    for (size_t i = 0, rows = chunk.getNumRows(); i < rows; ++i)
    {
        /// A chunk can be large, so the cancellation is checked at every row, instead of leaving it to the executor,
        /// which looks at it only after the whole chunk is hashed.
        if (isCancelled())
        {
            /// The executor cancels the processors not only when the query is killed, but also when it stops
            /// the query by itself. If the time limit is exceeded with `timeout_overflow_mode = 'break'`,
            /// the partial result is returned as a success; with `throw` the executor reports `TIMEOUT_EXCEEDED`;
            /// and if another processor has failed, its exception is the one to report.
            /// So fail here only if the query is killed, and otherwise only stop hashing.
            throwIfQueryIsKilled(i, rows);
            return;
        }

        if (i == 5)
        {
            /// This runs inside `IProcessor::work()`, which must only use CPU and never wait, so the
            /// hook cancels the query the same way `KILL QUERY` does instead of blocking: the
            /// check above then observes the cancellation on the next row.
            fiu_do_on(FailPoints::hash_output_format_cancel_mid_loop, {
                if (auto query_context = CurrentThread::tryGetQueryContext())
                    query_context->killCurrentQuery();
            });
        }

        for (const auto & column : chunk.getColumns())
            column->updateHashWithValue(i, hash);
    }
}

void HashOutputFormat::finalizeImpl()
{
    std::string hash_string = getSipHash128AsHexString(hash);
    out.write(hash_string.data(), hash_string.size());
    out.write("\n", 1);
    out.next();
}

void registerOutputFormatHash(FormatFactory & factory);
void registerOutputFormatHash(FormatFactory & factory)
{
    factory.registerOutputFormat("Hash",
        [](WriteBuffer & buf, const Block & header, const FormatSettings &, FormatFilterInfoPtr /*format_filter_info*/)
        {
            return std::make_shared<HashOutputFormat>(buf, std::make_shared<const Block>(header));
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

## Format settings {#format-settings}
)DOCS_MD"});
}

}
