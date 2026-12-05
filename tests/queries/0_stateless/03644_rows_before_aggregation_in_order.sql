-- Tags: no-parallel-replicas, no-random-merge-tree-settings
-- no-parallel-replicas: always returns rows_before_limit_counter in response

drop table if exists 03644_data;

create table 03644_data (i UInt32) engine = MergeTree order by i
as
select number from numbers(10000);

select i
from 03644_data
group by i
having count() > 1
settings
    rows_before_aggregation = 1,
    exact_rows_before_limit = 1,
    output_format_write_statistics = 0,
    max_block_size = 100,
    aggregation_in_order_max_block_bytes = 8,
    optimize_aggregation_in_order=1
format JSONCompact;

-- The same with a key longer than the sorting key.
drop table if exists 03644_data_prefix;

create table 03644_data_prefix (i UInt32, j UInt32) engine = MergeTree order by i
as
select intDiv(number, 2), number % 2 from numbers(10000);

select count(), sum(c)
from (select i, j, count() as c from 03644_data_prefix group by i, j)
settings optimize_aggregation_in_order = 1, aggregation_in_order_max_block_bytes = 8, max_block_size = 10000;

select countIf(explain like '%AggregatingInOrderTransform%') > 0
from (explain pipeline
      select count(), sum(c)
      from (select i, j, count() as c from 03644_data_prefix group by i, j)
      settings optimize_aggregation_in_order = 1, aggregation_in_order_max_block_bytes = 8, max_block_size = 10000);

drop table 03644_data_prefix;

-- LowCardinality and constant arguments are prepared once per chunk and reused when a block ends inside it.
drop table if exists 03644_data_lc;

create table 03644_data_lc (i UInt32, s LowCardinality(String)) engine = MergeTree order by i settings index_granularity = 1000
as
select number, toString(number) from numbers(10000);

select count(), countIf(toUInt32(v) = i), countIf(c = 'x')
from (select i, any(s) as v, any('x') as c from 03644_data_lc group by i)
settings optimize_aggregation_in_order = 1, aggregation_in_order_max_block_bytes = 8, max_block_size = 1000;

select countIf(explain like '%AggregatingInOrderTransform%') > 0
from (explain pipeline
      select count(), countIf(toUInt32(v) = i), countIf(c = 'x')
      from (select i, any(s) as v, any('x') as c from 03644_data_lc group by i)
      settings optimize_aggregation_in_order = 1, aggregation_in_order_max_block_bytes = 8, max_block_size = 1000);

drop table 03644_data_lc;

drop table 03644_data;
