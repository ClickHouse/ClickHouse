#!/bin/bash
# data.sh : download the ClickBench partitioned parquet files into /work/data.
exec > /work/logs/data.log 2>&1
cd /work/data || exit 1
seq 0 99 | xargs -P 50 -I{} wget -q --continue https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{}.parquet
ls hits_*.parquet | wc -l; du -sh .
[ "$(ls hits_*.parquet | wc -l)" = 100 ] && touch /work/logs/data.done
