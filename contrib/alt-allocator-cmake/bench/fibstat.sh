#!/bin/bash
# fibstat.sh <variant> <label> <loops> <query index>... : hot runs of the given queries on a server of a fibmalloc variant built
#   with FIB_CH_STATS, then the counters of its large allocations (fibstats.py). Output in /work/prof/<label>.fibstats
V=${1:?variant}; L=${2:?label}; LOOPS=${3:?loops}; shift 3
mkdir -p /work/prof; cd /work
python3 -c "
import sys; sys.path.insert(0, '/work/bench'); import bench; bench.make_store('main')"
env CLICKHOUSE_WATCHDOG_ENABLE=0 /work/bin/clickhouse-$V server --config-file /work/db/main/conf/config.xml > /work/prof/$L.server.out 2>&1 &
SP=$!
for i in $(seq 1 600); do /work/bin/chfixed client -q "SELECT 1" > /dev/null 2>&1 && break; sleep 0.1; done
sed -n '/^$/!p' /work/ClickBench/clickhouse/queries.sql > /work/prof/queries.txt
runq() { sed -n "$(($1 + 1))p" /work/prof/queries.txt | /work/bin/chfixed client --time --format=Null 2>&1 | tail -1; }
sudo python3 /work/bench/fibstats.py $SP > /work/prof/$L.fibstats.before
for l in $(seq 1 $LOOPS); do for q in "$@"; do echo "q$q $(runq $q)"; done; done > /work/prof/$L.times
sudo python3 /work/bench/fibstats.py $SP > /work/prof/$L.fibstats
grep -E "VmHWM|VmRSS" /proc/$SP/status | tr -s ' \t' ' ' | tr '\n' ' ' > /work/prof/$L.mem
awk '{print "utime_s", $14/100, "stime_s", $15/100, "minflt", $10}' /proc/$SP/stat >> /work/prof/$L.mem
kill $SP; wait $SP 2> /dev/null
cat /work/prof/$L.times | tr '\n' ' '; echo; cat /work/prof/$L.mem; cat /work/prof/$L.fibstats
