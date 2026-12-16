#!/bin/bash
# hoffcpu.sh <variant> <label> <loops> <query index>... : blocked (off-CPU) time by reason during hot runs of the given queries
#   on a server of the variant: sched:sched_switch with call chains, system-wide; summary by offcpu.py.
#   Output: /work/prof/<label>.hoff.data, <label>.hoff.times, <label>.hoff.out
V=${1:?variant}; L=${2:?label}; LOOPS=${3:?loops}; shift 3
mkdir -p /work/prof; cd /work
BINV=$(python3 -c "import sys; sys.path.insert(0, '/work/bench'); import bench; print(bench.load_variants()['$V']['bin'])")
ENVV=$(python3 -c "import sys; sys.path.insert(0, '/work/bench'); import bench; print(' '.join(f'{k}={v}' for k,v in bench.load_variants()['$V'].get('env',{}).items()))")
python3 -c "
import sys; sys.path.insert(0, '/work/bench'); import bench; bench.make_store('main')"
env CLICKHOUSE_WATCHDOG_ENABLE=0 $ENVV /work/bin/clickhouse-$BINV server --config-file /work/db/main/conf/config.xml > /work/prof/$L.hoff.server.out 2>&1 &
SP=$!
for i in $(seq 1 600); do /work/bin/chfixed client -q "SELECT 1" > /dev/null 2>&1 && break; sleep 0.1; done
sed -n '/^$/!p' /work/ClickBench/clickhouse/queries.sql > /work/prof/queries.txt
runq() { sed -n "$(($1 + 1))p" /work/prof/queries.txt | /work/bin/chfixed client --time --format=Null 2>&1 | tail -1; }
for w in 1 2 3; do for q in "$@"; do runq $q > /dev/null; done; done   # warm up
sudo perf record -e sched:sched_switch -a -g -o /work/prof/$L.hoff.data > /work/prof/$L.hoff.log 2>&1 &
PR=$!
sleep 1
T0=$(date +%s.%N)
for l in $(seq 1 $LOOPS); do for q in "$@"; do echo "q$q $(runq $q)"; done; done > /work/prof/$L.hoff.times
T1=$(date +%s.%N)
sudo pkill -INT -x perf; wait $PR 2> /dev/null
kill $SP; wait $SP 2> /dev/null
W=$(echo "$T1 - $T0" | bc)
{
echo "== $L: variant $V, queries $*, $LOOPS loops, wall $W s"
awk '{s[$1]+=$2; n[$1]++} END {for (k in s) printf "%s avg %.3f s; ", k, s[k]/n[k]; print ""}' /work/prof/$L.hoff.times
sudo perf script -f -i /work/prof/$L.hoff.data -F pid,tid,time,event,trace,ip,sym 2> /dev/null | python3 bench/offcpu.py $W ${QO_N:-32}
} > /work/prof/$L.hoff.out 2>&1
