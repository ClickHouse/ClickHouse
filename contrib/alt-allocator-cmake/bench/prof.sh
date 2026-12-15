#!/bin/bash
# prof.sh <variant> <label> <loops> <query index>... : profile hot runs of the given queries on a server of the variant.
#   System-wide perf record with call chains + counts of the memory-related syscalls. Output in /work/prof/<label>.*
#   Extra environment for the server: PROF_ENV="A=1 B=2". Command prefix for the server: PROF_WRAP="numactl --cpunodebind=0 --membind=0".
#   PROF_NOREC=1: no perf record (only counters). Hardware counters are in <label>.hw.
#   PROF_EVENT=dtlb_walk [PROF_PERIOD=10007]: sample on that event instead of the time (compare with ACMP_FREQ=100 acmp.py: the unit is 1 M events).
V=${1:?variant}; L=${2:?label}; LOOPS=${3:?loops}; shift 3
mkdir -p /work/prof; cd /work
BINV=$(python3 -c "import sys; sys.path.insert(0, '/work/bench'); import bench; print(bench.load_variants()['$V']['bin'])")
ENVV=$(python3 -c "import sys; sys.path.insert(0, '/work/bench'); import bench; print(' '.join(f'{k}={v}' for k,v in bench.load_variants()['$V'].get('env',{}).items()))")
python3 -c "
import sys; sys.path.insert(0, '/work/bench'); import bench; bench.make_store('main')"
env CLICKHOUSE_WATCHDOG_ENABLE=0 $ENVV $PROF_ENV $PROF_WRAP /work/bin/clickhouse-$BINV server --config-file /work/db/main/conf/config.xml > /work/prof/$L.server.out 2>&1 &
SP=$!
for i in $(seq 1 600); do /work/bin/chfixed client -q "SELECT 1" > /dev/null 2>&1 && break; sleep 0.1; done
sed -n '/^$/!p' /work/ClickBench/clickhouse/queries.sql > /work/prof/queries.txt
runq() { sed -n "$(($1 + 1))p" /work/prof/queries.txt | /work/bin/chfixed client --time --format=Null 2>&1 | tail -1; }
for q in "$@"; do runq $q > /dev/null; done   # warm up
if [ -n "$PROF_EVENT" ]; then SAMP="-e $PROF_EVENT -c ${PROF_PERIOD:-10007}"; else SAMP="-F 999"; fi
if [ -z "$PROF_NOREC" ]; then sudo perf record -a -g $SAMP -o /work/prof/$L.data > /work/prof/$L.record.log 2>&1 & PR=$!; else PR=; fi
sudo perf stat -a -x, -o /work/prof/$L.hw -e cycles,instructions,l2d_cache_lmiss_rd,ll_cache_miss_rd,remote_access,dtlb_walk,stalled-cycles-backend > /dev/null 2>&1 &
PH=$!
sudo perf stat -a -x, -o /work/prof/$L.stat -e syscalls:sys_enter_madvise,syscalls:sys_enter_munmap,syscalls:sys_enter_mmap,syscalls:sys_enter_mprotect,syscalls:sys_enter_futex,syscalls:sys_enter_brk,syscalls:sys_enter_mremap,syscalls:sys_enter_sched_yield,page-faults,context-switches,cpu-migrations > /dev/null 2>&1 &
PS=$!
sleep 1
T0=$(date +%s.%N)
for l in $(seq 1 $LOOPS); do for q in "$@"; do echo "q$q $(runq $q)"; done; done > /work/prof/$L.times
T1=$(date +%s.%N)
sudo pkill -INT -x perf; wait $PR $PS $PH 2> /dev/null
grep -E "VmHWM|VmRSS|RssAnon" /proc/$SP/status | tr -s ' \t' ' ' | tr '\n' ' ' > /work/prof/$L.mem
awk '{print "utime_s", $14/100, "stime_s", $15/100, "minflt", $10}' /proc/$SP/stat >> /work/prof/$L.mem
kill $SP; wait $SP 2> /dev/null
echo "== $L: variant $V, queries $*, $LOOPS loops, wall $(echo "$T1 - $T0" | bc) s"
cat /work/prof/$L.mem
awk '{s[$1]+=$2; n[$1]++} END {for (k in s) printf "%s avg %.3f s; ", k, s[k]/n[k]; print ""}' /work/prof/$L.times
echo "-- syscalls and events (system-wide):"
awk -F, '{printf "%s=%s  ", $3, $1} END {print ""}' /work/prof/$L.stat | sed 's/syscalls:sys_enter_//g'
echo "-- hardware counters (system-wide, billions):"
awk -F, '$1 ~ /^[0-9]/ {printf "%s=%.2f  ", $3, $1/1e9} END {print ""}' /work/prof/$L.hw
[ -n "$PROF_NOREC" ] && exit 0
[ "${PROF_TOP:-24}" = 0 ] && exit 0
echo "-- user/kernel split and top symbols (self):"
sudo perf report -f -i /work/prof/$L.data --no-children --sort dso --stdio -g none 2> /dev/null | grep -v "^#" | grep -v "^$" | head -4 | cut -c1-60
sudo perf report -f -i /work/prof/$L.data --no-children --sort symbol --stdio -g none --percent-limit 0.8 2> /dev/null | grep -v "^#" | grep -v "^$" | head -${PROF_TOP:-24} | cut -c1-${PROF_COLS:-120}
