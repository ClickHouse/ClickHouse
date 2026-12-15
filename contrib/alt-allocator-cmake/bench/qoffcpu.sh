#!/bin/bash
# qoffcpu.sh <variant> <label> [seconds, default 5] : blocked (off-CPU) time by reason during a warm QPS test (bench.py --tests qps, 10 connections):
#   sched:sched_switch with call chains, system-wide; summary by offcpu.py. Output: /work/prof/<label>.off.data
V=${1:?variant}; L=${2:?label}; S=${3:-5}
cd /work
python3 bench/bench.py --run qoff_$L --variants $V --tests qps --duration 32 --warm --no-query-log > /work/prof/$L.bench.log 2>&1 &
BP=$!
python3 -c "import time; time.sleep(18)"
sudo perf record -e sched:sched_switch -a -g -o /work/prof/$L.off.data -- sleep $S > /work/prof/$L.off.log 2>&1
wait $BP
python3 bench/report.py qoff_$L 2>&1 | grep -A2 '^variant' | cut -c1-170
sudo perf script -f -i /work/prof/$L.off.data -F pid,tid,time,event,trace,ip,sym 2> /dev/null | python3 bench/offcpu.py $S ${QO_N:-28}
