#!/bin/bash
# qsys.sh <variant> <label> [seconds, default 5] : durations of the memory mapping system calls of the whole machine during a warm
#   QPS test (bench.py --tests qps, 10 connections); summary by sysdur.py. Output: /work/prof/<label>.sys.out
V=${1:?variant}; L=${2:?label}; S=${3:-5}
cd /work
python3 bench/bench.py --run qsys_$L --variants $V --tests qps --duration 32 --warm --no-query-log > /work/prof/$L.bench.log 2>&1 &
BP=$!
python3 -c "import time; time.sleep(18)"
EV=""
for c in mmap munmap mprotect madvise mremap; do EV="$EV -e syscalls:sys_enter_$c -e syscalls:sys_exit_$c"; done
sudo perf record $EV -a -o /work/prof/$L.sys.data -- sleep $S > /work/prof/$L.sys.log 2>&1
wait $BP
{ python3 bench/report.py qsys_$L 2>&1 | grep -A2 '^variant' | cut -c1-170
  sudo perf script -f -i /work/prof/$L.sys.data -F tid,time,event,trace 2> /dev/null | python3 bench/sysdur.py $S ${QS_N:-12}; } > /work/prof/$L.sys.out 2>&1
