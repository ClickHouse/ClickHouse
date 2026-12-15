#!/bin/bash
# build.sh <variant> [extra cmake args...] : configure and build `clickhouse` in /work/build/<variant> inside the builder image.
# Markers: /work/build/<variant>/build.done or build.failed. The binary is copied to /work/bin/clickhouse-<variant>.
# TARGET=<ninja target>: build only that target (a compile check of the allocator: TARGET=_alt_allocator), no binary is copied.
V=${1:?variant}; shift
SRC=${SRC:-/work/ch}   # SRC=<dir>: build another source tree
TAG=$(cat /work/logs/builder_tag)
B=/work/build/${BUILD_DIR:-$V}   # BUILD_DIR=<name>: reuse the build directory of another variant
mkdir -p $B /work/sccache /work/bin
rm -f $B/build.done $B/build.failed
{
echo "set -e"
echo "export SCCACHE_DIR=/work/sccache SCCACHE_CACHE_SIZE=200G SCCACHE_IDLE_TIMEOUT=0 SCCACHE_DIRECT=false"
echo "cd $B"
printf 'cmake -G Ninja -S '"$SRC"' -B %s -DCMAKE_BUILD_TYPE=RelWithDebInfo -DDISABLE_ALL_DEBUG_SYMBOLS=1 -DENABLE_THINLTO=0 -DSANITIZE= -DCMAKE_C_COMPILER=clang-23 -DCMAKE_CXX_COMPILER=clang++-23 -DCOMPILER_CACHE=sccache -DCMAKE_TOOLCHAIN_FILE='"$SRC"'/cmake/linux/toolchain-$(uname -m).cmake -DENABLE_TESTS=0 -DENABLE_UTILS=0 -DENABLE_BUILD_PROFILING=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON' "$B"
for a in "$@"; do printf ' %q' "$a"; done
echo " > cmake.log 2>&1"
echo "ninja ${TARGET:-clickhouse} > ninja.log 2>&1"
} > $B/run.sh
date -u +%FT%TZ > $B/started
if sudo docker run --rm -u $(id -u):$(id -g) -e HOME=/tmp -v /work:/work clickhouse/binary-builder:$TAG bash $B/run.sh > $B/docker.log 2>&1
then
    { [ -n "$TARGET" ] || cp $B/programs/clickhouse /work/bin/clickhouse-$V; } && date -u +%FT%TZ > $B/build.done
else
    date -u +%FT%TZ > $B/build.failed
fi
