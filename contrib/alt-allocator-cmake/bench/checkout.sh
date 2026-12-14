#!/bin/bash
# checkout.sh <ref> <expected sha> : shallow checkout of ClickHouse with submodules into /work/ch.
REF=${1:?ref}; SHA=${2:?sha}
exec > /work/logs/checkout.log 2>&1
set -x
cd /work && git init -q ch && cd ch || exit 1
git remote add origin https://github.com/ClickHouse/ClickHouse.git
git fetch -q --depth 1 origin "$REF" || exit 1
[ "$(git rev-parse FETCH_HEAD)" = "$SHA" ] || { echo "unexpected sha $(git rev-parse FETCH_HEAD)"; touch /work/logs/checkout.failed; exit 1; }
git checkout -q FETCH_HEAD
./contrib/update-submodules.sh --max-procs 96 || { sleep 5; ./contrib/update-submodules.sh --max-procs 32; } || { touch /work/logs/checkout.failed; exit 1; }
git submodule status | grep -c '^-' ; du -sh /work/ch
touch /work/logs/checkout.done
