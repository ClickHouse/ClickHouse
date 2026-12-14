#!/bin/bash
# setup.sh <builder image tag> : one-time setup of a benchmark machine. Detached; markers in /work/logs.
TAG=${1:?builder tag}
exec > /work/logs/setup.log 2>&1
set -x
export DEBIAN_FRONTEND=noninteractive
sudo apt-get update -q
sudo apt-get install -y -q docker.io git rsync zstd pigz gcc g++ make python3 numactl sysstat jq linux-tools-common linux-tools-$(uname -r) || sudo apt-get install -y -q docker.io git rsync zstd pigz gcc g++ make python3 numactl sysstat jq
sudo usermod -aG docker ubuntu
sudo docker pull -q clickhouse/binary-builder:$TAG && echo $TAG > /work/logs/builder_tag
touch /work/logs/setup.done
