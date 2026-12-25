#!/bin/sh
# Apple Silicon only. Download public release archives and verify before extraction.
set -eu
mkdir -p .rca/download
cd .rca/download
test -s kafka.tgz || curl -fLsS --max-time 240 https://archive.apache.org/dist/kafka/3.9.1/kafka_2.13-3.9.1.tgz -o kafka.tgz
test -s prom.tgz || curl -fLsS --max-time 240 https://github.com/prometheus/prometheus/releases/download/v3.5.0/prometheus-3.5.0.darwin-arm64.tar.gz -o prom.tgz
echo '1ea204ba73411737a275429ca976d440f007ff0957b90b19be41dc5a4bae52617267769be9f0b5791714d0b3c4c760605bd426faea39edd90763585523fa2cfe  kafka.tgz' | shasum -a 512 -c -
echo 'c17bc2c992f0b5515eebe2b4ccd626214f8e309a0fe6ec40ed13c42ec13d05fb  prom.tgz' | shasum -a 256 -c -
test -x kafka_2.13-3.9.1/bin/kafka-server-start.sh || tar xzf kafka.tgz
test -x prometheus-3.5.0.darwin-arm64/prometheus || tar xzf prom.tgz
