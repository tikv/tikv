#!/bin/sh
# usage: start-tikv.sh <name>
name="$1"
exec tikv-server \
  --addr 0.0.0.0:20160 \
  --advertise-addr "$name:20160" \
  --status-addr 0.0.0.0:20180 \
  --advertise-status-addr "$name:20180" \
  --pd pd1:2379,pd2:2379,pd3:2379 \
  --data-dir /data/tikv \
  --config /etc/tidb-cluster/tikv.toml
