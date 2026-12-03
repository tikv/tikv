#!/bin/sh
# usage: start-pd.sh <name>
name="$1"
exec pd-server \
  --name "$name" \
  --data-dir /data/pd \
  --client-urls http://0.0.0.0:2379 \
  --advertise-client-urls "http://$name:2379" \
  --peer-urls http://0.0.0.0:2380 \
  --advertise-peer-urls "http://$name:2380" \
  --initial-cluster pd1=http://pd1:2380,pd2=http://pd2:2380,pd3=http://pd3:2380 \
  --config /etc/tidb-cluster/pd.toml
