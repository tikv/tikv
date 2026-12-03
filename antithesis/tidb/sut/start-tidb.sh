#!/bin/sh
# usage: start-tidb.sh <name>
# tidb-server exits if it cannot bootstrap, and containers have no restart
# policy, so wait for three Up stores first. The wait repeats after a restart.
name="$1"
last=""
while :; do
  up=0
  for pd in pd1 pd2 pd3; do
    n=$(curl -s -m 2 "http://$pd:2379/pd/api/v1/stores" | jq '[.stores[]? | select(.store.state_name == "Up")] | length' 2>/dev/null)
    if [ -n "$n" ] && [ "$n" -gt "$up" ]; then up="$n"; fi
  done
  [ "$up" -ge 3 ] && break
  if [ "$up" != "$last" ]; then echo "$name: waiting for 3 Up TiKV stores, have $up"; last="$up"; fi
  sleep 1
done
exec tidb-server \
  --store tikv \
  --path pd1:2379,pd2:2379,pd3:2379 \
  --host 0.0.0.0 \
  -P 4000 \
  --status 10080 \
  --advertise-address "$name" \
  --config /etc/tidb-cluster/tidb.toml
