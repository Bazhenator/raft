#!/bin/bash
# Starts the three nodes from the proxy bot's instruction.
#   ./run-proxy.sh build   build the binary (once, before the run)
#   ./run-proxy.sh         take the bot's message from the clipboard and start the nodes
#   ./run-proxy.sh FILE    take it from a file
# Ctrl+C stops all nodes. Logs: proxy-run/node-<id>.log
cd "$(dirname "$0")" || exit 1
mkdir -p proxy-run && echo '*' > proxy-run/.gitignore # binary and logs stay out of git
if [ "$1" = build ] || [ ! -x proxy-run/raft-node ]; then
  go build -o proxy-run/raft-node ./cmd || exit 1
  echo "raft-node is built"
  [ "$1" = build ] && exit 0
fi
if [ -n "$1" ]; then text=$(cat "$1"); else text=$(LC_ALL=en_US.UTF-8 pbpaste); fi

# "ID 8001" after an own address (ip:port ... ID n), "ID 8002 ... ip:port" for a peer.
table=$(printf '%s\n' "$text" | tr -d '\r' | LC_ALL=C awk '
  /python|--peer-endpoints/ { next }
  match($0, /[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+:[0-9]+/) {
    addr = substr($0, RSTART, RLENGTH); at = RSTART
    if (!match($0, /ID [0-9]+/)) next
    id = substr($0, RSTART + 3, RLENGTH - 3)
    if (at < RSTART) { self = id; print "self", id, addr } else print "peer", self, id, addr
  }')
ids=$(printf '%s\n' "$table" | awk '$1 == "self" { print $2 }')
if [ "$(printf '%s\n' "$table" | grep -c '^self')" != 3 ] || [ "$(printf '%s\n' "$table" | grep -c '^peer')" != 6 ]; then
  echo "This is not a full instruction (need 3 nodes with 2 connections each). Copy all parts of the bot's message."
  printf '%s\n' "$table"
  exit 1
fi
public=$(printf '%s\n' "$table" | awk '$1 == "self" { printf "%s%s=%s", s, $2, $3; s = "," }')

pids=""
trap 'kill $pids 2>/dev/null; wait; exit' INT TERM
for id in $ids; do
  cluster=$(printf '%s\n' "$table" | awk -v id="$id" '
    $1 == "self" && $2 == id { printf "%s%s=%s", s, id, $3; s = "," }
    $1 == "peer" && $2 == id { printf "%s%s=%s", s, $3, $4; s = "," }')
  echo "node $id: $cluster"
  ./proxy-run/raft-node -id "$id" -cluster "$cluster" -advertise "$public" -bind 0.0.0.0 > "proxy-run/node-$id.log" 2>&1 &
  pids="$pids $!"
done
sleep 2
for a in $(printf '%s\n' "$table" | awk '$1 == "self" { print $3 }'); do
  curl -s --noproxy "${a%:*}" -m 2 "http://$a/status" | grep '"state"' | sed "s/^/$a/" || echo "$a does not answer, see proxy-run/"
done
echo "Running. Press OK in the bot. Ctrl+C here stops the nodes."
wait
