#!/bin/sh
# Start, stop or inspect a local 3-node halyard cluster.
#
#   scripts/cluster.sh start    build bin/halyard and start nodes 1-3
#   scripts/cluster.sh stop     stop the nodes
#   scripts/cluster.sh status   print the shard map and node status
#   scripts/cluster.sh clean    stop the nodes and delete their data
#
# Nodes listen on 127.0.0.1:7001-7003. Data and logs go to .cluster/.
# Extra flags for the servers can be passed in HALYARD_SERVER_FLAGS.
set -eu

cd "$(dirname "$0")/.."
DIR=.cluster
BIN=bin/halyard
PEERS="1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003"

start() {
	mkdir -p "$DIR" bin
	go build -o "$BIN" ./cmd/halyard
	for id in 1 2 3; do
		if [ -f "$DIR/n$id.pid" ] && kill -0 "$(cat "$DIR/n$id.pid")" 2>/dev/null; then
			echo "node $id already running (pid $(cat "$DIR/n$id.pid"))"
			continue
		fi
		# shellcheck disable=SC2086
		nohup "$BIN" server --id "$id" --peers "$PEERS" --data "$DIR/n$id" ${HALYARD_SERVER_FLAGS:-} \
			>"$DIR/n$id.log" 2>&1 </dev/null &
		echo $! >"$DIR/n$id.pid"
		echo "started node $id (pid $!, log $DIR/n$id.log)"
	done
	# Wait until the cluster answers, for at most 10 seconds.
	i=0
	while ! "$BIN" status --timeout 1s >/dev/null 2>&1; do
		i=$((i + 1))
		if [ "$i" -ge 20 ]; then
			echo "cluster did not become ready; see $DIR/*.log" >&2
			exit 1
		fi
		sleep 0.5
	done
	echo "cluster is ready"
}

stop() {
	for id in 1 2 3; do
		if [ -f "$DIR/n$id.pid" ]; then
			pid=$(cat "$DIR/n$id.pid")
			if kill "$pid" 2>/dev/null; then
				echo "stopped node $id (pid $pid)"
			fi
			rm -f "$DIR/n$id.pid"
		fi
	done
}

case "${1:-}" in
start) start ;;
stop) stop ;;
status) "$BIN" status ;;
clean)
	stop
	rm -rf "$DIR"
	;;
*)
	echo "usage: $0 start|stop|status|clean" >&2
	exit 2
	;;
esac
