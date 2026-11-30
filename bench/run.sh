#!/usr/bin/env bash
# Run every scenario against one implementation.
#   bench/run.sh IMPL_DIR|native [REPEAT]
# IMPL_DIR holds zmq/init.lua (and zmq/*.so); "native" runs bench/native.
# Prints one line per run; scripts run from a scratch directory so that
# require('zmq') does not pick the checkout up from the current directory.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
impl=$1
repeat=${2:-3}
tarantool=${TARANTOOL:-tarantool}
work=${BENCH_WORKDIR:-$HOME/.cache/agent-tmp/zmq-bench}
mkdir -p "$work"
cd "$work"
port=$((20000 + RANDOM % 20000))

if [ "$impl" = native ]; then
    cc -O2 -o "$work/native" "$here/native.c" -lzmq -lpthread
    run() { "$work/native" "$@"; }
    thr() { "$work/native" "$1" "${@:2}"; }
    inproc_thr() { run inproc-thr "$@"; }
    inproc_lat() { run inproc-lat "$@"; }
else
    export ZMQ_IMPL_DIR=$impl
    run_thr() { "$tarantool" "$here/thr.lua" "$@"; }
    run_lat() { "$tarantool" "$here/lat.lua" "$@"; }
    inproc_thr() { run_thr inproc "$@"; }
    inproc_lat() { run_lat inproc "$@"; }
fi

tcp_pair() { # bench server client count size; the report of the
    # receiving side ends the run (pull for thr, req for lat)
    local ep="tcp://127.0.0.1:$port"
    port=$((port + 1))
    local cmd
    if [ "$impl" = native ]; then cmd=("$work/native"); else cmd=("$tarantool" "$here/$1.lua"); fi
    "${cmd[@]}" "$2" "$ep" "$4" "$5" & local server=$!
    sleep 0.3
    "${cmd[@]}" "$3" "$ep" "$4" "$5" & local client=$!
    if [ "$1" = thr ]; then
        wait $server; kill $client 2>/dev/null || true; wait $client 2>/dev/null || true
    else
        wait $client; wait $server
    fi
}

for _ in $(seq "$repeat"); do
    inproc_lat 50000 16
    inproc_thr 1000000 16
    inproc_thr 200000 1024
    tcp_pair lat rep req 30000 16
    tcp_pair thr pull push 1000000 16
    tcp_pair thr pull push 200000 1024
done
