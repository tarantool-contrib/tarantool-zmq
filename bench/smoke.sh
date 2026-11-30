#!/usr/bin/env bash
# A quick run of every benchmark scenario with small counts, so that CI sees
# the benchmarks still work against the module as built: thr, lat and rpc,
# inproc and over TCP, callcost, and tx <-> an application thread
# (threads.sh). Each run has a timeout of its own; any failure, missing
# report or hang fails the script.
#   bench/smoke.sh        (after tt package build, from anywhere)
# The module comes from .rocks of the checkout; Tarantool from
# $TARANTOOL, .tarantool/bin of the checkout or PATH.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$here")
step_timeout=${SMOKE_STEP_TIMEOUT:-60}

if [ -n "${TARANTOOL:-}" ]; then
    tarantool=$TARANTOOL
elif [ -x "$root/.tarantool/bin/tarantool" ]; then
    tarantool=$root/.tarantool/bin/tarantool
else
    tarantool=$(command -v tarantool) || { echo "smoke: no tarantool" >&2; exit 1; }
fi

so=$root/.rocks/lib/tarantool/zmq/lib.so
if [ ! -f "$so" ]; then
    echo "smoke: $so is missing: run tt package build first" >&2
    exit 1
fi

# The implementation directory common.lua loads the module from, and the
# working directory of the runs: not the checkout, which Tarantool would
# search first.
base=${SMOKE_WORKDIR:-${RUNNER_TEMP:-$HOME/.cache/agent-tmp}}
mkdir -p "$base"
work=$(mktemp -d "$base/zmq-smoke.XXXXXX")
pids=()
cleanup() {
    for p in "${pids[@]}"; do kill "$p" 2>/dev/null || true; done
    rm -rf "$work"
}
trap cleanup EXIT
mkdir -p "$work/impl/zmq" "$work/run"
ln -s "$root"/zmq/*.lua "$so" "$work/impl/zmq/"
version=$root/.rocks/share/tarantool/zmq/_version.lua
if [ -f "$version" ]; then ln -s "$version" "$work/impl/zmq/"; fi
export ZMQ_IMPL_DIR=$work/impl
cd "$work/run"

"$tarantool" --version | head -1
failed=0
port=$((20000 + RANDOM % 20000))

fail() {
    echo "FAIL: $*" >&2
    failed=$((failed + 1))
}

# check NAME STATUS LOG: a run passes when it exited 0 and reported.
check() {
    local name=$1 status=$2 log=$3
    if [ "$status" = 124 ] || [ "$status" = 137 ]; then
        fail "$name: no end in ${step_timeout} s"
    elif [ "$status" != 0 ]; then
        fail "$name: exit status $status"
    elif ! grep -q '^bench=' "$log"; then
        fail "$name: no report"
    else
        grep '^bench=' "$log" | sed "s/^/$name: /"
        return 0
    fi
    sed "s/^/  $name| /" "$log" >&2
    return 1
}

# one NAME SCRIPT ARGS...: a scenario in one process.
one() {
    local name=$1 script=$2
    shift 2
    local log=$work/$name.log status=0
    timeout -k 5 "$step_timeout" "$tarantool" "$here/$script" "$@" \
        >"$log" 2>&1 || status=$?
    check "$name" "$status" "$log" || true
}

# pair NAME SCRIPT SERVER CLIENT REPORTER COUNT SIZE: a scenario over TCP,
# two processes; REPORTER (server or client) is the side whose report ends
# the run. The other side of thr (push) waits to be killed then: queued
# messages are lost on exit.
pair() {
    local name=$1 script=$2 srole=$3 crole=$4 reporter=$5 count=$6 size=$7
    local ep="tcp://127.0.0.1:$port"
    port=$((port + 1))
    local slog=$work/$name.server.log clog=$work/$name.client.log
    local sstatus=0 cstatus=0
    timeout -k 5 "$step_timeout" "$tarantool" "$here/$script" \
        "$srole" "$ep" "$count" "$size" >"$slog" 2>&1 &
    local server=$!
    pids+=("$server")
    sleep 0.3
    timeout -k 5 "$step_timeout" "$tarantool" "$here/$script" \
        "$crole" "$ep" "$count" "$size" >"$clog" 2>&1 &
    local client=$!
    pids+=("$client")
    if [ "$reporter" = server ]; then
        wait "$server" || sstatus=$?
        if [ "$sstatus" = 0 ] && ! kill -0 "$client" 2>/dev/null; then
            # Gone before it was killed: it failed.
            wait "$client" || cstatus=$?
            fail "$name: $crole ended by itself, status $cstatus"
            sed "s/^/  $name $crole| /" "$clog" >&2
        fi
        kill "$client" 2>/dev/null || true
        wait "$client" 2>/dev/null || true
        check "$name" "$sstatus" "$slog" || true
    else
        wait "$client" || cstatus=$?
        wait "$server" || sstatus=$?
        check "$name" "$cstatus" "$clog" || true
        if [ "$sstatus" != 0 ]; then
            fail "$name: $srole exit status $sstatus"
            sed "s/^/  $name $srole| /" "$slog" >&2
        fi
    fi
}

one lat-inproc-16 lat.lua inproc 2000 16
one thr-inproc-16 thr.lua inproc 50000 16
one thr-inproc-1k thr.lua inproc 10000 1024
pair lat-tcp-16 lat.lua rep req client 1000 16
pair thr-tcp-16 thr.lua pull push server 50000 16
pair thr-tcp-1k thr.lua pull push server 10000 1024
one callcost-16 callcost.lua 20 16
one callcost-1k callcost.lua 20 1024
one rpc-inproc rpc.lua inproc 2000
pair rpc-tcp rpc.lua server client client 2000 16

# tx <-> an application thread: an instance of its own (bench/threads.sh).
log=$work/threads.log
status=0
BENCH_WORKDIR=$work timeout -k 5 "$step_timeout" "$here/threads.sh" 1 20000 \
    >"$log" 2>&1 || status=$?
if check threads "$status" "$log" &&
        [ "$(grep -c '^bench=' "$log")" != 6 ]; then
    fail "threads: not every scenario reported"
fi

if [ "$failed" != 0 ]; then
    echo "smoke: $failed failed" >&2
    exit 1
fi
echo "smoke: ok"
