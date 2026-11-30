#!/usr/bin/env bash
# tx <-> an application thread (bench/threads.lua): RUNS runs of every
# scenario, then the median of each.
#   bench/threads.sh [RUNS [COUNT]]     (after tt package build)
# The module comes from ZMQ_IMPL_DIR if set, else from the checkout as
# built (as bench/smoke.sh does); Tarantool from $TARANTOOL, .tarantool/bin
# of the checkout or PATH.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$here")
runs=${1:-5}
count=${2:-500000}

if [ -n "${TARANTOOL:-}" ]; then
    tarantool=$TARANTOOL
elif [ -x "$root/.tarantool/bin/tarantool" ]; then
    tarantool=$root/.tarantool/bin/tarantool
else
    tarantool=$(command -v tarantool) || { echo "threads: no tarantool" >&2; exit 1; }
fi

base=${BENCH_WORKDIR:-${RUNNER_TEMP:-$HOME/.cache/agent-tmp}}
mkdir -p "$base"
work=$(mktemp -d "$base/zmq-threads.XXXXXX")
trap 'rm -rf "$work"' EXIT
if [ -z "${ZMQ_IMPL_DIR:-}" ]; then
    so=$root/.rocks/lib/tarantool/zmq/lib.so
    [ -f "$so" ] || { echo "threads: $so is missing: run tt package build" >&2; exit 1; }
    mkdir -p "$work/impl/zmq"
    ln -s "$root"/zmq/*.lua "$so" "$work/impl/zmq/"
    export ZMQ_IMPL_DIR=$work/impl
fi
cat > "$work/config.yaml" <<EOF
groups:
  g:
    replicasets:
      r:
        instances:
          i:
            iproto:
              listen:
                - uri: unix/:./i.iproto
threads:
  groups:
    - name: workers
      size: 1
EOF

for run in $(seq "$runs"); do
    rm -rf "$work/run"
    mkdir -p "$work/run"
    (cd "$work/run" && "$tarantool" --name i --config "$work/config.yaml" \
        "$here/threads.lua" "$work/run" "$count" 16 2>"$work/run.log") |
        grep '^bench=' | tee -a "$work/all.txt" ||
        { sed 's/^/  | /' "$work/run.log" >&2; exit 1; }
    echo "run $run done" >&2
done

echo "medians of $runs runs:"
for scenario in $(grep -o 'scenario=[^ ]*' "$work/all.txt" | sort -u | cut -d= -f2); do
    grep " scenario=$scenario " "$work/all.txt" |
        grep -o -E '(msg_per_sec|rtt_us)=[0-9.]+' |
        awk -F= -v s="$scenario" '{ k = $1; v[NR] = $2 }
            END { n = asort(v); m = n % 2 ? v[(n + 1) / 2] : (v[n / 2] + v[n / 2 + 1]) / 2;
                  printf "%s %s=%s\n", s, k, m }'
done
