#!/bin/bash
# check-vendor-trees.sh SRC SCRATCH: what configure of SRC/vendor removes of
# a build directory (vendor/CMakeLists.txt). Fails on a file it should have
# kept.
set -u
src=$1
# A directory of its own in SCRATCH, which may be shared (RUNNER_TEMP):
# nothing else of SCRATCH is touched.
w=$(mktemp -d "$2/check-vendor-trees.XXXXXX") || exit 1
trap 'rm -rf "$w"' EXIT
fail=0
# A directory of another named sodium-*: kept.
mkdir -p "$w/b1/sodium-unrelated"; touch "$w/b1/sodium-unrelated/marker"
cmake -S "$src/vendor" -B "$w/b1" > "$w/b1.log" 2>&1 || { echo "b1: configure failed"; fail=1; }
[ -f "$w/b1/sodium-unrelated/marker" ] || { echo "b1: sodium-unrelated/marker removed"; fail=1; }
[ -f "$w/b1/tarantool-zmq-sodium/.tarantool-zmq-sodium" ] || { echo "b1: no mark"; fail=1; }
# tarantool-zmq-sodium/ not marked: an error, nothing removed.
mkdir -p "$w/b2/tarantool-zmq-sodium/0123456789ab"; touch "$w/b2/tarantool-zmq-sodium/0123456789ab/x"
if cmake -S "$src/vendor" -B "$w/b2" > "$w/b2.log" 2>&1; then echo "b2: configure took an unmarked directory"; fail=1; fi
[ -f "$w/b2/tarantool-zmq-sodium/0123456789ab/x" ] || { echo "b2: file removed"; fail=1; }
# Marked: the tree of another id goes, another file stays.
mkdir -p "$w/b1/tarantool-zmq-sodium/0123456789ab" "$w/b1/tarantool-zmq-sodium/notes" \
	"$w/b1/tarantool-zmq-sodium/cafe" "$w/b1/tarantool-zmq-sodium/0123456789ab-dirty"
touch "$w/b1/tarantool-zmq-sodium/notes/x" "$w/b1/tarantool-zmq-sodium/README" \
	"$w/b1/tarantool-zmq-sodium/cafe/marker"
cmake -S "$src/vendor" -B "$w/b1" > "$w/b1.log" 2>&1 || { echo "b1 again: configure failed"; fail=1; }
[ ! -e "$w/b1/tarantool-zmq-sodium/0123456789ab" ] || { echo "b1: old tree kept"; fail=1; }
[ ! -e "$w/b1/tarantool-zmq-sodium/0123456789ab-dirty" ] || { echo "b1: old dirty tree kept"; fail=1; }
# Hex, but shorter than an id: not of this file, kept.
[ -f "$w/b1/tarantool-zmq-sodium/cafe/marker" ] || { echo "b1: cafe/marker removed"; fail=1; }
[ -f "$w/b1/tarantool-zmq-sodium/notes/x" ] && [ -f "$w/b1/tarantool-zmq-sodium/README" ] ||
	{ echo "b1: a file not of an old tree removed"; fail=1; }
[ -f "$w/b1/sodium-unrelated/marker" ] || { echo "b1 again: sodium-unrelated/marker removed"; fail=1; }
[ $fail = 0 ] && echo "build trees: ok"
exit $fail
