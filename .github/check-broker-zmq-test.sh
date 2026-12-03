#!/usr/bin/env bash
# The tests of .github/check-broker-zmq.sh: copies of the zmq of TREE, a
# tree that passes the check against ROCKS (broker/.rocks after the build,
# say), as .rocks/ of a directory of their own, each changed so that the
# check is to fail, the copy as it is excepted.
#
# Usage: .github/check-broker-zmq-test.sh ROCKS TREE
set -euo pipefail
[ $# = 2 ] || { echo "usage: check-broker-zmq-test.sh ROCKS TREE" >&2; exit 2; }
rocks=$1
tree=$2
check=$(cd "$(dirname "$0")" && pwd)/check-broker-zmq.sh
work=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/check-broker-zmq-test.XXXXXX")
trap 'rm -rf "$work"' EXIT
failures=0

# copy NAME: $work/NAME/.rocks, the zmq of TREE alone; prints its path.
copy() {
	local dest=$work/$1/.rocks
	mkdir -p "$dest/share/tarantool/rocks" "$dest/lib/tarantool"
	cp -R "$tree/share/tarantool/zmq" "$dest/share/tarantool/"
	cp -R "$tree/share/tarantool/rocks/zmq" "$dest/share/tarantool/rocks/"
	cp -R "$tree/lib/tarantool/zmq" "$dest/lib/tarantool/"
	echo "$dest"
}
# expect pass|fail WHAT DIR: the check of DIR.
expect() {
	local want=$1 what=$2 dir=$3 rc=0
	GITHUB_ACTIONS='' "$check" "$rocks" "$dir" > "$work/out" 2>&1 || rc=$?
	if { [ "$want" = pass ] && [ $rc = 0 ]; } || { [ "$want" = fail ] && [ $rc != 0 ]; }; then
		echo "ok ($want): $what"
	else
		echo "FAILED: $what: wanted it to $want, exit status $rc"
		failures=$((failures + 1))
	fi
	# What the check found.
	sed 's/^/  | /' "$work/out"
}

lib=$(cd "$tree/lib/tarantool/zmq" && ls lib.*)

expect pass "the zmq of the tree" "$(copy same)"

d=$(copy changed)
echo '-- changed' >> "$d/share/tarantool/zmq/codec.lua"
expect fail "a file of the rock changed" "$d"

d=$(copy missing)
rm "$d/share/tarantool/zmq/codec.lua"
expect fail "a file of the rock missing" "$d"

d=$(copy shadow-lua)
echo 'return {}' > "$d/share/tarantool/zmq.lua"
expect fail "zmq.lua beside zmq/init.lua, which require('zmq') takes" "$d"

d=$(copy shadow-lib-lua)
echo 'return {}' > "$d/share/tarantool/zmq/lib.lua"
expect fail "zmq/lib.lua, which require('zmq.lib') takes before zmq/$lib" "$d"

d=$(copy shadow-native)
cp "$d/lib/tarantool/zmq/$lib" "$d/lib/tarantool/zmq.${lib#lib.}"
expect fail "zmq.${lib#lib.} beside zmq/$lib" "$d"

d=$(copy shadow-lua51)
mkdir -p "$d/share/lua/5.1"
echo 'return {}' > "$d/share/lua/5.1/zmq.lua"
expect fail "share/lua/5.1/zmq.lua" "$d"

d=$(copy extra-symlink)
ln -s init.lua "$d/share/tarantool/zmq/extra.lua"
expect fail "a symlink in zmq/ the rock has not" "$d"

d=$(copy symlinked)
mv "$d/share/tarantool/zmq/codec.lua" "$work/codec.lua"
ln -s "$work/codec.lua" "$d/share/tarantool/zmq/codec.lua"
expect fail "a file of the rock as a symlink to a copy of it" "$d"

d=$(copy versions)
mkdir "$d/share/tarantool/rocks/zmq/0.9.0-1"
expect fail "another version of zmq" "$d"

if [ $failures -gt 0 ]; then
	echo "$failures of the tests of check-broker-zmq.sh failed" >&2
	exit 1
fi
