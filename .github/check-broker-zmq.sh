#!/usr/bin/env bash
# Check that the zmq of a tree of rocks is that of the checkout: the rock of
# zmq in ROCKS, the directory the zmq of the checkout is packed into
# (.github/actions/broker). tt installs a rock from any server of
# TT_REGISTRIES that has its version for this platform, and the lock of
# broker/ pins the version of zmq alone (broker/README.md, Tests): with the
# rock of the checkout missing, or not of this platform, a rock of the same
# version from another server, a published one or one of another build,
# would take its place and pass the build and the tests.
#  - ROCKS holds one binary rock of zmq.
#  - Every file of that rock in lua/ and lib/ is in TREE, a regular file,
#    byte for byte: lua/X is share/tarantool/X, lib/X is lib/tarantool/X.
#  - TREE has nothing else a loader could take for a module of zmq: no
#    other file or symlink in zmq/, and no zmq.* (zmq.lua, zmq.so, ...), of
#    share/tarantool/, lib/tarantool/, share/lua/5.1/ and lib/lua/5.1/.
#  - TREE has no other version of zmq than that of the rock.
#  - Tarantool, in the parent directory of TREE, as tt test runs the tests
#    of broker/ in broker/ with its .rocks/, and with TREE first in
#    package.path and package.cpath, finds each module of the rock in its
#    file of the rock: zmq in zmq/init.lua, zmq.lib in zmq/lib.so (or
#    lib.dylib), ...
# A tool that fails (unzip, cmp, tarantool) fails the check.
#
# Usage: .github/check-broker-zmq.sh ROCKS TREE
set -euo pipefail
[ $# = 2 ] || { echo "usage: check-broker-zmq.sh ROCKS TREE" >&2; exit 2; }
rocks=$1
tree=$(cd "$2" && pwd -P)
problems=0
fail() {
	if [ -n "${GITHUB_ACTIONS:-}" ]; then echo "::error::$tree: $*"; else echo "error: $tree: $*" >&2; fi
	problems=$((problems + 1))
}

shopt -s nullglob
found=()
for rock in "$rocks"/zmq-[0-9]*.rock; do
	case $rock in *.src.rock) ;; *) found+=("$rock") ;; esac
done
if [ ${#found[@]} != 1 ]; then
	fail "$rocks is to hold one binary rock of zmq, the rock of the checkout, and holds ${#found[@]}"
	exit 1
fi
rock=${found[0]}
# zmq-1.0.0-1.linux-x86_64.rock: the version is 1.0.0-1.
version=${rock##*/zmq-}
version=${version%.*.rock}

# The files of the rock, in the tree; each module with the file it is to
# be loaded from, a line "NAME<tab>PATH" of modules.
files=$(unzip -Z1 "$rock")
modules=
checked=0
while IFS= read -r file; do
	case $file in
	lua/*.lua)
		dest=$tree/share/tarantool/${file#lua/}
		name=${file#lua/}
		name=${name%.lua}
		name=${name%/init}
		;;
	lib/*.so | lib/*.dylib)
		dest=$tree/lib/tarantool/${file#lib/}
		name=${file#lib/}
		name=${name%.*}
		;;
	lua/* | lib/*) fail "$file of $rock is no module: the check knows no such file"; continue ;;
	*) continue ;;
	esac
	if [ -L "$dest" ]; then
		fail "$dest, $file of $rock, is a symlink, not the file of the rock"
	elif [ ! -f "$dest" ]; then
		fail "$dest, $file of $rock, is not installed"
	elif ! unzip -p "$rock" "$file" | cmp -s - "$dest"; then
		fail "$dest is not $file of $rock: zmq is not that of the checkout"
	fi
	modules+="${name//\//.}"$'\t'"$dest"$'\n'
	checked=$((checked + 1))
done <<<"$files"
[ $checked -gt 0 ] || fail "$rock has no file in lua/ or lib/"

# Nothing else a loader could take for a module of zmq.
for base in share/tarantool lib/tarantool share/lua/5.1 lib/lua/5.1; do
	for top in "$tree/$base/zmq" "$tree/$base"/zmq.*; do
		[ -e "$top" ] || [ -L "$top" ] || continue
		while IFS= read -r dest; do
			case $dest in
			"$tree/share/tarantool/"*) file=lua/${dest#"$tree/share/tarantool/"} ;;
			"$tree/lib/tarantool/"*) file=lib/${dest#"$tree/lib/tarantool/"} ;;
			*) file= ;;
			esac
			if [ -z "$file" ] || ! grep -Fqx -- "$file" <<<"$files"; then
				fail "$dest is not of $rock: a loader could take it for a module of zmq"
			fi
		done < <(find "$top" \( -type f -o -type l \))
	done
done

# The one version of zmq the tree has is that of the rock.
installed=$(ls "$tree/share/tarantool/rocks/zmq" 2>/dev/null || true)
[ "$installed" = "$version" ] ||
	fail "zmq $version, that of $rock, is to be the one version of zmq installed; installed: ${installed//$'\n'/ }"

# The file each module of the rock is loaded from. package.search() follows
# the loaders require() does, .rocks/ of the current directory first.
resolve='
local fio = require("fio")
local tree = os.getenv("CHECK_TREE")
package.path = tree .. "/share/tarantool/?.lua;" .. tree .. "/share/tarantool/?/init.lua;" ..
    package.path
package.cpath = tree .. "/lib/tarantool/?.so;" .. tree .. "/lib/tarantool/?.dylib;" ..
    package.cpath
local wrong = 0
for name, want in os.getenv("CHECK_MODULES"):gmatch("([^\t\n]+)\t([^\n]+)") do
    local got = package.search(name)
    if got == nil or fio.abspath(got) ~= fio.abspath(want) then
        print(("require(%q) loads %s, not %s"):format(name, tostring(got), want))
        wrong = wrong + 1
    end
end
os.exit(wrong == 0 and 0 or 1)
'
if ! out=$(cd "$(dirname "$tree")" && CHECK_TREE=$tree CHECK_MODULES=$modules \
	tarantool -e "$resolve" 2>&1); then
	while IFS= read -r line; do
		fail "$line"
	done <<<"$out"
fi

if [ $problems -gt 0 ]; then
	exit 1
fi
echo "$tree: zmq $version is that of $rock ($checked files)"
