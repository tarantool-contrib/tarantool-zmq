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
#  - Every file of that rock in lua/ and lib/ is in TREE, byte for byte:
#    lua/X is share/tarantool/X, lib/X is lib/tarantool/X.
#  - TREE has no other file in share/tarantool/zmq/ and lib/tarantool/zmq/,
#    and no other version of zmq than that of the rock.
# A tool that fails (unzip, cmp) fails the check.
#
# Usage: .github/check-broker-zmq.sh ROCKS TREE
set -euo pipefail
[ $# = 2 ] || { echo "usage: check-broker-zmq.sh ROCKS TREE" >&2; exit 2; }
rocks=$1
tree=$2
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

# The files of the rock, in the tree.
files=$(unzip -Z1 "$rock")
checked=0
while IFS= read -r file; do
	case $file in
	lua/*) dest=$tree/share/tarantool/${file#lua/} ;;
	lib/*) dest=$tree/lib/tarantool/${file#lib/} ;;
	*) continue ;;
	esac
	if [ ! -f "$dest" ]; then
		fail "$dest, $file of $rock, is not installed"
	elif ! unzip -p "$rock" "$file" | cmp -s - "$dest"; then
		fail "$dest is not $file of $rock: zmq is not that of the checkout"
	fi
	checked=$((checked + 1))
done <<<"$files"
[ $checked -gt 0 ] || fail "$rock has no file in lua/ or lib/"

# No file of zmq the rock does not have.
for dir in "$tree/share/tarantool/zmq" "$tree/lib/tarantool/zmq"; do
	[ -d "$dir" ] || continue
	while IFS= read -r dest; do
		case $dest in
		"$tree/share/tarantool/"*) file=lua/${dest#"$tree/share/tarantool/"} ;;
		*) file=lib/${dest#"$tree/lib/tarantool/"} ;;
		esac
		grep -Fqx -- "$file" <<<"$files" ||
			fail "$dest is not of $rock: zmq is not that of the checkout"
	done < <(find "$dir" -type f)
done

# The one version of zmq the tree has is that of the rock.
installed=$(ls "$tree/share/tarantool/rocks/zmq" 2>/dev/null || true)
[ "$installed" = "$version" ] ||
	fail "zmq $version, that of $rock, is to be the one version of zmq installed; installed: ${installed//$'\n'/ }"

if [ $problems -gt 0 ]; then
	exit 1
fi
echo "$tree: zmq $version is that of $rock ($checked files)"
