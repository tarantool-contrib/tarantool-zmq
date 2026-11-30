#!/usr/bin/env bash
# Check zmq/lib.so of the default product (Linux), as a machine with
# Tarantool alone loads it:
#  - it needs no shared library but those of the C library, libgcc_s and the
#    loader;
#  - it exports luaopen_zmq_lib alone: libzmq, libsodium and libstdc++ in
#    it are hidden;
#  - each symbol it takes from elsewhere, undefined or named by a dynamic
#    relocation, is of glibc (GLIBC_*), of libgcc_s (GCC_*), a weak symbol
#    of the C runtime, or one TARANTOOL exports (the Lua and module API);
#  - with GLIBC, it needs no glibc newer than that (2.34, say).
#
# Usage: .github/check-module.sh SO TARANTOOL [GLIBC]
set -euo pipefail
[ $# = 2 ] || [ $# = 3 ] || { echo "usage: check-module.sh SO TARANTOOL [GLIBC]" >&2; exit 2; }
so=$1
tarantool=$2
floor=${3:-}
problems=0
fail() {
	if [ -n "${GITHUB_ACTIONS:-}" ]; then echo "::error::$so: $*"; else echo "error: $so: $*" >&2; fi
	problems=$((problems + 1))
}

ls -l "$so"
needed=$(readelf -dW "$so" | sed -n 's/.*(NEEDED).*\[\(.*\)\]$/\1/p')
echo "needs: $(echo $needed)"
bad=$(grep -Ev '^(libc\.so\.6|libm\.so\.6|libpthread\.so\.0|libdl\.so\.2|librt\.so\.1|libgcc_s\.so\.1|ld-linux-[a-z0-9_-]+\.so\.[0-9])$' <<<"$needed" || true)
[ -z "$bad" ] || fail "needs $(echo $bad)"

exports=$(nm -D --defined-only "$so" | awk '{print $3}')
[ "$exports" = luaopen_zmq_lib ] || fail "exports more than luaopen_zmq_lib: $(echo $exports)"

# What Tarantool exports, unversioned, for the modules it loads.
api=$(nm -D --defined-only "$tarantool" | awk '{print $3}' | sed 's/@.*//' | sort -u)
# Weak references of crtbegin, which nothing need define.
weak_crt='^(_ITM_deregisterTMCloneTable|_ITM_registerTMCloneTable|__gmon_start__)$'
undefined=$(nm -D --undefined-only "$so")
declare -A seen
check_symbol() { # NAME[@VERSION]
	local sym=$1
	[ -z "${seen[$sym]:-}" ] || return 0
	seen[$sym]=1
	case $sym in
	*@GLIBC_* | *@GCC_*) return 0 ;;
	*@*) fail "takes $sym, of a library it is not to need"; return 0 ;;
	esac
	if [[ $sym =~ $weak_crt ]] && grep -qE "^ +w $sym\$" <<<"$undefined"; then
		return 0
	fi
	[ "$sym" = luaopen_zmq_lib ] && return 0
	grep -qxF -- "$sym" <<<"$api" || fail "takes $sym, which neither the C library nor Tarantool exports"
}
count=0
while read -r sym; do
	check_symbol "$sym"
	count=$((count + 1))
done < <(awk '{print $2}' <<<"$undefined")
# The symbols the dynamic relocations name, @version as readelf prints it.
while read -r sym; do
	check_symbol "$sym"
done < <(readelf -rW "$so" | awk 'NF >= 5 && $1 ~ /^[0-9a-f]+$/ && $5 !~ /^[0-9a-f]+$/ {print $5}' |
	sed 's/@@/@/' | sort -u)
echo "undefined: $count symbols checked"

if [ -n "$floor" ]; then
	glibc=$(objdump -T "$so" | grep -o 'GLIBC_[0-9.]*' | sort -uV | tail -n 1)
	echo "needs ${glibc:-no versioned glibc}, at most GLIBC_$floor"
	if [ -n "$glibc" ] && [ "$(printf '%s\n' "$glibc" "GLIBC_$floor" | sort -V | tail -n 1)" != "GLIBC_$floor" ]; then
		fail "needs $glibc, newer than the declared minimum, glibc $floor"
	fi
fi

[ "$problems" = 0 ] || exit 1
echo "$so: ok"
