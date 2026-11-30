#!/usr/bin/env bash
# Check zmq/lib.so of the default product (Linux): that it is isolated, as
# README claims, and loads where Tarantool alone is installed.
#  - It needs no shared library but those of the C library, libgcc_s and
#    the loader.
#  - It exports luaopen_zmq_lib alone: libzmq, libsodium and libstdc++ in it
#    are hidden.
#  - It imports nothing of a private library, which it is to have linked in
#    itself: no zmq_*, sodium_*, crypto_*, randombytes_*, no C++ runtime
#    (_Z*: std::, operator new and delete, typeinfo; __cxa_*, __gxx_*,
#    __dynamic_cast; GLIBCXX_*, CXXABI_*), whoever exports it - glibc's
#    __cxa_atexit, __cxa_finalize and __cxa_thread_atexit_impl excepted.
#  - What it imports, undefined or named by a dynamic relocation, is of
#    glibc (GLIBC_*); the unwinder of libgcc_s (_Unwind_*,
#    __gcc_personality_v0 of GCC_*); a weak reference of crtbegin; or the
#    API of Tarantool, unversioned: lua_*, luaL_*, luaJIT_* and the
#    functions MODULE_H (module.h) declares, each of which TARANTOOL is to
#    export.
#  - With GLIBC, it needs no glibc newer than that (2.34, say).
# A tool that fails (readelf, nm, objdump) fails the check.
#
# Usage: .github/check-module.sh SO TARANTOOL MODULE_H [GLIBC]
set -euo pipefail
[ $# = 3 ] || [ $# = 4 ] || { echo "usage: check-module.sh SO TARANTOOL MODULE_H [GLIBC]" >&2; exit 2; }
so=$1
tarantool=$2
module_h=$3
floor=${4:-}
problems=0
fail() {
	if [ -n "${GITHUB_ACTIONS:-}" ]; then echo "::error::$so: $*"; else echo "error: $so: $*" >&2; fi
	problems=$((problems + 1))
}
# run VAR CMD...: the output of CMD into VAR; a failure of CMD ends the check.
run() {
	local var=$1 out
	shift
	if ! out=$("$@" 2>&1); then
		fail "$* failed: $out"
		exit 1
	fi
	printf -v "$var" '%s' "$out"
}

[ -f "$so" ] || { fail "no such file"; exit 1; }
[ -f "$module_h" ] || { fail "no module.h at $module_h"; exit 1; }
ls -l "$so"
run dynamic readelf -dW "$so"
needed=$(sed -n 's/.*(NEEDED).*\[\(.*\)\]$/\1/p' <<<"$dynamic")
echo "needs: $(echo $needed)"
bad=$(grep -Ev '^(libc\.so\.6|libm\.so\.6|libpthread\.so\.0|libdl\.so\.2|librt\.so\.1|libgcc_s\.so\.1|ld-linux-[a-z0-9_-]+\.so\.[0-9])$' <<<"$needed" || true)
[ -z "$bad" ] || fail "needs $(echo $bad)"

run defined nm -D --defined-only "$so"
exports=$(awk '{print $3}' <<<"$defined")
[ "$exports" = luaopen_zmq_lib ] || fail "exports more than luaopen_zmq_lib: $(echo $exports)"

run undefined nm -D --undefined-only "$so"
run relocations readelf -rW "$so"
run tarantool_defined nm -D --defined-only "$tarantool"
api=$(awk '{print $3}' <<<"$tarantool_defined" | sed 's/@.*//' | sort -u)
declared=$(grep -oE '\b[A-Za-z_][A-Za-z0-9_]*[[:space:]]*\(' "$module_h" | sed 's/[[:space:](]*$//' | sort -u)

private='^(zmq_|sodium_|crypto_|randombytes_|_Z|__cxa_|__gxx_|__dynamic_cast$)'
glibc_cxa='^__cxa_(atexit|finalize|thread_atexit_impl)$'
weak_crt='^(_ITM_deregisterTMCloneTable|_ITM_registerTMCloneTable|__gmon_start__|__cxa_finalize)$'
declare -A seen
check_symbol() { # NAME[@VERSION]
	local sym=$1 name version=
	[ -z "${seen[$sym]:-}" ] || return 0
	seen[$sym]=1
	name=${sym%%@*}
	[ "$name" = "$sym" ] || version=${sym#*@}
	[ "$name" = luaopen_zmq_lib ] && return 0
	case $version in
	GLIBCXX_* | CXXABI_*) fail "imports $sym of the shared C++ library"; return 0 ;;
	esac
	# The weak references of crtbegin, unversioned where no libc is needed.
	if [ -z "$version" ] && [[ $name =~ $weak_crt ]]; then
		grep -qE "^ +w $name\$" <<<"$undefined" || fail "imports $name, not weakly"
		return 0
	fi
	if [[ $name =~ $private ]] && ! { [[ $version == GLIBC_* ]] && [[ $name =~ $glibc_cxa ]]; }; then
		fail "imports $sym, which a private library linked in is to define"
		return 0
	fi
	case $version in
	GLIBC_*) return 0 ;;
	GCC_*)
		[[ $name =~ ^(_Unwind_[A-Za-z_]+|__gcc_personality_v0)$ ]] ||
			fail "imports $sym of libgcc_s, which is not of its unwinder"
		return 0
		;;
	'') ;;
	*) fail "imports $sym of a library it is not to need"; return 0 ;;
	esac
	if ! [[ $name =~ ^(lua|luaL|luaJIT)_ ]] && ! grep -qxF -- "$name" <<<"$declared"; then
		fail "imports $name, which is not of the API of Tarantool (lua.h, lauxlib.h, module.h)"
		return 0
	fi
	grep -qxF -- "$name" <<<"$api" || fail "imports $name, which $tarantool does not export"
}
count=0
while read -r sym; do
	[ -n "$sym" ] || continue
	check_symbol "$sym"
	count=$((count + 1))
done <<<"$(awk '{print $NF}' <<<"$undefined")"
# The symbols the dynamic relocations name, @version as readelf prints it.
while read -r sym; do
	[ -n "$sym" ] || continue
	check_symbol "$sym"
done <<<"$(awk 'NF >= 5 && $1 ~ /^[0-9a-f]+$/ && $5 !~ /^[0-9a-f]+$/ {print $5}' <<<"$relocations" |
	sed 's/@@/@/' | sort -u)"
echo "imports: $count undefined symbols and those of the relocations checked"

if [ -n "$floor" ]; then
	run versions objdump -T "$so"
	glibc=$(grep -o 'GLIBC_[0-9.]*' <<<"$versions" | sort -uV | tail -n 1 || true)
	echo "needs ${glibc:-no versioned glibc}, at most GLIBC_$floor"
	if [ -n "$glibc" ] && [ "$(printf '%s\n' "$glibc" "GLIBC_$floor" | sort -V | tail -n 1)" != "GLIBC_$floor" ]; then
		fail "needs $glibc, newer than the declared minimum, glibc $floor"
	fi
fi

[ "$problems" = 0 ] || exit 1
echo "$so: ok"
