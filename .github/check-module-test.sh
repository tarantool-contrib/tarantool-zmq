#!/usr/bin/env bash
# The tests of .github/check-module.sh: tiny modules, made here with cc,
# that it is to pass or to fail, and tools of its that fail.
#
# Usage: .github/check-module-test.sh TARANTOOL MODULE_H
set -euo pipefail
[ $# = 2 ] || { echo "usage: check-module-test.sh TARANTOOL MODULE_H" >&2; exit 2; }
tarantool=$1
module_h=$2
check=$(dirname "$(readlink -f "$0")")/check-module.sh
work=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/check-module-test.XXXXXX")
trap 'rm -rf "$work"' EXIT
failures=0

# module NAME C-BODY [LDFLAGS...]: $work/NAME.so of luaopen_zmq_lib, which
# references what C-BODY declares, hidden but for the entry point.
module() {
	local name=$1 body=$2
	shift 2
	printf '%s\n' "$body" > "$work/$name.c"
	printf '{ global: luaopen_zmq_lib; local: *; };\n' > "$work/map"
	cc -shared -fPIC -o "$work/$name.so" "$work/$name.c" \
		-Wl,--version-script="$work/map" -Wl,--unresolved-symbols=ignore-all "$@"
}
# expect pass|fail WHAT CMD...
expect() {
	local want=$1 what=$2 rc=0
	shift 2
	"$@" > "$work/out" 2>&1 || rc=$?
	if { [ "$want" = pass ] && [ $rc = 0 ]; } || { [ "$want" = fail ] && [ $rc != 0 ]; }; then
		echo "ok ($want): $what"
	else
		echo "FAILED: $what: wanted it to $want, exit status $rc"
		sed 's/^/  | /' "$work/out"
		failures=$((failures + 1))
	fi
}

api='struct lua_State; int lua_gettop(struct lua_State *); void *fiber_self(void);
int luaopen_zmq_lib(struct lua_State *L) { fiber_self(); return lua_gettop(L); }'
module good "$api"
expect pass "a module of the Lua and module.h API" "$check" "$work/good.so" "$tarantool" "$module_h"

module zmq "$api
int zmq_send(void *, const void *, unsigned long, int);
int use(void) { return zmq_send(0, 0, 0, 0); }"
expect fail "a module that imports zmq_send" "$check" "$work/zmq.so" "$tarantool" "$module_h"

module sodium "$api
int sodium_init(void);
int use(void) { return sodium_init(); }"
expect fail "a module that imports sodium_init" "$check" "$work/sodium.so" "$tarantool" "$module_h"

module new "$api
void *_Znwm(unsigned long);
void *use(void) { return _Znwm(1); }"
expect fail "a module that imports operator new, unversioned" "$check" "$work/new.so" "$tarantool" "$module_h"

module cxa "$api
void *__cxa_allocate_exception(unsigned long);
void *use(void) { return __cxa_allocate_exception(1); }"
expect fail "a module that imports __cxa_allocate_exception" "$check" "$work/cxa.so" "$tarantool" "$module_h"

module other "$api
int not_of_tarantool(void);
int use(void) { return not_of_tarantool(); }"
expect fail "a module that imports a symbol of no API" "$check" "$work/other.so" "$tarantool" "$module_h"

if printf 'int main(void){return 0;}\n' | c++ -x c++ -c -o /dev/null - 2> /dev/null; then
	printf '#include <string>\nextern "C" int luaopen_zmq_lib(void *) { std::string s("x"); return (int)s.find("x"); }\n' \
		> "$work/cxx.cc"
	c++ -shared -fPIC -O0 -o "$work/cxx.so" "$work/cxx.cc" \
		-Wl,--version-script="$work/map"
	expect fail "a module linked against the shared libstdc++" "$check" "$work/cxx.so" "$tarantool" "$module_h"
fi

mkdir "$work/bin"
for tool in readelf nm; do
	rm -f "$work/bin/"*
	printf '#!/bin/sh\necho "%s: broken" >&2\nexit 1\n' "$tool" > "$work/bin/$tool"
	chmod +x "$work/bin/$tool"
	expect fail "the check when $tool fails" env PATH="$work/bin:$PATH" \
		"$check" "$work/good.so" "$tarantool" "$module_h"
done
rm -f "$work/bin/"*
printf '#!/bin/sh\n[ "$1" = -rW ] && { echo "readelf: broken" >&2; exit 1; }\nexec readelf.real "$@"\n' \
	> "$work/bin/readelf"
ln -s "$(command -v readelf)" "$work/bin/readelf.real"
chmod +x "$work/bin/readelf"
expect fail "the check when readelf -rW alone fails" env PATH="$work/bin:$PATH" \
	"$check" "$work/good.so" "$tarantool" "$module_h"

[ "$failures" = 0 ] || { echo "$failures failed" >&2; exit 1; }
echo "check-module.sh: all as expected"
