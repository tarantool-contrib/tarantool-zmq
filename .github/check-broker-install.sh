#!/usr/bin/env bash
# Check that the rocks of zmq-broker install where nothing else is, as a
# project that depends on them would have them: the .all.rock and the
# .src.rock in PACK, the directory tt package pack wrote them into in
# broker/, each by LuaRocks (tt rocks) into a new tree of its own, with zmq
# from ROCKS, the directory the zmq of the checkout is packed into
# (.github/actions/broker), as the one rock server.
#  - The install of each rock succeeds; that of the .src.rock builds it as
#    its build table says, without tt.
#  - The zmq of the tree is that of the checkout (check-broker-zmq.sh).
#  - Tarantool loads the roles roles.zmq-broker, roles.zmq-broker-queue
#    and roles.zmq-broker-ha, each with its validate, apply and stop, and
#    the modules of zmq_broker, every other module the tree has too, each
#    from its file in the tree: zmq_broker.broker from
#    share/tarantool/zmq_broker/broker.lua, ...
# The trees are in a new directory the check makes in WORK, which is to be
# outside of any tt project; it is removed when the check passes, and kept
# for a look when it fails. Nothing else of WORK is touched.
#
# Usage: .github/check-broker-install.sh PACK ROCKS WORK
set -euo pipefail
[ $# = 3 ] || { echo "usage: check-broker-install.sh PACK ROCKS WORK" >&2; exit 2; }
check_zmq=$(cd "$(dirname "$0")" && pwd)/check-broker-zmq.sh
pack=$(cd "$1" && pwd)
rocks=$(cd "$2" && pwd)
mkdir -p "$3"
work=$(mktemp -d "$(cd "$3" && pwd -P)/check-broker-install.XXXXXX")

# The modules the rock has; any other the tree has is loaded too.
expected="roles.zmq-broker roles.zmq-broker-queue roles.zmq-broker-ha
zmq_broker.authz zmq_broker.broker zmq_broker.client zmq_broker.consumer
zmq_broker.flow zmq_broker.ha zmq_broker.queue zmq_broker.queue_client
zmq-broker._version"

cat >"$work/load.lua" <<'EOF'
-- Usage: tarantool load.lua TREE MODULE...
local tree = arg[1]
package.path = tree .. '/share/tarantool/?.lua;' .. tree .. '/share/tarantool/?/init.lua'
package.cpath = tree .. '/lib/tarantool/?.so;' .. tree .. '/lib/tarantool/?.dylib'
local problems = 0
local function fail(fmt, ...)
    io.stderr:write(('error: %s: '):format(tree), fmt:format(...), '\n')
    problems = problems + 1
end
-- The file of the module in the tree, NAME.lua or NAME/init.lua, is the
-- one package.search() finds: it follows every loader require() does,
-- those of .rocks/ of the current directory and its parents too.
local function from_tree(name)
    local fio = require('fio')
    local want = ('%s/share/tarantool/%s'):format(tree, (name:gsub('%.', '/')))
    want = fio.path.is_file(want .. '.lua') and want .. '.lua' or want .. '/init.lua'
    local path = package.search(name)
    if path == nil or fio.abspath(path) ~= fio.abspath(want) then
        fail('%s is found at %s, not at %s', name, path, want)
    end
end
for i = 2, #arg do
    local name = arg[i]
    from_tree(name)
    local ok, module = pcall(require, name)
    if not ok then
        fail('require(%q): %s', name, module)
    elseif name:match('^roles%.') then
        for _, f in ipairs({'validate', 'apply', 'stop'}) do
            if type(module[f]) ~= 'function' then
                fail('the role %s has no %s', name, f)
            end
        end
    end
end
if problems > 0 then
    os.exit(1)
end
print(('%s: loaded %d modules'):format(tree, #arg - 1))
os.exit(0)
EOF

problems=0
fail() {
	if [ -n "${GITHUB_ACTIONS:-}" ]; then echo "::error::$*"; else echo "error: $*" >&2; fi
	problems=$((problems + 1))
}
for kind in all src; do
	set -- "$pack"/zmq-broker-*."$kind".rock
	if [ $# != 1 ] || [ ! -f "$1" ]; then
		fail "$pack is to hold one $kind rock of zmq-broker"
		continue
	fi
	tree=$work/$kind/tree
	mkdir -p "$work/$kind"
	echo "== $1"
	if ! (cd "$work/$kind" && tt rocks --tree "$tree" --only-server "$rocks" install "$1"); then
		fail "the install of $1 failed"
		continue
	fi
	"$check_zmq" "$rocks" "$tree" || fail "the zmq of $tree is not that of the checkout"
	modules=$expected
	while IFS= read -r file; do
		name=${file#"$tree/share/tarantool/"}
		name=${name%.lua}
		name=${name%/init}
		name=${name//\//.}
		case " ${modules//$'\n'/ } " in *" $name "*) ;; *) modules="$modules $name" ;; esac
	done < <(find "$tree/share/tarantool" -name '*.lua' \
		-not -path "$tree/share/tarantool/rocks/*" -not -path "$tree/share/tarantool/zmq/*")
	# shellcheck disable=SC2086 # The names are words.
	(cd "$work/$kind" && tarantool "$work/load.lua" "$tree" $modules) ||
		fail "Tarantool does not load the modules of $1 from $tree"
done

if [ $problems -gt 0 ]; then
	echo "the trees are kept in $work" >&2
	exit 1
fi
rm -rf "$work"
echo "$pack: the rocks of zmq-broker install and load"
