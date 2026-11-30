-- The module and the libzmq and libsodium of the system in one process
-- (test/coexist.lua), in both orders: the module loaded first, in this
-- process, which the helper has loaded it into; the system libraries
-- first, in a Tarantool of its own. Skipped where the system has neither.
local t = require('luatest')
local fio = require('fio')
local popen = require('popen')

require('test.helper')
local coexist = require('test.coexist')

local g = t.group('coexist')

g.test_module_first = function()
    local libs, why = coexist.libs()
    t.skip_if(libs == nil, why)
    t.assert_str_contains(coexist.run(false), 'with CURVE')
end

g.test_system_first = function()
    local libs, why = coexist.libs()
    t.skip_if(libs == nil, why)
    local exe = fio.readlink('/proc/self/exe')
    t.skip_if(exe == nil, 'no /proc/self/exe to run Tarantool by')
    local code = ([[
        package.path = %q
        package.cpath = %q
        local ok, res = pcall(function()
            return require('test.coexist').run(true)
        end)
        print(ok and 'OK ' .. res or 'FAIL ' .. tostring(res))
        os.exit(ok and 0 or 1)
    ]]):format(package.path, package.cpath)
    local ph = assert(popen.new({ exe, '-e', code }, {
        stdin = popen.opts.DEVNULL, stdout = popen.opts.PIPE,
        stderr = popen.opts.STDOUT,
    }))
    local out = {}
    while true do
        local chunk = ph:read({ timeout = 60 })
        if chunk == nil or chunk == '' then break end
        table.insert(out, chunk)
    end
    local status = ph:wait()
    ph:close()
    local text = table.concat(out)
    t.assert_equals(status.exit_code, 0, text)
    t.assert_str_contains(text, 'OK module libzmq')
end
