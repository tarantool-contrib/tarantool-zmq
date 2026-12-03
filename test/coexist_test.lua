-- The module and the libzmq and libsodium of the system in one process
-- (test/coexist.lua), in each order: the module loaded first, in this
-- process, which the helper has loaded it into; the system libraries
-- first, local (ffi.load's default) and global (RTLD_GLOBAL), each in a
-- Tarantool of its own. Skipped where the system has neither.
local t = require('luatest')
local clock = require('clock')
local fio = require('fio')
local popen = require('popen')

require('test.helper')
local coexist = require('test.coexist')

local g = t.group('coexist')

-- A child that runs longer is killed, and the test fails.
local CHILD_TIMEOUT = 60

---The tarantool this process runs, to run another: arg[-1], as Tarantool
---(and tt, which runs luatest by it) sets it, looked up in PATH when it is
---a bare name; /proc/self/exe of Linux else.
---@return string?
local function tarantool()
    local exe = arg[-1]
    if exe ~= nil and not exe:find('/') then
        for dir in (os.getenv('PATH') or ''):gmatch('[^:]+') do
            local path = fio.pathjoin(dir, exe)
            if fio.path.is_file(path) then
                exe = path
                break
            end
        end
    end
    if exe ~= nil and exe:find('/') and fio.path.is_file(exe) then
        return fio.abspath(exe)
    end
    return fio.readlink('/proc/self/exe')
end

---Run `code` in a Tarantool of its own; its exit status and what it
---printed. Killed after `timeout` seconds, CHILD_TIMEOUT by default: the
---status is nil then.
---@param code string
---@param timeout? number
---@return integer?, string
local function run_lua(code, timeout)
    timeout = timeout or CHILD_TIMEOUT
    local exe = assert(tarantool(), 'no tarantool to run')
    -- popen has no option for stderr into the pipe of stdout: the shell
    -- joins them, for a failure to show what the child wrote there.
    local ph = assert(popen.new({ '/bin/sh', '-c', 'exec "$@" 2>&1', 'sh', exe, '-e', code }, {
        stdin = popen.opts.DEVNULL, stdout = popen.opts.PIPE,
    }))
    local deadline = clock.monotonic() + timeout
    local out = {}
    local timed_out = false
    while true do
        local left = deadline - clock.monotonic()
        if left <= 0 then timed_out = true break end
        local chunk, err = ph:read({ timeout = left })
        if chunk == nil then
            timed_out = clock.monotonic() >= deadline
            if not timed_out then table.insert(out, '[read: ' .. tostring(err) .. ']') end
            break
        end
        if chunk == '' then break end
        table.insert(out, chunk)
    end
    local status
    if not timed_out then
        status = ph:wait({ timeout = math.max(deadline - clock.monotonic(), 0.1) })
        timed_out = status == nil
    end
    if timed_out then
        ph:signal(popen.signal.SIGKILL)
        ph:wait()
        table.insert(out, ('[killed after %g s]'):format(timeout))
    end
    ph:close()
    if status ~= nil and status.exit_code == nil then
        table.insert(out, ('[%s by signal %s]'):format(status.state, tostring(status.signo)))
    end
    return status and status.exit_code, table.concat(out)
end

---coexist.run(order) in a Tarantool of its own.
---@param order string
---@return integer?, string
local function run_child(order)
    return run_lua(([[
        package.path = %q
        package.cpath = %q
        local ok, res = pcall(function()
            return require('test.coexist').run(%q)
        end)
        print(ok and 'OK ' .. res or 'FAIL ' .. tostring(res))
        -- Before the exit, which a libzmq left running may crash.
        io.stdout:flush()
        os.exit(ok and 0 or 1)
    ]]):format(package.path, package.cpath, order))
end

-- A child that hangs is killed in time, not waited for.
g.test_child_is_killed = function()
    t.skip_if(tarantool() == nil, 'no tarantool to run')
    local t0 = clock.monotonic()
    local status, out = run_lua("print('started') require('fiber').sleep(100)", 1)
    t.assert_equals(status, nil, out)
    t.assert_str_contains(out, 'killed after 1 s')
    t.assert_lt(clock.monotonic() - t0, 10)
end

g.test_module_first = function()
    local libs, why = coexist.libs()
    t.skip_if(libs == nil, why)
    t.assert_str_contains(coexist.run('module'), 'with CURVE')
end

g.test_system_first = function()
    local libs, why = coexist.libs()
    t.skip_if(libs == nil, why)
    t.skip_if(tarantool() == nil, 'no tarantool to run')
    local status, out = run_child('system')
    t.assert_equals(status, 0, out)
    t.assert_str_contains(out, 'OK module libzmq')
end

g.test_system_global_first = function()
    local libs, why = coexist.libs()
    t.skip_if(libs == nil, why)
    t.skip_if(tarantool() == nil, 'no tarantool to run')
    local status, out = run_child('system-global')
    t.assert_equals(status, 0, out)
    t.assert_str_contains(out, 'OK module libzmq')
    t.assert_str_contains(out, ', global')
end
