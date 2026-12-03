-- The bench of the queues of the broker, stage 2: PUT, TAKE + ACK and
-- end-to-end rates and latencies, with wal.mode write and fsync; over NULL
-- (no encryption), every request checked against the rights of its
-- principal as in stage 4. From broker/ of the checkout, after
-- `tt package build` there (README.md):
--
--   tt run ../examples/broker/queue_bench.lua [DIR [SECONDS]]
--
-- It makes a directory of its own, a new one in DIR (a temporary directory
-- of $TMPDIR by default), holding the data of a broker per WAL mode, each
-- in a process of its own; it removes that directory, and only it, at the
-- end. Every scenario runs for SECONDS (2 by default) over TCP from this
-- process; its clients share this process's one tx thread, which can be
-- what limits at the higher rates. Each scenario says what its rate and
-- latency count; on Linux it also counts the write syscalls of the
-- broker's WAL thread (/proc), as stage 1's bench does. A failure of any
-- worker fails the bench; no wait is unbounded.
local clock = require('clock')
local fiber = require('fiber')
local fio = require('fio')

-- zmq and zmq_broker come from .rocks/ of the current directory, broker/
-- of the checkout as README.md runs the bench; the search root stays
-- there when the broker process moves to its own work_dir.
---@diagnostic disable-next-line: undefined-field, need-check-nil
package.setsearchroot(fio.cwd())

local zmq = require('zmq')

-- The broker process: `queue_bench.lua serve MODE DIR`. It prints its
-- endpoint once it serves; when its stdin is closed it prints the number
-- of transactions MVCC aborted by a conflict and exits.
if arg[1] == 'serve' then
    local mode, dir = arg[2], fio.abspath(arg[3])
    box.cfg({
        work_dir = dir,
        wal_mode = mode,
        memtx_use_mvcc_engine = true,
        memtx_memory = 1024 * 1024 * 1024,
        log = fio.pathjoin(dir, 'broker.log'),
    })
    local queue = require('zmq_broker.queue')
    local broker = require('zmq_broker.broker')
    -- No socket of zmq.role: the bench serves its own, below.
    broker.apply({ sockets = {} })
    queue.apply({ default = { visibility_timeout = 60 } })
    -- The principal of the clients, with every right to the queues, which
    -- the broker checks on every request. NULL, as in stage 2 (no
    -- encryption: bench.lua measures what CURVE costs); a ZAP handler,
    -- asked because of the zap_domain, gives every connection the
    -- principal.
    local public = zmq.curve_keypair()
    require('zmq_broker.authz').put('bench', public --[[@as string]],
        { queues = { produce = true, consume = true } })
    local ctx = zmq.context({ name = 'bench-null' })
    zmq.auth.zap(function()
        return true, 'bench', require('zmq_broker.authz').properties('bench')
    end, { context = ctx })
    local sock = assert(ctx:socket('router', { zap_domain = 'bench', bind = 'tcp://127.0.0.1:*' }))
    broker.serve(function() return sock end, 256)
    print(sock.opts.last_endpoint)
    io.flush()
    fiber.new(function()
        fio.open('/dev/stdin'):read(1) -- EOF: the bench is over
        print(('conflicts %d'):format(queue.conflicts))
        io.flush()
        os.exit(0)
    end)
    return
end

local queue_client = require('zmq_broker.queue_client')
local popen = require('popen')

local duration = tonumber(arg[2]) or 2
local PAYLOAD = string.rep('x', 100)
local WORKERS = 64

---@param samples number[] seconds
---@param q number
---@return number microseconds
local function percentile(samples, q)
    if #samples == 0 then
        return 0
    end
    table.sort(samples)
    return samples[math.max(1, math.ceil(#samples * q))] * 1e6
end

---The write syscalls of the WAL thread of the broker process so far, from
---/proc (Linux), or nil: as stage 1's bench counts them. A write syscall
---is not a WAL batch nor an fsync; what the counts say of those is
---inferred.
---@param pid integer
---@return number?
local function wal_writes(pid)
    for _, task in ipairs(fio.glob(('/proc/%d/task/*'):format(pid)) or {}) do
        local f = fio.open(fio.pathjoin(task, 'comm'))
        local comm = f and f:read(64) or ''
        if f then f:close() end
        if comm:match('^wal') then
            f = fio.open(fio.pathjoin(task, 'io'))
            local io_stat = f and f:read(4096) or ''
            if f then f:close() end
            return tonumber(io_stat:match('syscw:%s*(%d+)'))
        end
    end
end

---@param name string
---@param messages integer
---@param elapsed number
---@param samples number[]
---@param writes? number the write syscalls of the WAL thread during the scenario
local function report(name, messages, elapsed, samples, writes)
    print(('  %-52s %7d msgs %9.0f msg/s   p50 %7.0f us   p99 %7.0f us  %s'):format(name,
        messages, messages / elapsed, percentile(samples, 0.5), percentile(samples, 0.99),
        writes and writes > 0 and ('%6.2f msg/WAL-thread write syscall'):format(messages / writes)
            or ''))
end

---Run `fibers` fibers of `body(i, deadline, samples)` for `duration`
---seconds: the messages they report and the latencies they sampled. An
---error of any of them is raised here once all have ended; a fiber still
---running 30 s after the deadline is an error too.
---@param fibers integer
---@param body fun(i: integer, deadline: number, samples: number[]): integer
---@return integer messages
---@return number elapsed
---@return number[] samples
local function run(fibers, body)
    local samples, total, left, errors = {}, 0, fibers, {}
    local started = clock.monotonic()
    local deadline = started + duration
    for i = 1, fibers do
        fiber.create(function()
            local ok, n = pcall(body, i, deadline, samples)
            if ok then
                total = total + n
            else
                errors[#errors + 1] = tostring(n)
            end
            left = left - 1
        end)
    end
    while left > 0 do
        if clock.monotonic() > deadline + 30 then
            error(('%d workers still running 30 s after the deadline'):format(left), 0)
        end
        fiber.sleep(0.01)
    end
    if #errors > 0 then
        error(('%d workers failed, the first: %s'):format(#errors, errors[1]), 0)
    end
    return total, clock.monotonic() - started, samples
end

---Check a reply of the client: its value, or an error.
---@param v any
---@param err any
---@return any
local function check(v, err)
    if v == nil and err ~= nil then
        error(('%s: %s'):format(err.code, tostring(err.message)), 0)
    end
    return v
end

---@param c queue.Client
---@param fibers integer
local function putters(c, fibers)
    return run(fibers, function(i, deadline, samples)
        local n, producer = 0, ('%d/%d'):format(fibers, i)
        while clock.monotonic() < deadline do
            local t0 = clock.monotonic()
            check(c:put('bench', producer, n, PAYLOAD))
            samples[#samples + 1] = clock.monotonic() - t0
            n = n + 1
        end
        return n
    end)
end

---TAKE + ACK until the deadline or an empty queue.
---@param c queue.Client
---@param fibers integer
local function consumers(c, fibers)
    return run(fibers, function(_, deadline, samples)
        local n = 0
        while clock.monotonic() < deadline do
            local t0 = clock.monotonic()
            local m, err = c:take('bench')
            if m ~= nil then
                check(c:ack(m.token))
                samples[#samples + 1] = clock.monotonic() - t0
                n = n + 1
            elseif err == nil then
                break -- the queue is empty
            elseif err.code ~= 'CONFLICT' then
                check(m, err)
            end
        end
        return n
    end)
end

---@param server any a popen handle
local function stop(server)
    server:shutdown({ stdin = true })
    local conflicts = server:read({ timeout = 10 })
    local status = server:wait({ timeout = 10 })
    if status == nil or status.state ~= popen.state.EXITED then
        server:kill()
        server:wait({ timeout = 10 })
    end
    server:close()
    return conflicts and conflicts:match('conflicts (%d+)')
end

---@param base string
---@param mode string
local function bench(base, mode)
    local dir = fio.pathjoin(base, mode)
    assert(fio.mkdir(dir))
    local server = assert(popen.new({ arg[-1], arg[0], 'serve', mode, dir },
        { stdin = popen.opts.PIPE, stdout = popen.opts.PIPE }))
    local ok, err = pcall(function()
        local line = server:read({ timeout = 30 })
        local endpoint = line and line:match('^(tcp://%S+)')
        if endpoint == nil then
            error('the broker did not start: see ' .. fio.pathjoin(dir, 'broker.log'), 0)
        end
        local c = assert(queue_client.new({ connect = endpoint, timeout = 10, retries = 0 }))
        print(('wal.mode = %s (%s)'):format(mode, endpoint))
        ---Report a scenario with the write syscalls of the WAL thread in it.
        ---@param name string
        ---@param fn fun(): integer, number, number[]
        local function scenario(name, fn)
            local w0 = wal_writes(server.pid)
            local n, elapsed, samples = fn()
            local w1 = wal_writes(server.pid)
            report(name, n, elapsed, samples, w0 and w1 and w1 - w0 or nil)
        end

        local ok2, err2 = pcall(function()
            scenario('put, 1 producer', function() return putters(c, 1) end)
            scenario(('put, %d producers'):format(WORKERS), function()
                return putters(c, WORKERS)
            end)
            scenario('take + ack, 1 consumer (per pair)', function() return consumers(c, 1) end)
            scenario(('take + ack, %d consumers (per pair)'):format(WORKERS), function()
                return consumers(c, WORKERS)
            end)

            -- End to end: a producer puts its send time, in a payload of
            -- PAYLOAD's size, and waits until the consumer has taken and
            -- acknowledged it (one message in flight: a latency with no
            -- backlog); the consumer polls TAKE back to back (no push). The
            -- latency is from before the PUT to the reply of the TAKE that
            -- got it; the rate counts whole PUT + TAKE + ACK cycles, the
            -- empty TAKEs of the polling included.
            local e2e, received = {}, 0
            ---@type integer?
            local sent
            local consumer_err
            local consumer = fiber.new(function()
                local cok, cerr = pcall(function()
                    while sent == nil or received < sent do
                        local m = check(c:take('e2e'))
                        if m ~= nil then
                            e2e[#e2e + 1] = clock.monotonic() - tonumber(m.payload:match('^(%S+)'))
                            check(c:ack(m.token))
                            received = received + 1
                        end
                    end
                end)
                if not cok then
                    consumer_err = cerr
                end
            end)
            consumer:set_joinable(true)
            local w0 = wal_writes(server.pid)
            local n, elapsed = run(1, function(_, deadline)
                local k = 0
                while clock.monotonic() < deadline and consumer_err == nil do
                    local stamp = ('%.9f'):format(clock.monotonic())
                    check(c:put('e2e', 'e2e', k, stamp .. (' '):rep(#PAYLOAD - #stamp)))
                    k = k + 1
                    local limit = clock.monotonic() + 30
                    while received < k and consumer_err == nil do
                        if clock.monotonic() > limit then
                            error('the end-to-end consumer did not get a message in 30 s', 0)
                        end
                        fiber.yield()
                    end
                end
                return k
            end)
            sent = n
            local limit = clock.monotonic() + 30
            while received < sent and consumer_err == nil do
                if clock.monotonic() > limit then
                    consumer:cancel()
                    error('the end-to-end consumer did not catch up in 30 s', 0)
                end
                fiber.sleep(0.01)
            end
            consumer:join()
            if consumer_err ~= nil then
                error(consumer_err, 0)
            end
            local w1 = wal_writes(server.pid)
            report('end to end, PUT to TAKE reply; rate: cycles', n, elapsed, e2e,
                w0 and w1 and w1 - w0 or nil)
        end)
        c:close()
        if not ok2 then
            error(err2, 0)
        end
    end)
    local conflicts = stop(server)
    if not ok then
        error(err, 0)
    end
    print(('  transactions aborted by a conflict and run again: %s'):format(conflicts or '?'))
end

-- A directory of our own: removed at the end, whatever happens.
local base
if arg[1] ~= nil then
    base = fio.pathjoin(arg[1], 'queue-bench.' .. ('%02x'):rep(4):format(require('digest').urandom(4):byte(1, 4)))
    -- mkdir fails on a path that exists: nothing of the user's is reused.
    if not fio.mkdir(base) then
        error('cannot make the directory ' .. base, 0)
    end
else
    base = assert(fio.tempdir())
end
-- Absolute: the broker process changes its directory to its work_dir, and
-- then opens its log by the path it was given.
base = fio.abspath(base)
print(('queue bench: %s s per scenario, %d B payloads, %s'):format(duration, #PAYLOAD,
    _TARANTOOL))
local ok, err = pcall(function()
    bench(base, 'write')
    bench(base, 'fsync')
end)
fio.rmtree(base)
zmq.default_context():term(0)
if not ok then
    print('queue bench: ' .. tostring(err))
    os.exit(1)
end
os.exit(0)
