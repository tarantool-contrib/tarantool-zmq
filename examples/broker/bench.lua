-- The bench of the broker, stages 1 and 4: publish and fetch rates,
-- end-to-end latency, with wal.mode write over NULL (no encryption) and
-- over CURVE, and with fsync over CURVE; every request is checked against
-- its principal's rights. From broker/ of the checkout, after
-- `tt package build` there (README.md):
--
--   tt run ../examples/broker/bench.lua [DIR [SECONDS]]
--
-- It makes a directory of its own, a new one with a unique name under DIR
-- (an existing directory), or a temporary directory of $TMPDIR without
-- DIR, and removes that one alone at the end. For each WAL mode it starts
-- a broker in a process of its own, with its data in a subdirectory of
-- that, and runs every scenario against it over TCP for SECONDS (2 by
-- default) from this process. The clients share this one process (and its
-- one tx thread): at the higher rates they can be what limits.
local clock = require('clock')
local fiber = require('fiber')
local fio = require('fio')
local json = require('json')

-- zmq and zmq_broker come from .rocks/ of the current directory, broker/
-- of the checkout as README.md runs the bench; the search root stays
-- there when the broker process moves to its own work_dir.
---@diagnostic disable-next-line: undefined-field, need-check-nil
package.setsearchroot(fio.cwd())

local zmq = require('zmq')

-- The broker process: `bench.lua serve MODE DIR MECHANISM SERVER_SECRET
-- CLIENT_PUBLIC`, keys made for this run alone. It prints its endpoint
-- once it serves, and exits when its stdin is closed. It refuses a DIR
-- that holds a database already.
if arg[1] == 'serve' then
    local mode, dir = arg[2], fio.abspath(arg[3])
    local mechanism, server_secret, client_public = arg[4], arg[5], arg[6]
    for _, pattern in ipairs({ '*.snap', '*.xlog', '*.vylog' }) do
        if #(fio.glob(fio.pathjoin(dir, pattern)) or {}) > 0 then
            error(('bench: %s holds a database: not using it'):format(dir), 0)
        end
    end
    box.cfg({
        work_dir = dir,
        wal_mode = mode,
        memtx_use_mvcc_engine = true,
        memtx_memory = 1024 * 1024 * 1024,
        log = fio.pathjoin(dir, 'broker.log'),
    })
    local broker = require('zmq_broker.broker')
    -- The schema, retention, and the ZAP handler of the broker on its
    -- context; no socket of zmq.role to serve.
    broker.apply({ sockets = {} })
    -- The principal of the clients: every right, checked on every request
    -- as for any other.
    require('zmq_broker.authz').put('bench', client_public, { produce = true, consume = true, groups = true })
    local sock
    if mechanism == 'CURVE' then
        sock = assert(zmq.context({ name = 'broker' }):socket('router', {
            curve_server = true, curve_secretkey = server_secret, bind = 'tcp://127.0.0.1:*',
        }))
    else
        -- NULL: no encryption; ZAP, asked because of the zap_domain, gives
        -- every connection the principal, so the broker does the same work
        -- per request but CURVE's.
        local ctx = zmq.context({ name = 'bench-null' })
        zmq.auth.zap(function()
            return true, 'bench', require('zmq_broker.authz').properties('bench')
        end, { context = ctx })
        sock = assert(ctx:socket('router', { zap_domain = 'bench', bind = 'tcp://127.0.0.1:*' }))
    end
    broker.serve(function() return sock end, 256)
    print(sock.opts.last_endpoint)
    io.flush()
    fiber.new(function()
        require('fio').open('/dev/stdin'):read(1) -- EOF: the bench is over
        os.exit(0)
    end)
    return
end

local client = require('zmq_broker.client')
local popen = require('popen')

local duration = tonumber(arg[2]) or 2
local PAYLOAD = string.rep('x', 100)
-- How long a scenario may take beyond its duration before the bench fails.
local GRACE = 30

-- The directory of this run, made here and so removed at the end.
local base
if arg[1] ~= nil then
    assert(fio.path.is_dir(arg[1]), 'bench: DIR must be an existing directory')
    -- mkdir() fails on an existing path: the directory is new, this run's.
    base = fio.pathjoin(arg[1], ('broker-bench-%s'):format(
        require('digest').urandom(6):hex()))
    assert(fio.mkdir(base), 'bench: cannot make ' .. base)
else
    base = assert(fio.tempdir())
end
-- Absolute: the broker process changes its directory to its work_dir, and
-- then opens its log by the path it was given.
base = fio.abspath(base)

---The value, or raise with what the client returned.
---@generic T
---@param value T?
---@param err any
---@return T
local function must(value, err)
    if value == nil then
        error(('bench: %s'):format(json.encode(err)), 2)
    end
    return value
end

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
---/proc (Linux), or nil.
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
---@param messages number
---@param elapsed number
---@param samples number[]
---@param writes? number the write syscalls of the WAL thread during the scenario
local function report(name, messages, elapsed, samples, writes)
    print(('  %-44s %9.0f msg/s  p50 %7.0f us  p99 %7.0f us  %s'):format(name,
        messages / elapsed, percentile(samples, 0.5), percentile(samples, 0.99),
        writes and writes > 0 and ('%6.1f msg/WAL-thread write syscall'):format(messages / writes) or ''))
end

---Run `fibers` fibers of `body(i, deadline, samples)` for `duration`
---seconds: the messages they report and the latencies they sampled. The
---first error of a fiber is raised once all have ended; the wait is
---bounded.
---@param fibers integer
---@param body fun(i: integer, deadline: number, samples: number[]): number
---@return number messages
---@return number elapsed
---@return number[] samples
local function run(fibers, body)
    local samples, left = {}, fibers
    local total = 0 ---@type number
    local failure ---@type any
    local started = clock.monotonic()
    local deadline = started + duration
    for i = 1, fibers do
        fiber.create(function()
            local ok, n = pcall(body, i, deadline, samples)
            if ok then
                total = total + n -- after body(): it yields
            else
                failure = failure or n
            end
            left = left - 1
        end)
    end
    while left > 0 do
        if clock.monotonic() > deadline + GRACE then
            error('bench: the workers did not end in time')
        end
        fiber.sleep(0.01)
    end
    if failure ~= nil then
        error(failure, 0)
    end
    return total, clock.monotonic() - started, samples
end

---Publishers of one message per call: `fibers` of them, each to the
---partition `partition_of(i)`.
---@param c broker.Client
---@param topic string
---@param fibers integer
---@param partition_of fun(i: integer): integer
local function publishers(c, topic, fibers, partition_of)
    return run(fibers, function(i, deadline, samples)
        local n, producer = 0, topic .. '/' .. i
        while clock.monotonic() < deadline do
            local t0 = clock.monotonic()
            must(c:publish(topic, partition_of(i), producer, n, PAYLOAD))
            samples[#samples + 1] = clock.monotonic() - t0
            n = n + 1
        end
        return n
    end)
end

---End to end: a producer publishes, one at a time, its send time in a
---payload of PAYLOAD's size; a consumer polls FETCH back to back (stage 1
---has no push). The rate counts until the consumer has every message.
---@param c broker.Client
---@return number messages
---@return number elapsed
---@return number[] samples
local function end_to_end(c)
    local received, e2e = 0, {} ---@type number, number[]
    local last ---@type number?
    local failure ---@type any
    local done = false
    local started = clock.monotonic()
    local consumer = fiber.new(function()
        local ok, err = pcall(function()
            local offset = 0 ---@type number
            while not done do
                local messages = must(c:fetch('e2e', 0, offset, 100)) --[[@as table[] ]]
                local now = clock.monotonic()
                for _, m in ipairs(messages) do
                    e2e[#e2e + 1] = now - tonumber(m[2]:match('^(%S+)'))
                end
                if #messages > 0 then
                    last = now
                end
                offset = offset + #messages
                received = received + #messages
            end
        end)
        if not ok then
            failure = err
        end
    end)
    consumer:set_joinable(true)
    local ok, sent = pcall(run, 1, function(_, deadline)
        local n = 0
        while clock.monotonic() < deadline and failure == nil do
            local stamp = ('%.9f'):format(clock.monotonic())
            must(c:publish('e2e', 0, 'e2e', n, stamp .. (' '):rep(#PAYLOAD - #stamp)))
            n = n + 1
        end
        return n
    end)
    while ok and failure == nil and received < sent and
        clock.monotonic() < started + duration + GRACE do
        fiber.sleep(0.001)
    end
    done = true
    consumer:join()
    if not ok then
        error(sent, 0)
    elseif failure ~= nil then
        error(failure, 0)
    elseif received < sent then
        error(('bench: end to end: %d of %d messages arrived'):format(received, sent))
    end
    return received, (last or clock.monotonic()) - started, e2e
end

---@param mode string the wal.mode
---@param mechanism 'NULL'|'CURVE'
local function bench(mode, mechanism)
    local dir = fio.pathjoin(base, mode .. '-' .. mechanism)
    assert(fio.mkdir(dir))
    local server_public, server_secret = zmq.curve_keypair()
    local client_public, client_secret = zmq.curve_keypair()
    local server = assert(popen.new({ arg[-1], arg[0], 'serve', mode, dir, mechanism,
        server_secret, client_public }, { stdin = popen.opts.PIPE, stdout = popen.opts.PIPE }))
    local ok, err = pcall(function()
        local endpoint = assert(server:read({ timeout = 30 })):match('^(%S+)')
        assert(endpoint, 'bench: the broker did not start')
        local copts = { connect = endpoint, timeout = 10, retries = 0 }
        if mechanism == 'CURVE' then
            copts.server_key, copts.public_key, copts.secret_key =
                server_public, client_public, client_secret
        end
        local c = assert(client.new(copts))
        print(('wal.mode = %s, %s (%s)'):format(mode, mechanism, endpoint))

        ---Report a scenario with the write syscalls of the WAL thread in it.
        ---@param name string
        ---@param fn fun(): number, number, number[]
        local function scenario(name, fn)
            local w0 = wal_writes(server.pid)
            local n, elapsed, samples = fn()
            local w1 = wal_writes(server.pid)
            report(name, n, elapsed, samples, w0 and w1 and w1 - w0 or nil)
        end

        scenario('publish, 1 publisher', function()
            return publishers(c, 'seq', 1, function() return 0 end)
        end)
        scenario('publish, 64 publishers, 1 partition', function()
            return publishers(c, 'one', 64, function() return 0 end)
        end)
        scenario('publish, 64 publishers, 64 partitions', function()
            return publishers(c, 'many', 64, function(i) return i end)
        end)
        local BATCH = 100
        local payloads = {}
        for i = 1, BATCH do
            payloads[i] = PAYLOAD
        end
        scenario(('publish, 1 publisher, batches of %d'):format(BATCH), function()
            return run(1, function(_, deadline, samples)
                local n = 0
                while clock.monotonic() < deadline do
                    local t0 = clock.monotonic()
                    must(c:publish_batch('batch', 0, 'batch', n, payloads))
                    samples[#samples + 1] = clock.monotonic() - t0
                    n = n + BATCH
                end
                return n
            end)
        end)
        scenario('fetch, 1 consumer, 100 per FETCH', function()
            return run(1, function(_, deadline, samples)
                local offset, n = 0, 0 ---@type number, number
                while clock.monotonic() < deadline do
                    local t0 = clock.monotonic()
                    local messages = must(c:fetch('batch', 0, offset, 100)) --[[@as table[] ]]
                    samples[#samples + 1] = clock.monotonic() - t0
                    n = n + #messages
                    -- From the start again at the end of the partition.
                    offset = #messages > 0 and offset + #messages or 0
                end
                return n
            end)
        end)
        scenario('end to end, 1 producer, 1 consumer polling', function()
            return end_to_end(c)
        end)
        c:close()
    end)
    server:shutdown({ stdin = true })
    server:wait({ timeout = 10 })
    server:kill()
    server:close()
    if not ok then
        error(err, 0)
    end
end

print(('broker bench: %s s per scenario, %d B payloads, %s'):format(duration, #PAYLOAD,
    _TARANTOOL))
local ok, err = pcall(function()
    -- What CURVE costs, then what fsync costs with it.
    bench('write', 'NULL')
    bench('write', 'CURVE')
    bench('fsync', 'CURVE')
end)
fio.rmtree(base)
zmq.default_context():term(0)
if not ok then
    error(err, 0)
end
os.exit(0)
