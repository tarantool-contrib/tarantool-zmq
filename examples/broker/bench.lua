-- The bench of the broker, stage 1: publish and fetch rates, end-to-end
-- latency, with wal.mode write and fsync. From the root of the checkout,
-- after `tt package build`:
--
--   tt run examples/broker/bench.lua [DIR [SECONDS]]
--
-- For each WAL mode it starts a broker in a process of its own, with its
-- data in DIR/<mode> (a temporary directory of $TMPDIR by default, removed
-- at the end), and runs every scenario against it over TCP for SECONDS
-- (2 by default) from this process. The clients share this one process
-- (and its one tx thread): at the higher rates they can be what limits.
local clock = require('clock')
local fiber = require('fiber')
local fio = require('fio')

local here = fio.dirname(fio.abspath(arg[0]))
---@diagnostic disable-next-line: inject-field
package.path = here .. '/?.lua;' .. package.path

local zmq = require('zmq')

-- The broker process: `bench.lua serve MODE DIR`. It prints its endpoint
-- once it serves, and exits when its stdin is closed.
if arg[1] == 'serve' then
    local mode, dir = arg[2], arg[3]
    box.cfg({
        work_dir = dir,
        wal_mode = mode,
        memtx_use_mvcc_engine = true,
        memtx_memory = 1024 * 1024 * 1024,
        log = fio.pathjoin(dir, 'broker.log'),
    })
    local broker = require('broker')
    broker.apply({})
    local sock = assert(zmq.socket('router', { bind = 'tcp://127.0.0.1:*' }))
    sock:serve(broker.handle, { workers = 256, decode = true, on_error = broker.on_error })
    print(sock.opts.last_endpoint)
    io.flush()
    fiber.new(function()
        require('fio').open('/dev/stdin'):read(1) -- EOF: the bench is over
        os.exit(0)
    end)
    return
end

local client = require('client')
local popen = require('popen')

local base = arg[1] or fio.tempdir()
local duration = tonumber(arg[2]) or 2
local PAYLOAD = string.rep('x', 100)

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

---@param name string
---@param messages integer
---@param elapsed number
---@param samples number[]
local function report(name, messages, elapsed, samples)
    print(('  %-46s %9.0f msg/s   p50 %7.0f us   p99 %7.0f us'):format(name,
        messages / elapsed, percentile(samples, 0.5), percentile(samples, 0.99)))
end

---Run `fibers` fibers of `body(i, deadline, samples)` for `duration`
---seconds: the messages they report and the latencies they sampled.
---@param fibers integer
---@param body fun(i: integer, deadline: number, samples: number[]): integer
---@return integer messages
---@return number elapsed
---@return number[] samples
local function run(fibers, body)
    local samples, total, left = {}, 0, fibers
    local started = clock.monotonic()
    local deadline = started + duration
    for i = 1, fibers do
        fiber.create(function()
            local n = body(i, deadline, samples) -- yields: add after it
            total = total + n
            left = left - 1
        end)
    end
    while left > 0 do
        fiber.sleep(0.01)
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
            assert(c:publish(topic, partition_of(i), producer, n, PAYLOAD))
            samples[#samples + 1] = clock.monotonic() - t0
            n = n + 1
        end
        return n
    end)
end

---@param mode string
local function bench(mode)
    local dir = fio.pathjoin(base, mode)
    assert(fio.mktree(dir))
    local server = assert(popen.new({ arg[-1], arg[0], 'serve', mode, dir },
        { stdin = popen.opts.PIPE, stdout = popen.opts.PIPE }))
    local endpoint = assert(server:read({ timeout = 30 })):match('^(%S+)')
    local c = assert(client.new({ connect = endpoint, timeout = 10, retries = 0 }))
    print(('wal.mode = %s (%s)'):format(mode, endpoint))

    report('publish, 1 publisher', publishers(c, 'seq', 1, function() return 0 end))
    report('publish, 64 publishers, 1 partition', publishers(c, 'one', 64,
        function() return 0 end))
    report('publish, 64 publishers, 64 partitions (group commit)',
        publishers(c, 'many', 64, function(i) return i end))

    local BATCH = 100
    local payloads = {}
    for i = 1, BATCH do
        payloads[i] = PAYLOAD
    end
    report(('publish, 1 publisher, batches of %d (1 txn each)'):format(BATCH),
        run(1, function(_, deadline, samples)
            local n = 0
            while clock.monotonic() < deadline do
                local t0 = clock.monotonic()
                assert(c:publish_batch('batch', 0, 'batch', n, payloads))
                samples[#samples + 1] = clock.monotonic() - t0
                n = n + BATCH
            end
            return n
        end))

    report('fetch, 1 consumer, 100 per FETCH', run(1, function(_, deadline, samples)
        local offset, n = 0, 0
        while clock.monotonic() < deadline do
            local t0 = clock.monotonic()
            local messages = assert(c:fetch('batch', 0, offset, 100))
            samples[#samples + 1] = clock.monotonic() - t0
            n = n + #messages
            -- From the start again at the end of the partition.
            offset = #messages > 0 and offset + #messages or 0
        end
        return n
    end))

    -- End to end: a producer publishes, one at a time, its send time in the
    -- payload; a consumer polls FETCH back to back (stage 1 has no push).
    local received = 0
    local e2e = {}
    local done = false
    local consumer = fiber.new(function()
        local offset = 0
        while not done do
            local messages = assert(c:fetch('e2e', 0, offset, 100))
            local now = clock.monotonic()
            for _, m in ipairs(messages) do
                e2e[#e2e + 1] = now - tonumber(m[2])
            end
            offset = offset + #messages
            received = received + #messages
        end
    end)
    consumer:set_joinable(true)
    local sent, elapsed = run(1, function(_, deadline)
        local n = 0
        while clock.monotonic() < deadline do
            assert(c:publish('e2e', 0, 'e2e', n, ('%.9f'):format(clock.monotonic())))
            n = n + 1
        end
        return n
    end)
    while received < sent do
        fiber.sleep(0.01)
    end
    done = true
    consumer:join()
    report('end to end, 1 producer, 1 consumer polling', sent, elapsed, e2e)

    c:close()
    server:shutdown({ stdin = true })
    server:wait()
    server:close()
    fio.rmtree(dir)
end

print(('broker bench: %s s per scenario, %d B payloads, %s'):format(duration, #PAYLOAD,
    _TARANTOOL))
bench('write')
bench('fsync')
if arg[1] == nil then
    fio.rmtree(base)
end
zmq.default_context():term(0)
os.exit(0)
