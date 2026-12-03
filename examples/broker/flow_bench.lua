-- The bench of stage 5 of the broker: pull delivery (FETCH, TAKE) against
-- push delivery (SUBSCRIBE, CONSUME through zmq.credit), as rates of
-- messages delivered, and the end-to-end latency of each; wal.mode write,
-- over NULL (no encryption; bench.lua measures what CURVE costs), every
-- request and every push checked against the rights of its principal. From
-- broker/ of the checkout, after `tt package build` there (README.md):
--
--   tt run ../examples/broker/flow_bench.lua [DIR [SECONDS]]
--
-- It makes a directory of its own, a new one with a unique name in DIR (a
-- temporary directory of $TMPDIR by default), holding the data of a broker
-- in a process of its own; it removes that directory, and only it, at the
-- end. Every scenario runs for SECONDS (2 by default) over TCP from this
-- process, whose one tx thread all the clients share. A failure of any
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

-- The broker process: `flow_bench.lua serve DIR`. It prints the endpoints
-- of its request socket and of its flow socket once it serves, and exits
-- when its stdin is closed. It refuses a DIR that holds a database.
if arg[1] == 'serve' then
    local dir = fio.abspath(arg[2])
    for _, pattern in ipairs({ '*.snap', '*.xlog', '*.vylog' }) do
        if #(fio.glob(fio.pathjoin(dir, pattern)) or {}) > 0 then
            error(('bench: %s holds a database: not using it'):format(dir), 0)
        end
    end
    box.cfg({
        work_dir = dir,
        wal_mode = 'write',
        memtx_use_mvcc_engine = true,
        memtx_memory = 1024 * 1024 * 1024,
        log = fio.pathjoin(dir, 'broker.log'),
    })
    local broker = require('zmq_broker.broker')
    local queue = require('zmq_broker.queue')
    local flow = require('zmq_broker.flow')
    -- No socket of zmq.role: the bench serves its own, below.
    broker.apply({ sockets = {}, flow = { lease = 10 } })
    queue.apply({ default = { visibility_timeout = 60 } })
    local public = zmq.curve_keypair()
    require('zmq_broker.authz').put('bench', public --[[@as string]], { produce = true, consume = true,
        groups = true, queues = { produce = true, consume = true } })
    -- NULL; ZAP, asked because of the zap_domain, gives every connection
    -- the principal, so every request and push is checked as in the role.
    local ctx = zmq.context({ name = 'bench-null' })
    zmq.auth.zap(function()
        return true, 'bench', require('zmq_broker.authz').properties('bench')
    end, { context = ctx })
    local sock = assert(ctx:socket('router', { zap_domain = 'bench', bind = 'tcp://127.0.0.1:*' }))
    local fsock = assert(ctx:socket('router', { zap_domain = 'bench', bind = 'tcp://127.0.0.1:*' }))
    broker.serve(function() return sock end, 256)
    flow.serve(function() return fsock end)
    print(('%s %s'):format(sock.opts.last_endpoint, fsock.opts.last_endpoint))
    io.flush()
    fiber.new(function()
        fio.open('/dev/stdin'):read(1) -- EOF: the bench is over
        os.exit(0)
    end)
    return
end

local client = require('zmq_broker.client')
local consumer = require('zmq_broker.consumer')
local popen = require('popen')

local duration = tonumber(arg[2]) or 2
local PAYLOAD = string.rep('x', 100)
local WINDOW = 100
local FIBERS = 16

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
---@param samples? number[] latencies, for the end-to-end rows
local function report(name, messages, elapsed, samples)
    local lat = ''
    if samples ~= nil then
        lat = ('   p50 %7.0f us   p99 %7.0f us'):format(percentile(samples, 0.5),
            percentile(samples, 0.99))
    end
    print(('  %-50s %7d msgs %9.0f msg/s%s'):format(name, messages, messages / elapsed, lat))
end

---Check a reply of a client: its value, or an error.
---@param v any
---@param err any
---@return any
local function check(v, err)
    if v == nil and err ~= nil then
        error(('%s: %s'):format(err.code, tostring(err.message)), 0)
    end
    return v
end

---Run `fibers` fibers of `body(i, deadline)` for `seconds` (`duration` by
---default): the messages they report and the time it took. An error of
---any of them is raised once all have ended; one still running 30 s after
---the deadline is an error too.
---@param fibers integer
---@param body fun(i: integer, deadline: number): integer
---@param seconds? number
---@return integer messages
---@return number elapsed
local function run(fibers, body, seconds)
    local total, left, errors = 0, fibers, {}
    local started = clock.monotonic()
    local deadline = started + (seconds or duration)
    for i = 1, fibers do
        fiber.create(function()
            local ok, n = pcall(body, i, deadline)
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
    return total, clock.monotonic() - started
end

local last = 0

---A name of this run.
---@param prefix string
---@return string
local function fresh(prefix)
    last = last + 1
    return ('%s-%d'):format(prefix, last)
end

---Publish `n` messages to partition 0 of `topic`, in batches of 1000.
---@param c broker.Client
---@param topic string
---@param n integer
local function fill_topic(c, topic, n)
    local producer = fresh('fill')
    local payloads = {}
    for i = 1, 1000 do
        payloads[i] = PAYLOAD
    end
    for first = 0, n - 1, 1000 do
        local batch = payloads
        if n - first < 1000 then
            batch = { unpack(payloads, 1, n - first) }
        end
        check(c:publish_batch(topic, 0, producer, first, batch))
    end
end

---PUT `n` messages into `queue`, from 64 fibers.
---@param c broker.Client
---@param queue string
---@param n integer
local function fill_queue(c, queue, n)
    local per = math.ceil(n / 64)
    local producer = fresh('fill')
    -- No deadline: the fibers run until they are done (30 s at most).
    run(64, function(i)
        for k = 1, per do
            check(c:request('PUT', queue, producer .. '/' .. i, k, PAYLOAD))
        end
        return per
    end, 0)
end

---Pushed messages of one subscription until the deadline or until none
---comes for a second (the source is drained): each finished by `finish`,
---from `fibers` fibers. The time counts to the last message finished, not
---the second of waiting for none.
---@param cons broker.Consumer
---@param fibers integer
---@param finish fun(m: broker.Pushed)
---@return integer messages
---@return number elapsed
local function pushed(cons, fibers, finish)
    local started = clock.monotonic()
    local last_at = started
    local n, elapsed = run(fibers, function(_, deadline)
        local k = 0
        while clock.monotonic() < deadline do
            local m, err = cons:recv(1)
            if m == nil then
                ---@cast err -nil
                if err.code == 'TIMEOUT' then
                    break
                end
                check(m, err)
            else
                ---@cast m broker.Pushed
                finish(m)
                k = k + 1
                last_at = clock.monotonic()
            end
        end
        return k
    end)
    return n, math.min(elapsed, math.max(last_at - started, 1e-6))
end

---@param c broker.Client
---@param flow_endpoint string
---@return broker.Consumer
local function new_consumer(c, flow_endpoint)
    return assert(consumer.new({ client = c, connect = flow_endpoint, window = WINDOW }))
end

---@param c broker.Client
---@param flow_endpoint string
local function scenarios(c, flow_endpoint)
    local topic = fresh('stream')
    fill_topic(c, topic, math.max(5000, math.floor(60000 * duration)))

    report('stream, pull: FETCH 100, no COMMIT', run(1, function(_, deadline)
        local n, offset = 0, 0
        while clock.monotonic() < deadline do
            local messages = check(c:fetch(topic, 0, offset, 100))
            if #messages == 0 then
                break
            end
            n, offset = n + #messages, offset + #messages
        end
        return n
    end))
    local cons = new_consumer(c, flow_endpoint)
    check(cons:subscribe(fresh('g'), topic, 0))
    report(('stream, push: window %d, no COMMIT'):format(WINDOW),
        pushed(cons, 1, function(m) cons:done(m) end))
    cons:close()

    local group = fresh('g')
    report('stream, pull: FETCH 100 + COMMIT each', run(1, function(_, deadline)
        local n, offset = 0, 0
        while clock.monotonic() < deadline do
            local messages = check(c:fetch(topic, 0, offset, 100))
            if #messages == 0 then
                break
            end
            for _, m in ipairs(messages) do
                check(c:commit(group, topic, 0, m[1]))
                n, offset = n + 1, m[1] + 1
                if clock.monotonic() >= deadline then
                    break
                end
            end
        end
        return n
    end))
    cons = new_consumer(c, flow_endpoint)
    check(cons:subscribe(fresh('g'), topic, 0))
    report(('stream, push: window %d + COMMIT each'):format(WINDOW),
        pushed(cons, 1, function(m) check(cons:ack(m)) end))
    cons:close()

    for _, fibers in ipairs({ 1, FIBERS }) do
        local q = fresh('queue')
        local n = math.max(500, math.floor((fibers == 1 and 4000 or 12000) * duration))
        fill_queue(c, q, n)
        report(('queue, pull: TAKE + ACK, %d fiber(s)'):format(fibers), run(fibers,
            function(_, deadline)
                local k = 0
                while clock.monotonic() < deadline do
                    local reply = check(c:request('TAKE', q))
                    if reply.msg_id == nil then
                        break -- the queue is empty
                    end
                    check(c:request('ACK', reply.token))
                    k = k + 1
                end
                return k
            end))
        q = fresh('queue')
        fill_queue(c, q, n)
        cons = new_consumer(c, flow_endpoint)
        check(cons:consume(q))
        report(('queue, push: window %d + ACK, %d fiber(s)'):format(WINDOW, fibers),
            pushed(cons, fibers, function(m) check(cons:ack(m)) end))
        cons:close()
    end

    -- End to end, one message in flight: the producer publishes its send
    -- time and waits until the consumer has it. Pull: the consumer polls
    -- FETCH back to back. Push: the broker pushes it on the commit.
    for _, mode in ipairs({ 'pull', 'push' }) do
        local e2e_topic = fresh('e2e')
        local samples, received, stop = {}, 0, false
        local consumer_err
        ---@param payload string
        local function got(payload)
            samples[#samples + 1] = clock.monotonic() - tonumber(payload:match('^(%S+)'))
            received = received + 1
        end
        local push_cons
        if mode == 'push' then
            push_cons = new_consumer(c, flow_endpoint)
            check(push_cons:subscribe(fresh('g'), e2e_topic, 0))
        end
        local reader = fiber.new(function()
            local ok, err = pcall(function()
                local offset = 0
                while not stop do
                    if push_cons ~= nil then
                        local m, rerr = push_cons:recv(0.1)
                        if m ~= nil then
                            got(m.payload)
                            push_cons:done(m)
                        elseif (rerr or {}).code ~= 'TIMEOUT' then
                            check(m, rerr)
                        end
                    else
                        for _, m in ipairs(check(c:fetch(e2e_topic, 0, offset, 100))) do
                            got(m[2])
                            offset = m[1] + 1
                        end
                    end
                end
            end)
            if not ok then
                consumer_err = err
            end
        end)
        reader:set_joinable(true)
        local producer = fresh('e2e')
        local n, elapsed = run(1, function(_, deadline)
            local k = 0
            while clock.monotonic() < deadline and consumer_err == nil do
                local stamp = ('%.9f'):format(clock.monotonic())
                check(c:publish(e2e_topic, 0, producer, k, stamp .. (' '):rep(#PAYLOAD - #stamp)))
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
        stop = true
        reader:join()
        if push_cons ~= nil then
            push_cons:close()
        end
        if consumer_err ~= nil then
            error(consumer_err, 0)
        end
        report(('end to end, PUBLISH to %s; rate: cycles'):format(
            mode == 'pull' and 'FETCH reply (polling)' or 'push'), n, elapsed, samples)
    end
end

-- A directory of our own: removed at the end, whatever happens.
local base
if arg[1] ~= nil then
    base = fio.pathjoin(arg[1], 'flow-bench.' .. ('%02x'):rep(4):format(require('digest').urandom(4):byte(1, 4)))
    -- mkdir fails on a path that exists: nothing of the user's is reused.
    if not fio.mkdir(base) then
        error('cannot make the directory ' .. base, 0)
    end
else
    base = assert(fio.tempdir())
end
-- Absolute: the broker process changes its directory to its work_dir.
base = fio.abspath(base)
print(('flow bench: %s s per scenario, %d B payloads, wal.mode = write, NULL, %s'):format(
    duration, #PAYLOAD, _TARANTOOL))
local ok, err = pcall(function()
    local dir = fio.pathjoin(base, 'broker')
    assert(fio.mkdir(dir))
    local server = assert(popen.new({ arg[-1], arg[0], 'serve', dir },
        { stdin = popen.opts.PIPE, stdout = popen.opts.PIPE }))
    local sok, serr = pcall(function()
        local line = server:read({ timeout = 30 })
        local endpoint, flow_endpoint = (line or ''):match('^(tcp://%S+) (tcp://%S+)')
        if endpoint == nil then
            error('the broker did not start: see ' .. fio.pathjoin(dir, 'broker.log'), 0)
        end
        local c = assert(client.new({ connect = endpoint, timeout = 10, retries = 0 }))
        local cok, cerr = pcall(scenarios, c, flow_endpoint)
        c:close()
        if not cok then
            error(cerr, 0)
        end
    end)
    server:shutdown({ stdin = true })
    local status = server:wait({ timeout = 10 })
    if status == nil or status.state ~= popen.state.EXITED then
        server:kill()
        server:wait({ timeout = 10 })
    end
    server:close()
    if not sok then
        error(serr, 0)
    end
end)
fio.rmtree(base)
zmq.default_context():term(0)
if not ok then
    print('flow bench: ' .. tostring(err))
    os.exit(1)
end
os.exit(0)
