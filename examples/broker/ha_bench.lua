-- The bench of stage 3: the cost of the quorum. The same publishes against
-- one instance of stage 1 (asynchronous spaces, no replica) and against a
-- replicaset of three of config-ha.yaml's kind (synchronous spaces, a
-- quorum of 2, election). From broker/ of the checkout, after
-- `tt package build` there (README.md):
--
--   tt run ../examples/broker/ha_bench.lua [DIR [SECONDS]]
--
-- It makes a directory of its own, a new one with a unique name under DIR
-- (an existing directory, relative or not), or a temporary directory of
-- $TMPDIR without DIR, and removes that one alone at the end. Each
-- instance runs in a process of its own (`tarantool --name --config`),
-- with its data in a subdirectory of that one; wal.mode is `write` in
-- both. The clients share this one process, as in bench.lua, and speak
-- CURVE as a principal of every right (stage 4), with keys made for the
-- run; the bench puts the principal on the leader over iproto.
local clock = require('clock')
local fiber = require('fiber')
local fio = require('fio')
local json = require('json')
local net_box = require('net.box')
local popen = require('popen')
local yaml = require('yaml')

-- The project whose .rocks/ this process loads zmq and zmq_broker from:
-- broker/ of the checkout, as README.md runs it.
---@diagnostic disable-next-line: undefined-field, need-check-nil
local root = package.searchroot()

local zmq = require('zmq')
local client = require('zmq_broker.client')

local duration = tonumber(arg[2]) or 2
local PAYLOAD = string.rep('x', 100)
-- How long a scenario may take beyond its duration before the bench fails.
local GRACE = 30
-- How long a setup may take to elect a leader and serve.
local START_TIMEOUT = 60

-- The directory of this run, made here and so removed at the end.
local base
if arg[1] ~= nil then
    assert(fio.path.is_dir(arg[1]), 'bench: DIR must be an existing directory')
    base = fio.pathjoin(arg[1], ('broker-ha-bench-%s'):format(
        require('digest').urandom(6):hex()))
    assert(fio.mkdir(base), 'bench: cannot make ' .. base)
else
    base = assert(fio.tempdir())
end
-- Absolute: the instances change their directory to their work_dir.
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

---Free tcp ports of 127.0.0.1, from 20000 to 28999.
---@param n integer
---@return integer[]
local function free_ports(n)
    local ctx = zmq.context()
    local port = 20000 + (require('digest').urandom(2):byte(1) * 256) % 9000
    local ports = {}
    while #ports < n do
        port = 20000 + (port - 20000 + 1) % 9000
        local s = ctx:socket('pull', { bind = 'tcp://127.0.0.1:' .. port, linger = 0 })
        if s ~= nil then
            s:close(0)
            ports[#ports + 1] = port
        end
    end
    ctx:term(0)
    return ports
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
                total = total + n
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

---End to end, as in bench.lua: a producer publishes its send time, one
---message at a time; a consumer polls FETCH back to back.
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

---The config of a setup: `names` instances, with the role
---roles.zmq-broker-ha and its box options when `ha`.
---@param dir string
---@param names string[]
---@param ha boolean
---@param endpoints string[]
---@param iproto integer[]
---@param server_secret string the broker's CURVE secret key
---@return table
local function make_config(dir, names, ha, endpoints, iproto, server_secret)
    local instances = {}
    for i, name in ipairs(names) do
        instances[name] = {
            process = { work_dir = fio.pathjoin(dir, name) },
            iproto = { listen = { { uri = '127.0.0.1:' .. iproto[i] } } },
            roles_cfg = { ['zmq.role'] = {
                context = { name = 'broker' },
                on_change = ha and 'zmq_broker.ha.on_change' or nil,
                sockets = { broker = {
                    type = 'router', bind = endpoints[i], when = ha and 'rw' or nil,
                    options = { curve_server = true, curve_secretkey = server_secret },
                } },
            } },
        }
    end
    local cfg = {
        credentials = { users = {
            replicator = { password = 'bench', roles = { 'replication' } },
            -- The bench puts its principal on the leader as this user.
            bench = { password = 'bench', roles = { 'super' } },
        } },
        iproto = { advertise = { peer = { login = 'replicator' } } },
        database = { use_mvcc_engine = true },
        memtx = { memory = 1024 * 1024 * 1024 },
        wal = { mode = 'write' },
        log = { to = 'file' },
        -- Its unix socket under a long DIR would pass the limit of a path.
        console = { enabled = false },
        roles = { 'roles.zmq-broker', 'roles.zmq-broker-queue', 'zmq.role' },
        roles_cfg = {
            ['roles.zmq-broker'] = { context = 'broker', sockets = { 'broker' }, workers = 256 },
            ['roles.zmq-broker-queue'] = {},
        },
        groups = { g = { replicasets = { r = { instances = instances } } } },
    }
    if ha then
        cfg.roles = { 'roles.zmq-broker', 'roles.zmq-broker-queue', 'roles.zmq-broker-ha',
            'zmq.role' }
        cfg.database.txn_synchro_timeout = 31536000
        cfg.compat = { replication_synchro_timeout = 'new' }
        cfg.replication = { failover = 'election', election_mode = 'candidate',
            election_fencing_mode = 'strict', synchro_quorum = 2 }
    end
    return cfg
end

---Start the instances of a setup, run every scenario against it, stop them.
---@param setup string
---@param names string[]
---@param ha boolean
local function bench(setup, names, ha)
    local dir = fio.pathjoin(base, setup)
    assert(fio.mkdir(dir))
    local ports = free_ports(2 * #names)
    local endpoints, iproto = {}, {}
    for i = 1, #names do
        endpoints[i] = 'tcp://127.0.0.1:' .. ports[i]
        iproto[i] = ports[#names + i]
        assert(fio.mkdir(fio.pathjoin(dir, names[i])))
    end
    local config = fio.pathjoin(dir, 'config.yaml')
    local f = assert(fio.open(config, { 'O_WRONLY', 'O_CREAT' }, tonumber('644', 8)))
    local server_public, server_secret = zmq.curve_keypair()
    local client_public, client_secret = zmq.curve_keypair()
    f:write(yaml.encode(make_config(dir, names, ha, endpoints, iproto, server_secret)))
    f:close()
    -- zmq and zmq_broker of .rocks/ of `root`: the instances run in their
    -- own work_dir.
    local env = {
        PATH = os.getenv('PATH') or '/usr/bin:/bin',
        HOME = os.getenv('HOME'),
        LUA_PATH = ('%s/.rocks/share/tarantool/?.lua;%s/.rocks/share/tarantool/?/init.lua;;')
            :format(root, root),
        -- lib.dylib on macOS.
        LUA_CPATH = ('%s/.rocks/lib/tarantool/?.so;%s/.rocks/lib/tarantool/?.dylib;;')
            :format(root, root),
    }
    local processes = {}
    -- The stderr of each instance, a file of its own in `dir`: what it
    -- writes before its log is set up, a module it fails to load say,
    -- which a failure of the run shows.
    local stderrs = {}
    local ok, err = pcall(function()
        for _, name in ipairs(names) do
            local stderr = fio.pathjoin(dir, name .. '.stderr')
            stderrs[#stderrs + 1] = stderr
            -- stdin is /dev/null: an instance of --config with no script
            -- would read a console from it.
            processes[#processes + 1] = assert(popen.new(
                { '/bin/sh', '-c', 'exec "$1" --name "$2" --config "$3" 2>"$4"', 'sh',
                    arg[-1], name, config, stderr },
                { stdin = popen.opts.DEVNULL, stdout = popen.opts.DEVNULL, env = env }))
        end
        -- The principal of the clients, every right, put on the leader
        -- once it is writable.
        local deadline = clock.monotonic() + START_TIMEOUT
        local put = false
        while not put do
            for i = 1, #names do
                local conn = net_box.connect(('bench:bench@127.0.0.1:%d'):format(iproto[i]),
                    { connect_timeout = 0.5 })
                local done = pcall(function()
                    assert(conn:eval('return not box.info.ro and box.space.broker_principals ~= nil'))
                    conn:eval([[require('zmq_broker.authz').put('bench', ..., { produce = true,
                        consume = true, groups = true })]], { client_public })
                end)
                conn:close()
                if done then
                    put = true
                    break
                end
            end
            if not put then
                if clock.monotonic() > deadline then
                    error(('bench: %s has no writable leader; logs in %s'):format(setup, dir), 0)
                end
                fiber.sleep(0.1)
            end
        end
        local keys = { server_key = server_public, public_key = client_public,
            secret_key = client_secret }
        local c = assert(client.new({ connect = endpoints, timeout = 10, retries = 0,
            options = { immediate = true }, server_key = keys.server_key,
            public_key = keys.public_key, secret_key = keys.secret_key }))
        -- Serving: a FETCH answered (the leader is elected, its schema
        -- made, its listener open).
        local probe = assert(client.new({ connect = endpoints, timeout = 0.5, retries = 0,
            options = { immediate = true }, server_key = keys.server_key,
            public_key = keys.public_key, secret_key = keys.secret_key }))
        while probe:fetch('probe', 0, 0, 1) == nil do
            if clock.monotonic() > deadline then
                error(('bench: %s does not serve; logs in %s'):format(setup, dir), 0)
            end
            fiber.sleep(0.1)
        end
        probe:close()
        print(('%s: %d instance(s)%s'):format(setup, #names,
            ha and ', synchronous, quorum 2' or ', asynchronous'))

        ---@param name string
        ---@param fn fun(): number, number, number[]
        local function scenario(name, fn)
            local n, elapsed, samples = fn()
            print(('  %-40s %9.0f msg/s  p50 %7.0f us  p99 %7.0f us'):format(name,
                n / elapsed, percentile(samples, 0.5), percentile(samples, 0.99)))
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
            return run(1, function(_, until_, samples)
                local n = 0
                while clock.monotonic() < until_ do
                    local t0 = clock.monotonic()
                    must(c:publish_batch('batch', 0, 'batch', n, payloads))
                    samples[#samples + 1] = clock.monotonic() - t0
                    n = n + BATCH
                end
                return n
            end)
        end)
        scenario('end to end, 1 producer, 1 consumer', function()
            return end_to_end(c)
        end)
        c:close()
    end)
    for _, p in ipairs(processes) do
        p:signal(popen.signal.SIGTERM)
    end
    for _, p in ipairs(processes) do
        p:wait({ timeout = 10 })
        p:kill()
        p:close()
    end
    if not ok then
        err = tostring(err)
        -- The last 4 KiB of each stderr.
        for i, stderr in ipairs(stderrs) do
            local text = ''
            local file = fio.open(stderr, { 'O_RDONLY' })
            if file then
                local size = file:stat().size
                file:seek(math.max(0, size - 4096), 'SEEK_SET')
                text = file:read(4096) or ''
                file:close()
            end
            if text ~= '' then
                err = ('%s\n%s, stderr:\n%s'):format(err, names[i], text)
            end
        end
        error(err, 0)
    end
end

print(('broker HA bench: %s s per scenario, %d B payloads, wal.mode write, %s'):format(
    duration, #PAYLOAD, _TARANTOOL))
local ok, err = pcall(function()
    bench('single', { 'single' }, false)
    bench('quorum', { 'a', 'b', 'c' }, true)
end)
fio.rmtree(base)
zmq.default_context():term(0)
if not ok then
    error(err, 0)
end
os.exit(0)
