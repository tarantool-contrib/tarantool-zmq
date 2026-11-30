-- Named contexts in one Lua state: what the states of the process share.
-- test/threads_test.lua runs them across threads.
local t = require('luatest')

local helper = require('test.helper')
local zmq = helper.zmq

local g = t.group('shared')

local seq = 0

---A context name of its own for each test.
---@return string
local function unique_name()
    seq = seq + 1
    return ('test-shared-%d'):format(seq)
end

local info = helper.ctx_info

g.test_same_name_same_context = function()
    local name = unique_name()
    local a = zmq.context({ name = name })
    local b = zmq.context({ name = name })
    t.assert_is_not(a, b)
    t.assert_equals(a.name, name)
    t.assert_equals(info(a), { name = name, refs = 2, shut_down = false })
    t.assert_str_contains(tostring(a), name)
    -- One zmq context: inproc:// endpoints are shared.
    local ep = helper.inproc('shared')
    local pull = assert(a:socket('pull', { bind = ep }))
    local push = assert(b:socket('push', { connect = ep }))
    assert(push:send('hello', 1))
    t.assert_equals(pull:recv(1), 'hello')
    -- Term of one closes its sockets only.
    t.assert_equals(b:term(0), true)
    t.assert(push:is_closed())
    t.assert_not(pull:is_closed())
    t.assert_equals(info(a).refs, 1)
    local push2 = assert(a:socket('push', { connect = ep }))
    assert(push2:send('again', 1))
    t.assert_equals(pull:recv(1), 'again')
    t.assert_equals(a:term(0), true)
    -- The last reference is gone: the name opens a new context.
    local c = zmq.context({ name = name })
    t.assert_equals(info(c).refs, 1)
    local pull2 = assert(c:socket('pull', { bind = ep }))
    pull2:close()
    c:term(0)
end

g.test_anonymous_is_private = function()
    local a, b = zmq.context(), zmq.context()
    t.assert_equals(a.name, nil)
    t.assert_equals(info(a), { refs = 1, shut_down = false })
    local ep = helper.inproc('private')
    assert(a:socket('pull', { bind = ep }))
    local s = assert(b:socket('pull', { bind = ep }))
    s:close()
    a:term(0)
    b:term(0)
end

g.test_options_are_shared = function()
    local name = unique_name()
    local a = zmq.context({ name = name, max_sockets = 77, linger = 0.25 })
    local b = zmq.context({ name = name })
    t.assert_equals(b.opts.max_sockets, 77)
    -- The linger of new sockets is of the context too.
    local s = assert(b:socket('pair'))
    t.assert_equals(s.opts.linger, 0.25)
    b.opts.max_sockets = 99
    t.assert_equals(a.opts.max_sockets, 99)
    -- Given again, they are set again: the last one wins.
    local c = zmq.context({ name = name, max_sockets = 55, linger = 0 })
    t.assert_equals(a.opts.max_sockets, 55)
    t.assert_equals(assert(a:socket('pair')).opts.linger, 0)
    -- A failed option fails the open, and leaves the context as it was.
    t.assert_error_msg_contains("setting context option 'max_sockets'",
        zmq.context, { name = name, max_sockets = -5 })
    t.assert_equals(info(a).refs, 3)
    t.assert_error_msg_contains("setting context option 'max_sockets'",
        zmq.context, { name = unique_name(), max_sockets = -5 })
    t.assert_error_msg_contains('name must be a non-empty string',
        zmq.context, { name = '' })
    t.assert_error_msg_contains('name must be a non-empty string',
        zmq.context, { name = 1 })
    for _, ctx in ipairs({ a, b, c }) do
        ctx:term(0)
    end
end

g.test_shutdown_frees_the_name = function()
    local name = unique_name()
    local a = zmq.context({ name = name })
    local ep = helper.inproc('shutdown')
    local pull = assert(a:socket('pull', { bind = ep }))
    t.assert_equals(a:shutdown(), true)
    t.assert_equals(info(a).shut_down, true)
    local _, err = pull:recv(1)
    helper.assert_zmq_error(err, 'zmq_recv', helper.ETERM)
    -- Not the dying context: a new one.
    local b = zmq.context({ name = name })
    t.assert_equals(info(b), { name = name, refs = 1, shut_down = false })
    local pull2 = assert(b:socket('pull', { bind = ep }))
    pull2:close()
    a:term(0)
    b:term(0)
end

g.test_default_context_is_shared = function()
    local ctx = zmq.default_context()
    t.assert_equals(ctx.name, 'default')
    local other = zmq.context({ name = 'default' })
    t.assert_equals(info(ctx).refs, 2)
    local ep = helper.inproc('default')
    local pull = assert(zmq.socket('pull', { bind = ep }))
    local push = assert(other:socket('push', { connect = ep }))
    assert(push:send('x', 1))
    t.assert_equals(pull:recv(1), 'x')
    other:term(0)
    pull:close()
    -- Shut down (by any state): zmq.socket() gets a new default context.
    ctx:shutdown()
    local fresh = zmq.default_context()
    t.assert_is_not(fresh, ctx)
    t.assert_equals(info(fresh).shut_down, false)
    ctx:term(0)
end

g.test_gc_drops_the_reference = function()
    local name = unique_name()
    local keep = zmq.context({ name = name })
    do
        local tmp = zmq.context({ name = name })
        assert(tmp:socket('pair'))
    end
    t.assert_equals(info(keep).refs, 2)
    collectgarbage()
    collectgarbage()
    t.assert_equals(info(keep).refs, 1)
    keep:term(0)
end

-- Review of e1f02b8, finding 6: C compares names up to a NUL, so two Lua
-- names sharing what comes before it opened one context. Such names are
-- refused.
g.test_name_with_nul = function()
    local name = unique_name()
    local a = zmq.context({ name = name })
    t.assert_error_msg_contains('name must be a non-empty string without NUL',
        zmq.context, { name = name .. '\0other' })
    t.assert_error_msg_contains('name must be a non-empty string without NUL',
        zmq.context, { name = '\0' })
    t.assert_equals(info(a).refs, 1)
    a:term(0)
end
