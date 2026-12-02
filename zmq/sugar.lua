-- The methods of sockets on top of send and recv: values through a codec
-- (zmq/codec.lua), the messages() iterator and serve() (zmq/serve.lua),
-- and the zmq.rpc and zmq.credit modules (zmq/rpc.lua, zmq/credit.lua).
-- zmq/init.lua installs them with its last lines; nothing else of it
-- depends on this file.
--
-- None of this touches the fast path: send() and recv() stay what they
-- are; the codec of a socket is looked up only by the methods here.

local codec = require('zmq.codec')
local serve = require('zmq.serve')

local M = {}

-- The method tables of zmq.Socket that install() was given: more than one
-- if zmq/init.lua is loaded again (package.loaded.zmq = nil), and the
-- sockets of the first one are still in use.
local socket_classes = setmetatable({}, { __mode = 'k' })

---@param level integer
---@param fmt string
---@param ... any
---@return never
local function usage_error(level, fmt, ...)
    error(fmt:format(...), level + 1)
end

---Raise unless `self` is a socket object.
---@param self any
---@param usage string
local function check_socket(self, usage)
    local mt = getmetatable(self)
    if type(mt) ~= 'table' or not socket_classes[rawget(mt, '__index')] then
        usage_error(3, 'Usage: %s', usage)
    end
end

-- The class annotation makes the methods below the methods of zmq.Socket
-- for EmmyLua (a class declared again is the same class, as in
-- zmq/init.lua and zmq/types.lua): their docs and signatures are these
-- and nowhere else.
---@class (partial) zmq.Socket
local methods = {}

local SEND_VALUE_USAGE = 'socket:send_value(value[, timeout | {timeout = , more = }])'

---Send a value as one frame, encoded by the codec of the socket (msgpack
---unless the `codec` option of ctx:socket() says otherwise). Raises if the
---codec cannot encode it; otherwise as socket:send().
---@param value any
---@param opts? number|zmq.SendOpts a timeout in seconds, or options
---@return true|nil ok
---@return zmq.Error? err
function methods:send_value(value, opts)
    check_socket(self, SEND_VALUE_USAGE)
    return self:send(codec.of(self).encode(value), opts)
end

local RECV_VALUE_USAGE = 'socket:recv_value([timeout | {timeout = , meta = }])'

---Receive one frame and decode it with the codec of the socket. Fails, as
---socket:recv(), with a ZMQError, or with a ZMQCodecError when the frame
---is not a value of the codec (the frame is consumed then). A nil of
---msgpack or json is box.NULL.
---@param opts? number|zmq.RecvOpts a timeout in seconds, or options
---@return any value
---@return zmq.Error|zmq.CodecError|table<string, string>|nil err_or_meta
function methods:recv_value(opts)
    check_socket(self, RECV_VALUE_USAGE)
    local data, err = self:recv(opts)
    if data == nil then
        return nil, err
    end
    local value, derr = codec.decode(codec.of(self), data)
    if derr ~= nil then
        return nil, derr
    end
    if err ~= nil then
        return value, err -- the metadata
    end
    return value
end

local SEND_VALUES_USAGE = 'socket:send_values(values[, timeout])'

---Send the values of an array as the frames of one message, each encoded
---by the codec of the socket. A nil inside the array is box.NULL.
---@param values any[]
---@param timeout? number seconds for each frame to wait
---@return true|nil ok
---@return zmq.Error? err
function methods:send_values(values, timeout)
    check_socket(self, SEND_VALUES_USAGE)
    if type(values) ~= 'table' or #values == 0 then
        usage_error(2, 'Usage: %s: values must be a non-empty array', SEND_VALUES_USAGE)
    end
    local encode = codec.of(self).encode
    local parts = {}
    for i = 1, #values do
        parts[i] = encode(values[i])
    end
    return self:send_multipart(parts, timeout)
end

local RECV_VALUES_USAGE = 'socket:recv_values([timeout | {timeout = , meta = }])'

---Receive every frame of one message, each decoded by the codec of the
---socket: the array of values. Fails as socket:recv_value().
---@param opts? number|zmq.RecvOpts
---@return any[]|nil values
---@return zmq.Error|zmq.CodecError|table<string, string>|nil err_or_meta
function methods:recv_values(opts)
    check_socket(self, RECV_VALUES_USAGE)
    local parts, err = self:recv_multipart(opts)
    if parts == nil then
        return nil, err
    end
    local c = codec.of(self)
    for i = 1, #parts do
        local value, derr = codec.decode(c, parts[i])
        if derr ~= nil then
            return nil, derr
        end
        if value == nil then
            value = box.NULL -- no hole in the array
        end
        parts[i] = value
    end
    if err ~= nil then
        return parts, err -- the metadata
    end
    return parts
end

local MESSAGES_USAGE = 'socket:messages([{timeout = , multipart = , decode = }])'

---An iterator of the messages of the socket:
---`for data in sock:messages() do ... end`. With `multipart`, each message
---is the array of its frames; with `decode`, values of the codec of the
---socket (a nil value is box.NULL). `timeout` bounds the wait for each
---message.
---
---The iteration ends when the socket is closed (or closed while waiting),
---its context terminates (ETERM), the fiber is cancelled (ECANCELED) or
---the timeout passes; any other failure raises, a frame the codec cannot
---decode among them (a ZMQCodecError).
---@param opts? zmq.MessagesOpts
---@return fun(): any
function methods:messages(opts)
    check_socket(self, MESSAGES_USAGE)
    return serve.messages(self, opts, MESSAGES_USAGE)
end

local SERVE_USAGE = 'socket:serve(handler[, {workers = , decode = , multipart = , on_error = }])'

---Receive the messages of the socket in fibers of their own and pass each
---to `handler`, until server:stop() or the socket is closed. A rep, router,
---pull, sub or dealer socket. See zmq/serve.lua and README.md for what the
---handler gets and returns by socket type, and for handler errors.
---@param handler fun(msg: any, envelope?: string[]): any
---@param opts? zmq.ServeOpts
---@return zmq.Server
function methods:serve(handler, opts)
    check_socket(self, SERVE_USAGE)
    return serve.serve(self, handler, opts, SERVE_USAGE)
end

local SOCKET_USAGE = 'context:socket(type[, options])'

---Install the methods on the socket class of zmq/init.lua, the `codec`
---option on context:socket(), and the `rpc` and `credit` modules on `zmq`.
---@generic T: table
---@param zmq T the module table of zmq/init.lua
---@param Socket table the method table of sockets
---@param Context table the method table of contexts
---@return T & {rpc: zmq.rpc, credit: zmq.credit} zmq
function M.install(zmq, Socket, Context)
    socket_classes[Socket] = true
    for name, fn in pairs(methods) do
        Socket[name] = fn
    end

    -- The `codec` option is not one of libzmq: take it off the options
    -- before context:socket() sees them. Without it, the call is the same
    -- tail call as before.
    local socket = Context.socket
    ---@param self zmq.Context
    ---@param stype zmq.SocketType
    ---@param opts? zmq.SocketOpts
    ---@return zmq.Socket|nil socket
    ---@return zmq.Error? err
    function Context.socket(self, stype, opts)
        if type(opts) ~= 'table' or opts.codec == nil then
            return socket(self, stype, opts)
        end
        local c = codec.resolve(opts.codec)
        if c == nil then
            usage_error(2, "Usage: %s: codec must be 'msgpack', 'json' or " ..
                '{encode = function, decode = function}', SOCKET_USAGE)
        end
        local rest = {}
        for k, v in pairs(opts) do
            if k ~= 'codec' then
                rest[k] = v
            end
        end
        local sock, err = socket(self, stype, rest)
        if sock ~= nil then
            codec.set(sock, c)
        end
        return sock, err
    end

    zmq.rpc = require('zmq.rpc')
    zmq.credit = require('zmq.credit')
    return zmq
end

return M
