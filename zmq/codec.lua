-- Codecs: how sock:send_value() and the like turn Lua values into frames
-- and back. A codec is chosen per socket with the `codec` option of
-- ctx:socket() (see zmq/sugar.lua); the default is msgpack.
--
-- Encoding a value the codec cannot encode (a function, ...) raises: it is
-- the caller's value. Decoding a frame that is not a value of the codec
-- (it comes from a peer) fails with nil and a box.error of type
-- ZMQCodecError.

local msgpack = require('msgpack')
local json = require('json')

---@alias zmq.CodecName "msgpack"|"json"

---A codec given by its functions: `encode` returns the frame of a value
---(a string) and raises if it cannot; `decode` returns the value of a frame
---and raises if it cannot.
---@class zmq.CodecFunctions
---@field encode fun(value: any): string
---@field decode fun(data: string): any

---@alias zmq.CodecSpec zmq.CodecName|zmq.CodecFunctions

---The `codec` of the options of context:socket().
---@class zmq.SocketOpts
---@field codec? zmq.CodecSpec "msgpack" (the default), "json" or `{encode = fn, decode = fn}`: the codec of send_value(), recv_value(), messages({decode = true}) and serve({decode = true})

---A failure to decode a frame: a box.error of type "ZMQCodecError".
---@class zmq.CodecError
---@field type "ZMQCodecError"
---@field message string "<codec> decode: <reason>"
---@field codec string the name of the codec: "msgpack", "json" or "custom"

---@class zmq.Codec
---@field name string "msgpack", "json" or "custom"
---@field encode fun(value: any): string
---@field decode fun(data: string): any

local M = {}

-- A serializer of its own: what a value becomes does not depend on
-- msgpack.cfg of the application (a box.error stays a box.error, as the
-- MP_ERROR extension). zmq/rpc.lua uses it too.
local mp = msgpack.new()
-- decode_save_metatables: arrays and maps decode with __serialize 'seq'
-- and 'map', which zmq/rpc.lua checks.
mp.cfg({ encode_error_as_ext = true, decode_save_metatables = true })

---mp.decode() reads one value off the front of the data; a frame is one
---value and nothing else.
---@param data string
---@return any
local function msgpack_decode(data)
    local value, pos = mp.decode(data)
    if pos ~= #data + 1 then
        error(('%d bytes after the value'):format(#data + 1 - pos), 0)
    end
    return value
end

---@type zmq.Codec
M.msgpack = { name = 'msgpack', encode = mp.encode, decode = msgpack_decode }
---@type zmq.Codec
M.json = { name = 'json', encode = json.encode, decode = json.decode }

---The codec of a `codec` option; nil if `spec` is not one.
---@param spec any
---@return zmq.Codec?
function M.resolve(spec)
    if type(spec) == 'string' then
        if spec == 'msgpack' or spec == 'json' then
            return M[spec]
        end
        return nil
    end
    if type(spec) ~= 'table' then
        return nil
    end
    local encode, decode = spec.encode, spec.decode
    if type(encode) ~= 'function' or type(decode) ~= 'function' then
        return nil
    end
    ---@cast encode fun(value: any): any
    ---@cast decode fun(data: string): any
    return {
        name = 'custom',
        encode = function(value)
            local data = encode(value)
            if type(data) ~= 'string' then
                error(('zmq: the encode function of the codec returned %s, not a string')
                    :format(type(data)), 2)
            end
            return data
        end,
        decode = decode,
    }
end

-- The codecs of the sockets that have one other than msgpack. Weak keys: a
-- socket object is not kept alive by its codec.
local by_socket = setmetatable({}, { __mode = 'k' })

---The codec of a socket.
---@param sock zmq.Socket
---@return zmq.Codec
function M.of(sock)
    return by_socket[sock] or M.msgpack
end

---@param sock zmq.Socket
---@param codec zmq.Codec
function M.set(sock, codec)
    by_socket[sock] = codec ~= M.msgpack and codec or nil
end

---The value of frame `data`, or nil and a ZMQCodecError.
---@param codec zmq.Codec
---@param data string
---@return any value
---@return zmq.CodecError? err
function M.decode(codec, data)
    local ok, value = pcall(codec.decode, data)
    if ok then
        return value
    end
    return nil, box.error.new({
        type = 'ZMQCodecError',
        reason = ('%s decode: %s'):format(codec.name, tostring(value)),
        codec = codec.name,
    }) --[[@as zmq.CodecError]]
end

return M
