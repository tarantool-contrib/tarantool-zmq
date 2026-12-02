-- Handlers and hooks that test/role_test.lua and test/role_zap_test.lua
-- name in the config of zmq.role ('test.role_handlers.<function>'); loaded
-- in the instances.
local M = {}

---The Z85 public keys the ZAP handlers admit: `first` by zap_first,
---`second` by zap_second.
---@type {first?: string, second?: string}
M.zap_keys = {}

---@param req zmq.ZapRequest
---@return boolean, string
function M.zap_first(req)
    if req.public_key ~= nil and req.public_key == M.zap_keys.first then
        return true, 'first'
    end
    return false, 'unknown key'
end

---@param req zmq.ZapRequest
---@return boolean, string
function M.zap_second(req)
    if req.public_key ~= nil and req.public_key == M.zap_keys.second then
        return true, 'second'
    end
    return false, 'unknown key'
end

---The mode changes the config hook saw: {old, new, socket open, box.info.ro}.
---@type table[]
M.changes = {}

---@param msg any
---@return any
function M.echo(msg)
    return msg
end

---@param msg any
---@return any
function M.tag(msg)
    return { tag = 'v2', msg = msg }
end

---@param msg any
---@return any
function M.fail(msg)
    error('failed on ' .. tostring(msg), 0)
end

---@param old string
---@param new string
function M.on_change(old, new)
    local role = require('zmq.role')
    M.changes[#M.changes + 1] = { 'cfg', old, new, role.socket('events') ~= nil,
        box.info.ro }
end

return M
