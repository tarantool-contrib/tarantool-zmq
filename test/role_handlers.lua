-- Handlers and hooks that test/role_test.lua names in the config of
-- zmq.role ('test.role_handlers.<function>'); loaded in the instances.
local M = {}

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
