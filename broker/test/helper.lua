-- luatest requires this module before any test, and forks the instances
-- of luatest.server and luatest.cluster, which inherit its stdin. An
-- instance started with --config and no script then reads its stdin in the
-- tx thread: a stdin that is open and silent (a pipe of the caller of
-- `tt test`) blocks it for good before it is ready (#34). So the stdin of
-- the test process, and of every instance it starts, is /dev/null, as in
-- test/helper.lua of the root of the checkout.
do
    local ffi = require('ffi')
    pcall(ffi.cdef, 'int open(const char *pathname, int flags, ...);')
    pcall(ffi.cdef, 'int dup2(int oldfd, int newfd);')
    pcall(ffi.cdef, 'int close(int fd);')
    local C = rawget(ffi, 'C') --[[@as any]]
    local fd = C.open('/dev/null', 0) -- O_RDONLY
    if fd >= 0 then
        C.dup2(fd, 0)
        C.close(fd)
    end
end

return {}
