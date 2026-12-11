-- Real Skynet cluster peer used by the skynetcluster interoperability tests.
local skynet = require "skynet"
require "skynet.manager"
local cluster = require "skynet.cluster"

skynet.start(function()
    skynet.register(".meshion_interop")
    cluster.register("meshion_interop")
    skynet.dispatch("lua", function(_, _, command, ...)
        if command == "echo" then
            skynet.retpack(...)
        elseif command == "fail" then
            error("native failure")
        elseif command == "push" then
            cluster.send("go", "interop_echo", "push", ...)
        else
            error("unknown command " .. tostring(command))
        end
    end)
    cluster.reload({ go = skynet.getenv("interop_go"), native = "127.0.0.1:" .. skynet.getenv("interop_port") })
    cluster.open("native")
    local ready = assert(io.open(skynet.getenv("interop_ready"), "w"))
    ready:write("ready")
    ready:close()

    skynet.fork(function()
        local ok, err = pcall(function()
            local a, b, c = cluster.call("go", "interop_echo", "echo", "native", 42, true)
            assert(a == "native" and b == 42 and c == true)
            assert(cluster.call("go", "@interop_echo", "echo", "registered") == "registered")
            local handle = cluster.query("go", "interop_echo")
            assert(cluster.call("go", handle, "echo", "by-handle") == "by-handle")
            local big = string.rep("n", 100000)
            assert(cluster.call("go", "interop_echo", "echo", big) == big)
            local obj = { "array", 99, enabled = true, [false] = "bool-key" }
            local echoed = cluster.call("go", "interop_echo", "echo", obj)
            assert(echoed[1] == "array" and echoed[2] == 99 and echoed.enabled and echoed[false] == "bool-key")
            local longkey = string.rep("key", 20)
            local hash = { name = "hello", id = 42, [longkey] = "long-key-value" }
            local hashback = cluster.call("go", "interop_echo", "echo", hash)
            assert(hashback.name == "hello" and hashback.id == 42 and hashback[longkey] == "long-key-value")
            local numeric = { [false] = "boolean", [-100] = "integer" }
            local numericback = cluster.call("go", "interop_echo", "echo", numeric)
            assert(numericback[false] == "boolean" and numericback[-100] == "integer")
            local nested = {}
            for i = 1, 32 do nested = { nested } end
            local nestedback = cluster.call("go", "interop_echo", "echo", nested)
            for i = 1, 32 do nestedback = nestedback[1] end
            assert(type(nestedback) == "table" and next(nestedback) == nil)
            local success, text = pcall(cluster.call, "go", "interop_echo", "fail")
            assert(not success) -- Skynet 的本地 Call 可能将远程错误归为 "call failed"
            cluster.send("go", "interop_echo", "push", "native-push")
            cluster.send("go", "interop_echo", "push", big)
        end)
        cluster.send("go", "interop_echo", "done", ok, tostring(err))
    end)
end)
