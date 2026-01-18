--[[
Copyright (C) Feng Jiang (15176921657@163.com)

redis_iresty: A robust Redis wrapper for OpenResty
Version: 0.0.5
Description: Features connection pooling, automatic retries, and Sentinel support.

Refactored for public use (removed internal dependencies).
]]

local redis_c = require "resty.redis"

-- Try to load table.new for better performance
local ok, new_tab = pcall(require, "table.new")
if not ok or type(new_tab) ~= "function" then
    new_tab = function (narr, nrec) return {} end
end

local _M = new_tab(0, 155)
_M._VERSION = '0.0.5'

local commands = {
    "append",            "auth",              "bgrewriteaof",
    "bgsave",            "bitcount",          "bitop",
    "blpop",             "brpop",
    "brpoplpush",        "client",            "config",
    "dbsize",
    "debug",             "decr",              "decrby",
    "del",               "discard",           "dump",
    "echo",
    "eval",              "exec",              "exists",
    "expire",            "expireat",          "flushall",
    "flushdb",           "get",               "getbit",
    "getrange",          "getset",            "hdel",
    "hexists",           "hget",              "hgetall",
    "hincrby",           "hincrbyfloat",      "hkeys",
    "hlen",
    "hmget",              "hmset",      "hscan",
    "hset",
    "hsetnx",            "hvals",             "incr",
    "incrby",            "incrbyfloat",       "info",
    "keys",
    "lastsave",          "lindex",            "linsert",
    "llen",              "lpop",              "lpush",
    "lpushx",            "lrange",            "lrem",
    "lset",              "ltrim",             "mget",
    "migrate",
    "monitor",           "move",              "mset",
    "msetnx",            "multi",             "object",
    "persist",           "pexpire",           "pexpireat",
    "ping",              "psetex",            "psubscribe",
    "pttl",
    "publish",      --[[ "punsubscribe", ]]   "pubsub",
    "quit",
    "randomkey",         "rename",            "renamenx",
    "restore",
    "rpop",              "rpoplpush",         "rpush",
    "rpushx",            "sadd",              "save",
    "scan",              "scard",             "script",
    "sdiff",             "sdiffstore",
    "select",            "set",               "setbit",
    "setex",             "setnx",             "setrange",
    "shutdown",          "sinter",            "sinterstore",
    "sismember",         "slaveof",           "slowlog",
    "smembers",          "smove",             "sort",
    "spop",              "srandmember",       "srem",
    "sscan",
    "strlen",       --[[ "subscribe",  ]]     "sunion",
    "sunionstore",       "sync",              "time",
    "ttl",
    "type",         --[[ "unsubscribe", ]]    "unwatch",
    "watch",             "zadd",              "zcard",
    "zcount",            "zincrby",           "zinterstore",
    "zrange",            "zrangebyscore",     "zrank",
    "zrem",              "zremrangebyrank",   "zremrangebyscore",
    "zrevrange",         "zrevrangebyscore",  "zrevrank",
    "zscan",
    "zscore",            "zunionstore",       "evalsha"
}

local mt = { __index = _M }

local function is_redis_null( res )
    if type(res) == "table" then
        for k,v in pairs(res) do
            if v ~= ngx.null then
                return false
            end
        end
        return true
    elseif res == ngx.null then
        return true
    elseif res == nil then
        return true
    end
    return false
end

-- Internal: Handle connection logic (Sentinel, List, or Single)
function _M.connect_mod(self, redis)
    redis:set_timeout(self.timeout)

    -- Mode 1: Sentinel
    if self.sentinel_name and self.sentinels then
        local sentinel_client = redis_c:new()
        if not sentinel_client then
            return nil, "failed to create sentinel client"
        end
        sentinel_client:set_timeout(self.timeout)

        for _, sentinel in ipairs(self.sentinels) do
            local s_ok, s_err = sentinel_client:connect(sentinel.host, sentinel.port)
            if s_ok then
                local res, se = sentinel_client:sentinel("get-master-addr-by-name", self.sentinel_name)
                -- Put sentinel connection back to pool
                sentinel_client:set_keepalive(self.keepalive, self.pool_size)
                
                if res and res[1] and res[2] then
                    local ok, err = redis:connect(res[1], res[2])
                    if ok then return ok end
                    ngx.log(ngx.WARN, "connect master via sentinel failed: ", err)
                else
                    ngx.log(ngx.WARN, "sentinel get-master-addr failed: ", se)
                end
            else
                ngx.log(ngx.WARN, "connect sentinel failed: ", s_err)
            end
        end
        return nil, "failed to connect to master via sentinels"
    end

    -- Mode 2: Host List (Simple Failover)
    if self.hosts and #self.hosts > 0 then
        for _, host in ipairs(self.hosts) do
            local ok, err = redis:connect(host.host, host.port)
            if ok then return ok end
            ngx.log(ngx.DEBUG, "connect redis host failed: ", host.host, ":", host.port, " err:", err)
        end
        return nil, "all hosts in list failed"
    end

    -- Mode 3: Single Host
    local ok, err = redis:connect(self.host, self.port)
    if not ok then
        return nil, "connect specific host failed: " .. tostring(err)
    end
    return true
end

-- Internal: Handle keepalive
function _M.set_keepalive_mod(self, redis)
    return redis:set_keepalive(self.keepalive, self.pool_size)
end

-- Internal: Command execution wrapper with retries
local function do_command(self, cmd, ... )
    if self._reqs then
        table.insert(self._reqs, {cmd, ...})
        return
    end

    local max_attempts = self.command_retries
    local backoff_ms = self.command_backoff_ms
    local function sleep_ms(ms) if ms and ms > 0 then ngx.sleep(ms / 1000) end end

    local last_err
    for attempt = 1, max_attempts do
        local redis, err = redis_c:new()
        if not redis then
            last_err = err
            goto CONTINUE_LOOP
        end

        local ok, cerr = self:connect_mod(redis)
        if not ok then
            last_err = cerr
            pcall(redis.close, redis)
            goto CONTINUE_LOOP
        end

        local count, _ = redis:get_reused_times()
        
        -- Auth
        if (self.password and self.password ~= "") and (count == 0) then
            local auth_ok, auth_err = redis:auth(self.password)
            if not auth_ok then
                last_err = "auth failed: " .. tostring(auth_err)
                pcall(redis.close, redis)
                goto CONTINUE_LOOP
            end
        end

        -- Select DB
        if self.db_index and self.db_index > 0 then
            local sel_ok, sel_err = redis:select(self.db_index)
            if not sel_ok then
                last_err = "select db failed: " .. tostring(sel_err)
                pcall(redis.close, redis)
                goto CONTINUE_LOOP
            end
        end

        -- Execute Command
        local fun = redis[cmd]
        local result, ferr = fun(redis, ...)
        
        if ferr then
            last_err = ferr
            pcall(redis.close, redis)
        else
            -- Success
            self:set_keepalive_mod(redis)
            if is_redis_null(result) then result = nil end
            return result, nil
        end

        ::CONTINUE_LOOP::
        -- Retry Logic
        if attempt < max_attempts then
            local sleep_time = backoff_ms * (2 ^ (attempt - 1))
            if sleep_time > 0 then 
                ngx.log(ngx.WARN, "redis retry: ", cmd, ", attempt: ", attempt, ", err: ", last_err)
                sleep_ms(sleep_time) 
            end
        end
    end

    return nil, last_err
end

-- Register commands
for i = 1, #commands do
    local cmd = commands[i]
    _M[cmd] = function (self, ...)
        return do_command(self, cmd, ...)
    end
end

function _M.new(self, opts)
    opts = opts or {}
    
    local config = {
        host = opts.host or "127.0.0.1",
        port = opts.port or 6379,
        hosts = opts.hosts, -- Optional: {{host="x", port=y}, ...}
        password = opts.password,
        db_index = opts.db_index or 0,
        
        sentinel_name = opts.sentinel_name,
        sentinels = opts.sentinels, -- Optional: {{host="x", port=y}, ...}

        timeout = opts.timeout or 1000,
        keepalive = opts.keepalive or 60000,
        pool_size = opts.pool_size or 100,
        
        command_retries = opts.command_retries or 1,
        command_backoff_ms = opts.command_backoff_ms or 50, -- Default retry backoff 50ms
        
        _reqs = nil
    }
    return setmetatable(config, mt)
end

return _M
