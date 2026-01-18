# Redis Iresty Wrapper

**redis_iresty** 是一个基于 OpenResty `lua-resty-redis` 的高可用 Redis 客户端封装库。

它解决了原生库在复杂业务场景下的一些痛点，提供了**开箱即用**的连接池管理、哨兵支持和自动重试机制。

## ✨ 核心特性

* **🛡 哨兵(Sentinel)支持**：自动从 Sentinel 获取 Master 地址，支持故障转移。
* **🔄 自动重试机制**：命令执行失败自动重试，内置指数退避策略 (Backoff)。
* **🔌 连接池托管**：自动管理 `set_keepalive`，防止连接泄漏。
* **🧩 零依赖**：除 `lua-resty-redis` 外无其他外部依赖，配置完全解耦。
* **⚡️ 高性能**：针对 OpenResty 环境优化。

## 📦 安装

1.  确保您的环境已安装 OpenResty。
2.  将 `redis_iresty.lua` 文件复制到您的 OpenResty Lua 库目录中（例如 `lualib/`）。

## 🚀 最佳实践 (推荐)

为了保持业务代码简洁，**强烈建议**在您的项目中创建一个公共模块（例如 `common/redis.lua`）来统一管理配置。

### 1. 创建项目级封装文件

在您的项目中新建 `common/redis.lua`：

```lua
-- 文件路径: common/redis.lua
local redis_iresty = require "redis_iresty"
-- 您可以引入自己的配置模块，例如: local config = require "config"

-- 定义项目统一配置
local REDIS_OPTS = {
    -- 示例：单机模式
    host = "127.0.0.1", 
    port = 6379,
    password = "your_password",
    
    -- 示例：哨兵模式 (如果配置了哨兵，会优先使用)
    -- sentinel_name = "mymaster",
    -- sentinels = {
    --     { host = "192.168.1.10", port = 26379 },
    --     { host = "192.168.1.11", port = 26379 }
    -- },

    db_index = 0,
    timeout = 1000,      -- 连接/读写超时 (ms)
    pool_size = 100,     -- 连接池大小
    command_retries = 2, -- 失败重试次数
}

local _M = {}

-- 封装 new 方法，自动注入配置
function _M.new()
    return redis_iresty:new(REDIS_OPTS)
end

return _M
