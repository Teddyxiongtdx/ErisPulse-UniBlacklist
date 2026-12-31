# ErisPulse-UnifiedBlacklist

ErisPulse 的云湖统一黑名单客户端模块。它连接
[云湖反非法活动联盟统一黑名单](https://github.com/sanlian114514/YH-Unified-Blacklist)
的 WebSocket 接口，实时同步黑名单新增、移除与自动清理事件，并在本地维护一份可查询、
可持久化的黑名单缓存。

## 安装

```bash
epsdk install ErisPulse-UnifiedBlacklist
```

## 配置

在 `config/config.toml` 的 `[UnifiedBlacklist]` 节填写连接信息，或执行交互式向导：

```bash
epsdk config UnifiedBlacklist
```

```toml
[UnifiedBlacklist]
# 统一黑名单 API 根地址（默认已是云湖反非联统一黑名单服务地址）
base_url = "http://yunhu-3254340-yh-unified-blacklist-y1h2.out.jwznb.com/v1/blacklist"
# 服务分配的机器人 Token
token = "your-token-here"
# 可选：完整 WebSocket 地址（含 token 参数）；填写后优先使用，忽略 base_url/token
ws_url = ""
```

模块启动后会连接 `{base_url}/ws?token={token}`；认证成功后会自动调用
`GET {base_url}/list` 做一次全量同步，弥补离线期间错过的事件。配置修改后无需重启，
模块会自动重连。

## 查询接口

模块注册名为 `UnifiedBlacklist`，可通过 `sdk.UnifiedBlacklist` 访问：

```python
ub = sdk.UnifiedBlacklist

ub.is_blacklisted("123456")        # -> bool
ub.get_user("123456")              # -> dict | None
ub.get_blacklist()                 # -> list[dict]
ub.blacklist                       # -> {userId: record}
await ub.refresh()                 # 手动触发 HTTP 全量同步，返回当前条数
```

黑名单记录字段：

```python
{
    "userId": "123456",
    "username": "用户名",
    "category": "default",
    "reason": "违规原因",
    "operator": "操作人 ID",
    "created_at": 1700000000.0,
}
```

缓存持久化在 ErisPulse Storage 的 `UnifiedBlacklist.blacklist` 键中，模块重启后会先
恢复缓存，连接成功后再与服务端全量对齐。

## 生命周期事件

其他模块可以监听以下事件响应黑名单变化：

```python
from ErisPulse import sdk

@sdk.lifecycle.on("unified_blacklist.new")
async def on_new(event):
    record = event["data"]
    print("新增黑名单:", record["userId"])
```

| 事件 | 触发时机 | `event["data"]` |
| --- | --- | --- |
| `unified_blacklist.new` | 收到 `new_blacklist` 推送 | 单条黑名单记录 |
| `unified_blacklist.del` | 收到 `del_blacklist` 推送 | 原始数据 + `userId` + `removed` |
| `unified_blacklist.auto_clean` | 收到 `auto_clean_blacklist` 推送 | 原始数据 + `userIds` + `removed` |
| `unified_blacklist.refresh` | 认证成功后全量同步完成 | `{"blacklist": [...], "count": N}` |

## 事件处理说明

模块 `Core.py` 的 `on_message` 负责处理以下服务端 WS 消息：

- `connected`：认证成功，记录机器人 ID 并触发全量同步；
- `new_blacklist`：新增/更新本地缓存；
- `del_blacklist`：从本地缓存移除；
- `auto_clean_blacklist`：批量移除服务端自动清理的用户；
- 仅含 `msg` 的消息：Token 无效等情况会记录错误并停止自动重连，修正配置后恢复；
- 其他未知事件：记录 debug 日志并忽略。

## 许可证

[LICENSE](LICENSE)
