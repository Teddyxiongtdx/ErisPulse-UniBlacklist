"""ErisPulse 云湖统一黑名单客户端模块。

通过 WebSocket 订阅云湖反非法活动联盟统一黑名单的变更事件，并在本地维护一份
黑名单缓存（同时持久化到 ErisPulse Storage）。其他模块可以直接读取同步结果：

    sdk.UnifiedBlacklist.is_blacklisted(user_id)
    sdk.UnifiedBlacklist.get_user(user_id)
    sdk.UnifiedBlacklist.get_blacklist()

同时会派发以下生命周期事件，便于其他模块响应黑名单变化：

    unified_blacklist.new        新增黑名单用户
    unified_blacklist.del        移除黑名单用户
    unified_blacklist.auto_clean 服务端自动清理失效用户
    unified_blacklist.refresh    重连后全量同步完成

配置位于 config.toml 的 ``[UnifiedBlacklist]`` 节（可用 ``epsdk config UnifiedBlacklist``
交互填写）：

    base_url = "http://.../v1/blacklist"  # 统一黑名单 API 根地址
    token = "..."                         # 服务分配的机器人 Token
    ws_url = ""                           # 可选：完整 WebSocket 地址，填写后优先使用

# ---------------- 使用示例 ----------------

# async def demo():
#     logging.basicConfig(
#         level=logging.INFO, format="%(asctime)s [%(name)s] %(message)s"
#     )
#
#     async def on_message(data):
#         print("收到:", data)
#
#     ws = WSClient(
#         "wss://ws.jwzhd.com/subscribe?token=YOUR_TOKEN",
#         on_message,
#     )
#     await ws.start()
#     try:
#         await asyncio.sleep(3600)  # 主程序做自己的事
#     finally:
#         await ws.stop()
#
# if __name__ == "__main__":
#     asyncio.run(demo())
"""
import asyncio
import json
import random
import re
import time
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import quote, urlsplit, urlunsplit

from ErisPulse import sdk, SDK
from ErisPulse.Core.Bases import BaseConfig, BaseModule, ModuleMeta
from ErisPulse.Core.Bases.websocket import WSMessage
from ErisPulse.loaders import ModuleLoadStrategy


# 云湖反非法活动联盟统一黑名单 API 默认地址
DEFAULT_BASE_URL = (
    "http://yunhu-3254340-yh-unified-blacklist-y1h2.out.jwznb.com/v1/blacklist"
)
# 本地缓存对应的 Storage 键
STORAGE_KEY = "UnifiedBlacklist.blacklist"


@dataclass
class UnifiedBlacklistConfig(BaseConfig):
    """统一黑名单连接配置。"""

    base_url: str = field(
        default=DEFAULT_BASE_URL,
        metadata={
            "description": "统一黑名单 API 根地址（HTTP/HTTPS，模块会自动派生 WebSocket 地址）",
            "required": False,
            "ui": {"widget": "text", "group": "connection", "order": 1},
        },
    )
    token: str = field(
        default="",
        metadata={
            "description": "统一黑名单服务分配的机器人 Token（与 ws_url 二选一）",
            "required": False,
            "secret": True,
            "ui": {"widget": "password", "group": "connection", "order": 2},
        },
    )
    ws_url: str = field(
        default="",
        metadata={
            "description": "可选的完整 WebSocket 地址（含 token 参数）；填写后优先使用",
            "required": False,
            "ui": {"widget": "text", "group": "connection", "order": 3},
        },
    )


class Main(BaseModule):
    """
    基于 ErisPulse client.ws_connect 的云湖统一黑名单 WS 长连接客户端。

    订阅统一黑名单服务推送的事件，维护本地黑名单缓存并提供查询接口。
    """

    ConfigClass = UnifiedBlacklistConfig

    # ---- 重连行为参数 ----
    RECONNECT_BASE_DELAY = 1.0     # 起始退避秒数
    RECONNECT_MAX_DELAY = 60.0     # 单次退避上限
    RECONNECT_JITTER = 0.2         # ±20% 抖动
    RECONNECT_MAX_FAILURES = 8     # 连续失败阈值，超过进入冷却
    RECONNECT_COOLDOWN = 300.0     # 冷却时长
    STABLE_SECS = 60.0             # 存活多久算"稳定"，稳定后失败计数清零
    HEARTBEAT_SECS = 30.0          # 协议层 ping 间隔
    CLOSE_TIMEOUT = 5.0            # 关闭连接等待上限

    def __init__(self, url: str | None = None):
        # ErisPulse 的 ModuleManager 在模块构造函数带参数时会把 sdk 实例作为第一个
        # 参数传入；只有字符串才视为旧用法里直接传入的 WebSocket 地址。
        sdk_inst = sdk
        if url is not None and not isinstance(url, str):
            sdk_inst = url  # type: ignore[assignment]
            url = None

        self._url_override = url.strip() if isinstance(url, str) and url.strip() else None
        self.sdk = sdk_inst
        self.logger = sdk_inst.logger.get_child("UnifiedBlacklist")
        self._ws = None
        self._connect_task = None
        self._listen_task = None
        self._dispatch_tasks: set[asyncio.Task] = set()
        self._running = False
        self._failures = 0
        self._connected_at = None

        # 黑名单缓存：userId -> record
        self._blacklist: dict[str, dict[str, Any]] = {}
        self._state_lock = asyncio.Lock()
        self._bot_id = ""
        self._auth_failed = False

    # ==================== 模块生命周期 ====================

    @staticmethod
    def get_load_strategy() -> ModuleLoadStrategy:
        # 需要常驻 WS 连接，禁用懒加载
        return ModuleLoadStrategy(lazy_load=False, priority=0)

    @staticmethod
    def get_meta() -> ModuleMeta:
        return ModuleMeta(
            name="云湖统一黑名单",
            description="订阅云湖反非联统一黑名单接口，在本地维护黑名单缓存并提供查询接口",
            version="1.1.0",
            author="Teddyxiongtdx",
            group="工具",
            tags=["云湖", "黑名单", "群管"],
            services=["is_blacklisted", "get_user", "get_blacklist", "refresh"],
        )

    async def on_load(self, event):
        self._load_cache()
        if not self._ws_endpoint():
            self.logger.warning(
                "统一黑名单未配置 token/ws_url，暂不连接；"
                "请执行 epsdk config UnifiedBlacklist 填写后自动生效"
            )
            return True
        await self.start()
        return True

    async def on_unload(self, event):
        await self.stop()
        return True

    def on_config_update(self, old_config, new_config):
        """配置热更新后按需重连。"""
        def _key(cfg):
            if cfg is None:
                return None
            return (
                getattr(cfg, "base_url", ""),
                getattr(cfg, "token", ""),
                getattr(cfg, "ws_url", ""),
            )

        if _key(old_config) == _key(new_config):
            return

        self.logger.info("统一黑名单配置已更新，准备重新连接")
        self._auth_failed = False
        self.spawn(self._restart_connection())

    async def _restart_connection(self):
        await self.stop()
        if self._ws_endpoint():
            await self.start()
        else:
            self.logger.warning("统一黑名单连接配置仍不完整，暂不连接")

    # ==================== 配置解析 ====================

    def _configured_urls(self) -> tuple[str, str]:
        """返回 (WebSocket 地址, HTTP API 根地址)。"""
        cfg = self.cfg
        ws_url = (getattr(cfg, "ws_url", "") or "").strip()
        base = (getattr(cfg, "base_url", "") or "").strip().rstrip("/")
        token = (getattr(cfg, "token", "") or "").strip()

        if self._url_override:
            ws_url = self._url_override
            if base == DEFAULT_BASE_URL:
                base = ""

        if not ws_url and base and token:
            ws_base = base
            if ws_base.startswith("https://"):
                ws_base = "wss://" + ws_base[len("https://"):]
            elif ws_base.startswith("http://"):
                ws_base = "ws://" + ws_base[len("http://"):]
            sep = "&" if "?" in ws_base else "?"
            ws_url = f"{ws_base}/ws{sep}token={quote(token, safe='')}"

        # 只配置了 ws_url 时，从它反推 HTTP API 根地址用于全量同步
        if ws_url and (not base or base == DEFAULT_BASE_URL):
            derived = self._http_base_from_ws(ws_url)
            if derived:
                base = derived

        return ws_url, base

    @staticmethod
    def _http_base_from_ws(ws_url: str) -> str:
        try:
            parts = urlsplit(ws_url)
            scheme = {"ws": "http", "wss": "https"}.get(parts.scheme, parts.scheme)
            path = parts.path.rstrip("/")
            if path.endswith("/ws"):
                path = path[:-3]
            return urlunsplit((scheme, parts.netloc, path, "", ""))
        except Exception:
            return ""

    def _ws_endpoint(self) -> str:
        return self._configured_urls()[0]

    def _api_base(self) -> str:
        return self._configured_urls()[1]

    @staticmethod
    def _mask_url(url: str) -> str:
        """日志输出时隐藏 token 查询参数。"""
        return re.sub(r"(token=)[^&]+", r"\1***", url, flags=re.IGNORECASE)

    # ==================== 黑名单缓存 ====================

    def _load_cache(self):
        """从 Storage 恢复上次同步的黑名单缓存。"""
        try:
            raw = self.sdk.storage.get(STORAGE_KEY, {})
        except Exception as e:
            self.logger.warning(f"读取统一黑名单缓存失败: {type(e).__name__}: {e}")
            raw = {}

        if isinstance(raw, dict):
            items = list(raw.values())
        elif isinstance(raw, list):
            items = raw
        else:
            items = []

        cache: dict[str, dict[str, Any]] = {}
        for item in items:
            record = self._normalize_record(item)
            if record:
                cache[record["userId"]] = record
        self._blacklist = cache
        if cache:
            self.logger.info(f"已从本地缓存恢复统一黑名单 {len(cache)} 条")

    def _save_cache(self) -> bool:
        try:
            self.sdk.storage.set(STORAGE_KEY, self._blacklist)
            return True
        except Exception as e:
            self.logger.warning(f"持久化统一黑名单缓存失败: {type(e).__name__}: {e}")
            return False

    @staticmethod
    def _normalize_record(data: Any) -> dict[str, Any] | None:
        """统一不同版本服务端返回的字段命名。"""
        if not isinstance(data, dict):
            return None
        uid = data.get("userId") or data.get("userid") or data.get("user_id")
        if uid is None or str(uid).strip() == "":
            return None
        created_at = data.get("created_at")
        if created_at is None:
            created_at = data.get("createdAt")
        return {
            "userId": str(uid),
            "username": data.get("username")
            or data.get("userName")
            or data.get("user_name")
            or "",
            "category": data.get("category") or "default",
            "reason": str(data.get("reason") or ""),
            "operator": str(data.get("operator") or ""),
            "created_at": created_at,
        }

    def is_blacklisted(self, user_id: Any) -> bool:
        """判断用户是否在统一黑名单中。"""
        return str(user_id) in self._blacklist

    def get_user(self, user_id: Any) -> dict[str, Any] | None:
        """获取单个黑名单记录（不存在返回 None）。"""
        record = self._blacklist.get(str(user_id))
        return dict(record) if record else None

    def get_blacklist(self) -> list[dict[str, Any]]:
        """获取全部黑名单记录列表（返回副本）。"""
        return [dict(record) for record in self._blacklist.values()]

    @property
    def blacklist(self) -> dict[str, dict[str, Any]]:
        """userId -> 记录 的缓存副本。"""
        return {uid: dict(record) for uid, record in self._blacklist.items()}

    async def refresh(self) -> int:
        """调用 HTTP 接口全量同步黑名单，返回同步后的条数。"""
        base = self._api_base()
        if not base:
            self.logger.warning("统一黑名单 API 地址未配置，跳过全量同步")
            return len(self._blacklist)

        async with self._state_lock:
            try:
                resp = await self.sdk.client.get(f"{base}/list")
                if resp.status != 200:
                    self.logger.warning(
                        f"统一黑名单全量同步失败: HTTP {resp.status}"
                    )
                    return len(self._blacklist)
                body = await resp.json()
            except Exception as e:
                self.logger.warning(
                    f"统一黑名单全量同步失败: {type(e).__name__}: {e}"
                )
                return len(self._blacklist)

            payload = body.get("data") if isinstance(body, dict) else None
            items = payload.get("blacklist") if isinstance(payload, dict) else None
            if not isinstance(items, list):
                items = []

            cache: dict[str, dict[str, Any]] = {}
            for item in items:
                record = self._normalize_record(item)
                if record:
                    cache[record["userId"]] = record
            self._blacklist = cache
            self._save_cache()

        self.logger.info(f"统一黑名单全量同步完成，共 {len(cache)} 条")
        await self._emit(
            "unified_blacklist.refresh",
            {"blacklist": self.get_blacklist(), "count": len(cache)},
        )
        return len(cache)

    # ==================== WebSocket 生命周期 ====================

    async def start(self):
        """启动连接（非阻塞，立即返回）"""
        if self._running:
            return
        self._running = True
        self._auth_failed = False
        self._failures = 0
        self._connected_at = None
        self._connect_task = asyncio.create_task(self._connect_loop())

    async def stop(self):
        """优雅关闭：停止循环 → 取消任务 → 关闭连接"""
        self._running = False
        for task in (self._connect_task, self._listen_task):
            if task and not task.done():
                task.cancel()
        for task in (self._connect_task, self._listen_task):
            if task:
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                except Exception as e:
                    self.logger.debug(f"任务结束异常(忽略): {e}")
        self._connect_task = None
        self._listen_task = None
        await self._close_ws()

    async def _connect_loop(self):
        """
        连接循环（对应原 _ws_connect）

        建连成功 → 记录时刻、派生 _listen 后 return；
        建连失败 → 失败数 +1、按退避等待后继续 while。
        """
        while self._running:
            url = self._ws_endpoint()
            if not url:
                self.logger.warning("统一黑名单 WebSocket 地址未配置，停止连接")
                return
            try:
                self.logger.info(f"正在连接统一黑名单 WS: {self._mask_url(url)}")
                ws = await self.sdk.client.ws_connect(
                    url, heartbeat=self.HEARTBEAT_SECS
                )
                self._ws = ws
                self._connected_at = time.monotonic()
                self.logger.info("统一黑名单 WS 连接已建立")
                self._listen_task = asyncio.create_task(self._listen())
                return
            except Exception as e:
                if not self._running:
                    return
                self._failures += 1
                delay = self._reconnect_delay(self._failures)
                self.logger.warning(
                    f"统一黑名单 WS 连接失败: {type(e).__name__}: "
                    f"{self._mask_url(str(e))}，"
                    f"{delay:.1f}s 后重试（连续失败 {self._failures} 次）"
                )
                await asyncio.sleep(delay)

    async def _listen(self):
        """
        监听消息流（对应原 _ws_listen）

        收 TEXT 帧 → 异步分发不阻塞接收；
        收 CLOSE/ERROR → 退出循环；
        finally → 关闭旧连接、结算稳定性、决定是否重连。
        """
        ws = self._ws
        if ws is None:
            return
        try:
            while True:
                msg = await ws.receive()
                if msg.type == WSMessage.TEXT:
                    task = asyncio.create_task(self._dispatch(msg.data))
                    self._dispatch_tasks.add(task)
                    task.add_done_callback(self._dispatch_tasks.discard)
                elif msg.type == WSMessage.CLOSE:
                    self.logger.info("统一黑名单 WS 连接已关闭")
                    break
                elif msg.type == WSMessage.ERROR:
                    self.logger.error("统一黑名单 WS 连接错误")
                    break
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.logger.error(f"统一黑名单 WS 监听异常: {type(e).__name__}: {e}")
        finally:
            await self._close_ws()

            # 先给已收到的消息一点处理时间（例如 Token 无效消息需要先设置
            # _auth_failed），避免关闭判定与异步分发赛跑导致无效重连。
            pending = [t for t in self._dispatch_tasks if not t.done()]
            if pending:
                await asyncio.wait(pending, timeout=1.0)

            # 稳定性结算：活过 STABLE_SECS 才算成功，否则视为一次失败
            if (
                self._connected_at is not None
                and time.monotonic() - self._connected_at >= self.STABLE_SECS
            ):
                self._failures = 0
            else:
                self._failures += 1
            self._connected_at = None

            if self._running and self._auth_failed:
                self._running = False
                self.logger.error(
                    "统一黑名单 Token 无效，已停止自动重连；"
                    "修正配置后将自动重新连接"
                )
            elif self._running:
                self.logger.info("开始重连统一黑名单 WS...")
                self._connect_task = asyncio.create_task(self._connect_loop())

    async def _close_ws(self):
        """关闭当前 ws（带超时，失败只打 debug 不抛）"""
        ws = self._ws
        self._ws = None
        if ws is not None and not ws.closed:
            try:
                await asyncio.wait_for(ws.close(), timeout=self.CLOSE_TIMEOUT)
            except Exception as e:
                self.logger.debug(f"关闭连接失败(忽略): {e}")

    async def _dispatch(self, raw: str):
        """解析 JSON 并交给 on_message；单条消息失败不影响连接"""
        try:
            data = json.loads(raw)
        except Exception as e:
            self.logger.warning(f"JSON 解析失败: {e}，原始内容: {raw[:200]!r}")
            return
        try:
            await self.on_message(data)
        except Exception as e:
            self.logger.error(f"消息处理异常: {type(e).__name__}: {e}")

    # ==================== 统一黑名单事件处理 ====================

    async def on_message(self, data):
        """处理统一黑名单服务推送的 WebSocket 消息。

        支持的事件：
        - connected：认证成功，记录当前机器人 ID 并全量同步黑名单
        - new_blacklist：新增黑名单用户
        - del_blacklist：移除黑名单用户
        - auto_clean_blacklist：服务端自动清理失效用户
        - 无 event 的 msg 字段：错误/提示消息（如 Token 无效）
        """
        if not isinstance(data, dict):
            self.logger.warning(
                f"统一黑名单 WS 收到非对象消息: {str(data)[:200]!r}"
            )
            return

        event = data.get("event")
        payload = data.get("data")
        if not isinstance(payload, dict):
            payload = {}

        if event == "connected":
            self._bot_id = str(
                payload.get("yourid")
                or payload.get("yourId")
                or payload.get("bot_id")
                or ""
            )
            self._failures = 0
            self._auth_failed = False
            self.logger.info(
                f"统一黑名单 WS 认证成功（机器人 ID: {self._bot_id or '未知'}）"
            )
            # 重连后补拉一次全量列表，弥补离线期间错过的事件
            await self.refresh()
            return

        if event == "new_blacklist":
            await self._handle_new_blacklist(payload)
            return

        if event == "del_blacklist":
            await self._handle_del_blacklist(payload)
            return

        if event == "auto_clean_blacklist":
            await self._handle_auto_clean(payload)
            return

        # 服务端在 Token 无效等情况下返回 {"msg": "...", "data": {}}
        msg = data.get("msg")
        if msg:
            text = str(msg)
            if "token" in text.lower() or "无效" in text:
                self._auth_failed = True
                self.logger.error(
                    f"统一黑名单 WS 认证失败: {text}（请检查 token 配置）"
                )
            elif text.lower() != "success":
                self.logger.warning(f"统一黑名单 WS 返回消息: {text}")
            else:
                self.logger.debug("统一黑名单 WS 返回成功消息")
            return

        self.logger.debug(f"统一黑名单 WS 忽略未知事件: {event!r}")

    async def _handle_new_blacklist(self, payload: dict[str, Any]):
        record = self._normalize_record(payload)
        if not record:
            self.logger.warning(
                f"new_blacklist 事件缺少 userId，已忽略: {payload!r}"
            )
            return

        async with self._state_lock:
            self._blacklist[record["userId"]] = record
            self._save_cache()

        self.logger.info(
            f"统一黑名单新增: {record['username']}({record['userId']}) "
            f"原因: {record['reason']} 操作人: {record['operator']}"
        )
        await self._emit("unified_blacklist.new", record)

    async def _handle_del_blacklist(self, payload: dict[str, Any]):
        uid = payload.get("userId") or payload.get("userid") or payload.get("user_id")
        if uid is None or str(uid).strip() == "":
            self.logger.warning(
                f"del_blacklist 事件缺少 userId，已忽略: {payload!r}"
            )
            return
        uid = str(uid)

        async with self._state_lock:
            removed = self._blacklist.pop(uid, None)
            if removed is not None:
                self._save_cache()

        if removed is None:
            self.logger.warning(f"统一黑名单移除事件对应的用户不在缓存中: {uid}")
        else:
            self.logger.info(
                f"统一黑名单移除: {uid} 原因: {payload.get('reason', '')} "
                f"操作人: {payload.get('operator', '')}"
            )

        data = dict(payload)
        data["userId"] = uid
        data["removed"] = removed is not None
        await self._emit("unified_blacklist.del", data)

    async def _handle_auto_clean(self, payload: dict[str, Any]):
        raw_ids = payload.get("userIds") or []
        if isinstance(raw_ids, (str, int)):
            raw_ids = [raw_ids]
        user_ids = [str(item) for item in raw_ids]

        removed: list[str] = []
        async with self._state_lock:
            for uid in user_ids:
                if self._blacklist.pop(uid, None) is not None:
                    removed.append(uid)
            if removed:
                self._save_cache()

        self.logger.info(
            f"统一黑名单自动清理: 收到 {len(user_ids)} 个用户，"
            f"本地缓存移除 {len(removed)} 个"
        )
        data = dict(payload)
        data["userIds"] = user_ids
        data["removed"] = removed
        await self._emit("unified_blacklist.auto_clean", data)

    async def _emit(self, event_type: str, data: dict[str, Any]):
        """派发统一黑名单相关生命周期事件（供其他模块监听）。"""
        try:
            await self.sdk.lifecycle.submit_event(
                event_type,
                msg=f"统一黑名单事件: {event_type}",
                data=data,
                source="UnifiedBlacklist",
                background=True,
            )
        except Exception as e:
            self.logger.debug(f"统一黑名单事件派发失败(忽略): {e}")

    def _reconnect_delay(self, failures: int) -> float:
        """
        第 failures 次连续失败后的等待秒数

        序列 base*2^(n-1) 封顶 MAX_DELAY，叠加 ±JITTER 抖动；
        failures >= MAX_FAILURES 后固定 COOLDOWN，冷却后继续试探，不永久停止。
        """
        if failures >= self.RECONNECT_MAX_FAILURES:
            return self.RECONNECT_COOLDOWN
        base = min(
            self.RECONNECT_BASE_DELAY * (2 ** (failures - 1)),
            self.RECONNECT_MAX_DELAY,
        )
        return base * (
            1.0 + random.uniform(-self.RECONNECT_JITTER, self.RECONNECT_JITTER)
        )
