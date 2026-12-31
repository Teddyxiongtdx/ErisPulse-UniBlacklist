"""on_message 的离线单元测试（不建立真实网络连接）。"""

import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import PropertyMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from ErisPulse_UnifiedBlacklist.Core import (  # noqa: E402
    DEFAULT_BASE_URL,
    STORAGE_KEY,
    Main,
)


class FakeLogger:
    def get_child(self, name):
        return self

    def debug(self, *args, **kwargs):
        pass

    def info(self, *args, **kwargs):
        pass

    def warning(self, *args, **kwargs):
        pass

    def error(self, *args, **kwargs):
        pass


class FakeStorage:
    def __init__(self):
        self.data = {}

    def get(self, key, default=None):
        return self.data.get(key, default)

    def set(self, key, value):
        self.data[key] = value
        return True


class FakeLifecycle:
    def __init__(self):
        self.events = []

    async def submit_event(self, event_type, **kwargs):
        self.events.append((event_type, kwargs.get("data")))


class FakeSDK:
    def __init__(self):
        self.logger = FakeLogger()
        self.storage = FakeStorage()
        self.lifecycle = FakeLifecycle()
        self.client = None


async def run():
    fake_sdk = FakeSDK()
    module = Main(fake_sdk)

    # 新增
    await module.on_message(
        {
            "event": "new_blacklist",
            "data": {
                "userId": "1001",
                "username": "测试用户",
                "reason": "违规",
                "operator": "9000",
                "created_at": 1700000000.0,
            },
        }
    )
    assert module.is_blacklisted("1001")
    assert module.is_blacklisted(1001)
    record = module.get_user("1001")
    assert record["username"] == "测试用户"
    assert record["category"] == "default"
    assert record["reason"] == "违规"
    assert STORAGE_KEY in fake_sdk.storage.data
    assert fake_sdk.lifecycle.events[-1][0] == "unified_blacklist.new"

    # 老版本字段名兼容
    await module.on_message(
        {
            "event": "new_blacklist",
            "data": {
                "userId": "1002",
                "userName": "旧字段",
                "category": "spam",
                "createdAt": 1700000001.0,
            },
        }
    )
    record2 = module.get_user("1002")
    assert record2["username"] == "旧字段"
    assert record2["category"] == "spam"
    assert record2["created_at"] == 1700000001.0

    # 移除
    await module.on_message(
        {"event": "del_blacklist", "data": {"userId": "1001", "reason": "误封"}}
    )
    assert not module.is_blacklisted("1001")
    assert module.get_user("1001") is None
    assert fake_sdk.lifecycle.events[-1][0] == "unified_blacklist.del"
    assert fake_sdk.lifecycle.events[-1][1]["removed"] is True

    # 自动清理
    await module.on_message(
        {
            "event": "auto_clean_blacklist",
            "data": {"userIds": ["1002", "9999"], "operator": "system"},
        }
    )
    assert not module.is_blacklisted("1002")
    assert fake_sdk.lifecycle.events[-1][0] == "unified_blacklist.auto_clean"
    assert fake_sdk.lifecycle.events[-1][1]["removed"] == ["1002"]

    # 无效 Token：设置停止重连标记
    await module.on_message({"msg": "无效的Token", "data": {}})
    assert module._auth_failed is True

    # 未知事件与非对象消息不抛异常
    await module.on_message({"event": "something_else", "data": {}})
    await module.on_message("not-an-object")

    # 重启后能从 Storage 恢复缓存
    fake_sdk.storage.data[STORAGE_KEY] = {
        "1003": {"userId": "1003", "username": "缓存用户"}
    }
    module2 = Main(fake_sdk)
    module2._load_cache()
    assert module2.is_blacklisted("1003")
    assert module2.get_user("1003")["username"] == "缓存用户"

    # 配置解析：base_url + token 派生 WS 地址；ws_url 只填时反推 HTTP 地址
    with patch.object(Main, "cfg", new_callable=PropertyMock) as fake_cfg:
        fake_cfg.return_value = SimpleNamespace(
            base_url="http://example.com/v1/blacklist",
            token="abc def",
            ws_url="",
        )
        ws_url, api_base = module._configured_urls()
        assert ws_url == "ws://example.com/v1/blacklist/ws?token=abc%20def"
        assert api_base == "http://example.com/v1/blacklist"
        assert module._mask_url(ws_url).endswith("token=***")

        fake_cfg.return_value = SimpleNamespace(
            base_url=DEFAULT_BASE_URL,
            token="",
            ws_url="wss://example.com/v1/blacklist/ws?token=t",
        )
        ws_url, api_base = module._configured_urls()
        assert ws_url == "wss://example.com/v1/blacklist/ws?token=t"
        assert api_base == "https://example.com/v1/blacklist"

        fake_cfg.return_value = SimpleNamespace(
            base_url=DEFAULT_BASE_URL, token="", ws_url=""
        )
        assert module._configured_urls() == ("", DEFAULT_BASE_URL)

    print("on_message tests passed")


if __name__ == "__main__":
    asyncio.run(run())
