"""可控的模拟后端。

- write() 单调递增版本号并立即生效（穿透写）。
- fetch() 默认阻塞在一个 per-call 闸门上，测试可以决定每个调用何时返回、
  返回什么载荷——这让“旧响应比新响应晚到”的乱序场景可以确定性复现。
- fetch 被取消时记录 fetch-cancel 事件，用于核对代理是否停掉了后端工作。
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Optional


@dataclass
class PendingFetch:
    call_id: int
    key: str
    gate: asyncio.Event
    payload: Optional[dict] = None  # 测试注入；None 表示取后端当前值


class Backend:
    def __init__(self, initial: Optional[dict[str, Any]] = None):
        self._values: dict[str, Any] = {}
        self._versions: dict[str, int] = {}
        for key, value in (initial or {}).items():
            self._values[key] = value
            self._versions[key] = 1
        self._pending: dict[int, PendingFetch] = {}
        self._next_id = 0
        self._lock = asyncio.Lock()
        self.log: list[tuple] = []
        self.active = 0          # 当前在途的 fetch 数
        self.latency: Optional[float] = None  # 设置后 fetch 自动延迟而非等闸门
        self.fail_next = False
        # 每次在途 fetch 数变化时触发，测试可确定性等待，不必猜调度次数。
        self.changed: Optional[asyncio.Event] = asyncio.Event()

    # ---------- 写：穿透，版本单调递增 ----------
    async def write(self, key: str, value: Any) -> int:
        async with self._lock:
            version = self._versions.get(key, 0) + 1
            self._versions[key] = version
            self._values[key] = value
            self.log.append(("write", key, version, value))
            return version

    def current_version(self, key: str) -> Optional[int]:
        return self._versions.get(key)

    # ---------- 读 ----------
    async def fetch(self, key: str) -> dict:
        call_id = self._next_id
        self._next_id += 1
        pending = PendingFetch(call_id=call_id, key=key, gate=asyncio.Event())
        self._pending[call_id] = pending
        self.active += 1
        if self.changed is not None:
            self.changed.set()
        self.log.append(("fetch-start", key, call_id))
        try:
            if self.fail_next:
                self.fail_next = False
                raise RuntimeError("backend failure")
            if self.latency is not None:
                await asyncio.sleep(self.latency)
            else:
                await pending.gate.wait()
            if pending.payload is not None:
                result = dict(pending.payload)
            else:
                result = {
                    "value": self._values.get(key),
                    "version": self._versions.get(key, 1),
                }
            self.log.append(("fetch-end", key, call_id, result["version"]))
            return result
        except asyncio.CancelledError:
            self.log.append(("fetch-cancel", key, call_id))
            raise
        finally:
            self.active -= 1
            self._pending.pop(call_id, None)
            if self.changed is not None:
                self.changed.set()

    # ---------- 测试控制 ----------
    def calls(self, key: str) -> list[PendingFetch]:
        return [p for p in self._pending.values() if p.key == key]

    def resolve(self, call_id: int, payload: Optional[dict] = None) -> None:
        """放行指定 fetch；可注入载荷以模拟乱序/陈旧响应。"""
        pending = self._pending[call_id]
        if payload is not None:
            pending.payload = payload
        pending.gate.set()

    def resolve_latest(self, key: str, payload: Optional[dict] = None) -> int:
        pending = self._pending[max(p.call_id for p in self.calls(key))]
        if payload is not None:
            pending.payload = payload
        pending.gate.set()
        return pending.call_id

    def events(self, name: str) -> list[tuple]:
        return [e for e in self.log if e[0] == name]

    async def wait_for_active(self, count: int) -> None:
        """等待在途 fetch 数达到 count（测试同步用，避免猜调度次数）。"""
        while self.active != count:
            self.changed.clear()
            if self.active == count:
                return
            await self.changed.wait()
