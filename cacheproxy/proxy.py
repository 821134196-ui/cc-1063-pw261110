"""合并读取代理（singleflight + 版本要求 + 引用计数取消）。

不变量
------
1. 同一个 key 可以同时存在多个 flight：普通读取搭车最早的未决 flight；
   要求版本高于已缓存版本的读取（写后首读）不得搭旧车，另发新 flight。
2. 每个等待者有独立时限；超时或取消只释放自己的引用，别人继续等。
3. 后台刷新是一个不可取消的等待者：它持有引用时，即使最后一个普通
   等待者离开，后端任务也不能停；所有等待者都离开后才 cancel 后端任务。
4. 响应入缓存受版本守卫保护：旧版本响应不覆盖较新的缓存值。
5. 等待者拿到的是自己所搭 flight 的真实响应（不偷换成更新版本）。
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any, Optional


class ReadTimeout(Exception):
    pass


@dataclass
class _Waiter:
    key: str
    min_version: Optional[int]
    future: asyncio.Future
    is_refresh: bool = False
    released: bool = False  # 引用是否已释放（保证恰好释放一次）


@dataclass
class _Flight:
    key: str
    call_id: Optional[int]
    task: asyncio.Task
    waiters: list[_Waiter] = field(default_factory=list)
    settled: bool = False


class CacheProxy:
    def __init__(self, backend):
        self._backend = backend
        self._cache: dict[str, dict] = {}           # key -> {"value", "version"}
        self._flights: dict[str, list[_Flight]] = {}
        self.log: list[tuple] = []

    # ---------- 检查 ----------
    def cached_version(self, key: str) -> Optional[int]:
        entry = self._cache.get(key)
        return None if entry is None else entry["version"]

    def in_flight_count(self, key: str) -> int:
        return len(self._flights.get(key, ()))

    # ---------- 写：穿透。缓存不提前更新，由随后的版本化读取带回 ----------
    async def write(self, key: str, value: Any) -> int:
        version = await self._backend.write(key, value)
        self.log.append(("write", key, version, value))
        return version

    # ---------- 读 ----------
    async def read(
        self,
        key: str,
        min_version: Optional[int] = None,
        timeout: Optional[float] = None,
    ) -> dict:
        """读取 key。

        min_version: 调用方要求看到的最低版本（写后首读传 write 的返回值）。
                     已缓存版本满足要求则直接命中；否则绝不搭旧 flight。
        timeout:     本等待者自己的时限（秒）；None 表示不限时。
        """
        entry = self._cache.get(key)
        if entry is not None and (min_version is None or entry["version"] >= min_version):
            self.log.append(("cache-hit", key, entry["version"]))
            return {"value": entry["value"], "version": entry["version"], "cached": True}

        # 登记后复查 settled：flight 可能在查找与登记之间的调度窗口内落地。
        while True:
            flight = self._find_joinable_flight(key, min_version)
            if flight is None:
                flight = self._start_flight(key)
            waiter = _Waiter(key=key, min_version=min_version,
                             future=asyncio.get_running_loop().create_future())
            flight.waiters.append(waiter)
            if not flight.settled:
                break
            self._leave(waiter, flight)  # 已落地的 flight 不会再唤醒它，释放后重试
        self.log.append(("join", key, flight.call_id, min_version, len(flight.waiters)))
        try:
            # shield 保证超时只放弃等待，不会替别的等待者取消后端任务；
            # 任务的生死由 _leave 的引用计数决定。
            result = await asyncio.wait_for(asyncio.shield(waiter.future), timeout) \
                if timeout is not None else await waiter.future
        except asyncio.TimeoutError:
            self.log.append(("timeout", key, flight.call_id))
            self._leave(waiter, flight)
            raise ReadTimeout(f"read of {key!r} timed out after {timeout}s")
        except asyncio.CancelledError:
            self.log.append(("cancel", key, flight.call_id))
            self._leave(waiter, flight)
            raise
        return dict(result, cached=False)

    def _find_joinable_flight(self, key: str, min_version: Optional[int]) -> Optional[_Flight]:
        for flight in self._flights.get(key, ()):
            if flight.settled:
                continue
            if min_version is not None:
                entry = self._cache.get(key)
                # 缓存都不满足要求时，无法保证旧 flight 的响应足够新——不搭车。
                if entry is None or entry["version"] < min_version:
                    continue
            return flight
        return None

    def _start_flight(self, key: str) -> _Flight:
        task = asyncio.create_task(self._run_flight(key))
        # 任务可能被引用计数逻辑 cancel；消化其终态，避免未取异常告警。
        task.add_done_callback(lambda t: t.cancelled() or t.exception())
        flight = _Flight(key=key, call_id=None, task=task)
        self._flights.setdefault(key, []).append(flight)
        self.log.append(("start-flight", key, id(flight)))
        return flight

    async def _run_flight(self, key: str) -> None:
        flights = self._flights.setdefault(key, [])
        flight = next(f for f in flights if f.task is asyncio.current_task())
        try:
            result = await self._backend.fetch(key)
        except asyncio.CancelledError:
            flight.settled = True
            flights.remove(flight)
            # 仍在等待的客户端同样被取消（后端工作已停）。
            for w in flight.waiters:
                if not w.released and not w.future.done():
                    w.future.cancel()
            raise
        except Exception as exc:  # 后端失败：广播给全体搭车者
            flight.settled = True
            flights.remove(flight)
            for w in flight.waiters:
                if not w.released and not w.future.done():
                    w.future.set_exception(exc)
            return

        flight.settled = True
        flight.call_id = result["version"]  # 仅用于日志可读性
        new_version = result["version"]

        # 版本守卫：旧响应晚到时，绝不覆盖较新的缓存值。
        entry = self._cache.get(key)
        if entry is None or new_version >= entry["version"]:
            self._cache[key] = {"value": result["value"], "version": new_version}
            self.log.append(("cache-store", key, new_version))
        else:
            self.log.append(("cache-stale-skip", key, new_version, entry["version"]))

        # 每个等待者拿到的是本 flight 的真实响应，不偷换版本。
        for w in flight.waiters:
            if not w.released and not w.future.done():
                w.future.set_result(result)
        flights.remove(flight)

    def _leave(self, waiter: _Waiter, flight: _Flight) -> None:
        """等待者退出：释放引用；若这是最后一个存活等待者则停掉后端任务。"""
        if waiter.released:
            return
        waiter.released = True
        try:
            flight.waiters.remove(waiter)
        except ValueError:
            pass
        alive = [w for w in flight.waiters if not w.released]
        self.log.append(("leave", waiter.key, id(flight), len(alive)))
        if not alive and not flight.task.done():
            self.log.append(("cancel-backend", waiter.key, id(flight)))
            flight.task.cancel()

    # ---------- 后台刷新 ----------
    async def refresh(self, key: str) -> dict:
        """后台刷新：无时限、不可被普通读取的取消连带取消。

        复用在途 flight 时，刷新本身作为一个存活等待者持有引用；
        普通等待者全部退出后后端任务仍会跑完，结果被刷新者收下并按
        版本守卫决定是否入缓存。
        """
        # 登记后复查 settled，与 read() 同样的调度窗口防护。
        while True:
            flight = self._first_open_flight(key)
            own_flight = flight is None
            if flight is None:
                flight = self._start_flight(key)
            waiter = _Waiter(key=key, min_version=None,
                             future=asyncio.get_running_loop().create_future(),
                             is_refresh=True)
            flight.waiters.append(waiter)
            if not flight.settled:
                break
            self._leave(waiter, flight)
        self.log.append(("refresh-join", key, id(flight), own_flight))
        try:
            result = await waiter.future  # 无 timeout、无 shield 需求
        except asyncio.CancelledError:
            self._leave(waiter, flight)
            raise
        return dict(result, cached=False)

    def _first_open_flight(self, key: str) -> Optional[_Flight]:
        for flight in self._flights.get(key, ()):
            if not flight.settled:
                return flight
        return None
