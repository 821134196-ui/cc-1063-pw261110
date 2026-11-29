"""缓存代理语义测试。

叙事主线（test_headline_coalesce_then_out_of_order）：
  更新穿过一次合并读取，再让旧响应比新响应晚到，核对每个客户端实际看到的
  版本以及最终存入缓存的值。

同步约定：后端在 active 计数变化时触发 changed 事件，测试用
``await backend.wait_for_active(n)`` 确定性等待，不依赖 sleep 猜调度次数。
"""

import asyncio
import unittest

from cacheproxy import Backend, CacheProxy, ReadTimeout


def run(coro):
    return asyncio.run(coro)


class CoalescingTests(unittest.TestCase):
    def test_headline_coalesce_then_out_of_order(self):
        """写穿透一次合并读取；旧响应晚到不得污染缓存。"""

        async def scenario():
            backend = Backend(initial={"k": "v1"})
            proxy = CacheProxy(backend)

            # 1) 普通读取 r1、r2 合并到同一个后端请求，全部挂起等待闸门。
            r1 = asyncio.create_task(proxy.read("k"))
            r2 = asyncio.create_task(proxy.read("k"))
            await backend.wait_for_active(1)
            self.assertEqual(backend.active, 1)
            self.assertEqual(len(backend.calls("k")), 1)
            old_call = backend.calls("k")[0].call_id

            # 2) 写：v2 穿透后端。在途的旧 flight 不受影响。
            v2 = await proxy.write("k", "v2")
            self.assertEqual(v2, 2)
            self.assertIsNone(proxy.cached_version("k"))
            self.assertEqual(backend.active, 1)  # 旧后端请求仍在跑

            # 3) 写后首读要求 v2：缓存不满足、旧 flight 不保证足够新，另发新 flight。
            r3 = asyncio.create_task(proxy.read("k", min_version=v2))
            await backend.wait_for_active(2)
            self.assertEqual(backend.active, 2)
            self.assertEqual(len(backend.calls("k")), 2)
            new_call = [p.call_id for p in backend.calls("k") if p.call_id != old_call][0]

            # 4) 新响应先到（v2），旧响应后到（注入 v1 载荷，模拟乱序）。
            backend.resolve(new_call)
            r3_result = await asyncio.wait_for(r3, timeout=1)
            self.assertEqual(r3_result["version"], 2)
            self.assertEqual(r3_result["value"], "v2")
            self.assertEqual(proxy.cached_version("k"), 2)

            backend.resolve(old_call, payload={"value": "v1", "version": 1})
            old_results = await asyncio.wait_for(asyncio.gather(r1, r2), timeout=1)

            # 5) r1/r2 看到的是自己所搭 flight 的真实响应（v1）……
            self.assertEqual([r["version"] for r in old_results], [1, 1])
            # ……但缓存仍是 v2，旧响应被版本守卫挡下。
            self.assertEqual(proxy.cached_version("k"), 2)

            # 6) 之后的普通读取直接命中 v2 缓存，不再打后端。
            again = await proxy.read("k")
            self.assertEqual(again["version"], 2)
            self.assertTrue(again["cached"])
            self.assertEqual(backend.active, 0)

            # 事件层面再核对一遍。
            self.assertIn(("cache-stale-skip", "k", 1, 2), proxy.log)
            self.assertEqual(len(backend.events("fetch-start")), 2)

        run(scenario())

    def test_normal_readers_coalesce_and_share_result(self):
        async def scenario():
            backend = Backend(initial={"k": "v1"})
            proxy = CacheProxy(backend)
            rs = [asyncio.create_task(proxy.read("k")) for _ in range(4)]
            await backend.wait_for_active(1)
            self.assertEqual(backend.active, 1)
            backend.resolve_latest("k")
            results = await asyncio.wait_for(asyncio.gather(*rs), timeout=1)
            self.assertEqual({r["version"] for r in results}, {1})
            self.assertEqual(proxy.cached_version("k"), 1)
            self.assertEqual(backend.active, 0)

        run(scenario())

    def test_versioned_read_uses_cache_when_fresh_enough(self):
        async def scenario():
            backend = Backend()
            proxy = CacheProxy(backend)
            proxy._cache["k"] = {"value": "v3", "version": 3}
            result = await proxy.read("k", min_version=2)
            self.assertTrue(result["cached"])
            self.assertEqual(result["version"], 3)
            self.assertEqual(backend.active, 0)

        run(scenario())


class DeadlineAndCancellationTests(unittest.TestCase):
    def test_each_waiter_has_own_deadline(self):
        async def scenario():
            backend = Backend(initial={"k": "v1"})
            proxy = CacheProxy(backend)
            slow = asyncio.create_task(proxy.read("k", timeout=10))
            fast = asyncio.create_task(proxy.read("k", timeout=0.05))
            await backend.wait_for_active(1)  # 合并为一个后端请求

            with self.assertRaises(ReadTimeout):
                await fast
            # 快速等待者超时退出，但后端请求和慢速等待者都还在。
            self.assertEqual(backend.active, 1)
            self.assertFalse(slow.done())

            backend.resolve_latest("k")
            result = await asyncio.wait_for(slow, timeout=1)
            self.assertEqual(result["version"], 1)
            self.assertEqual(backend.active, 0)
            self.assertEqual(proxy.cached_version("k"), 1)

        run(scenario())

    def test_last_waiter_leaving_cancels_backend(self):
        async def scenario():
            backend = Backend(initial={"k": "v1"})
            proxy = CacheProxy(backend)
            a = asyncio.create_task(proxy.read("k", timeout=0.05))
            b = asyncio.create_task(proxy.read("k", timeout=0.15))
            await backend.wait_for_active(1)

            with self.assertRaises(ReadTimeout):
                await a
            self.assertEqual(backend.active, 1)  # b 还在，不能停

            with self.assertRaises(ReadTimeout):
                await b
            await backend.wait_for_active(0)   # 引用归零，后端任务被停
            self.assertEqual(len(backend.events("fetch-cancel")), 1)
            self.assertIn(("cancel-backend", "k"),
                          [e[:2] for e in proxy.log])
            self.assertIsNone(proxy.cached_version("k"))

        run(scenario())

    def test_independent_task_cancellation(self):
        async def scenario():
            backend = Backend(initial={"k": "v1"})
            proxy = CacheProxy(backend)
            a = asyncio.create_task(proxy.read("k"))
            b = asyncio.create_task(proxy.read("k"))
            await backend.wait_for_active(1)
            a.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await a
            self.assertEqual(backend.active, 1)  # b 仍持有引用
            self.assertFalse(b.done())
            backend.resolve_latest("k")
            result = await asyncio.wait_for(b, timeout=1)
            self.assertEqual(result["version"], 1)

        run(scenario())

    def test_backend_failure_broadcasts_to_all_waiters(self):
        async def scenario():
            backend = Backend(initial={"k": "v1"})
            backend.fail_next = True
            proxy = CacheProxy(backend)
            rs = [asyncio.create_task(proxy.read("k")) for _ in range(3)]
            results = await asyncio.wait_for(
                asyncio.gather(*rs, return_exceptions=True), timeout=1)
            self.assertEqual(len(results), 3)
            self.assertTrue(all(isinstance(r, RuntimeError) for r in results))
            self.assertEqual(proxy.in_flight_count("k"), 0)
            self.assertEqual(backend.active, 0)

        run(scenario())


class BackgroundRefreshTests(unittest.TestCase):
    def test_refresh_keeps_backend_alive_after_last_reader_leaves(self):
        async def scenario():
            backend = Backend(initial={"k": "v1"})
            proxy = CacheProxy(backend)
            reader = asyncio.create_task(proxy.read("k", timeout=0.05))
            await backend.wait_for_active(1)
            refresher = asyncio.create_task(proxy.refresh("k"))
            await asyncio.sleep(0)  # 让 refresh 完成搭车登记
            self.assertEqual(backend.active, 1)

            with self.assertRaises(ReadTimeout):
                await reader
            await backend.wait_for_active(1)  # 刷新仍持有引用，后端不停
            self.assertEqual(len(backend.events("fetch-cancel")), 0)
            self.assertFalse(refresher.done())

            backend.resolve_latest("k")
            refreshed = await asyncio.wait_for(refresher, timeout=1)
            self.assertEqual(refreshed["version"], 1)
            self.assertEqual(proxy.cached_version("k"), 1)
            self.assertEqual(backend.active, 0)

        run(scenario())

    def test_refresh_reuses_inflight_result_and_still_guards_stale_store(self):
        async def scenario():
            backend = Backend(initial={"k": "v1"})
            proxy = CacheProxy(backend)
            reader = asyncio.create_task(proxy.read("k"))
            await backend.wait_for_active(1)
            refresher = asyncio.create_task(proxy.refresh("k"))
            await asyncio.sleep(0)  # 让 refresh 完成搭车登记
            self.assertEqual(backend.active, 1)  # 复用，不另发请求

            # 缓存先被更新成 v3（模拟别的路径写入），随后 v1 响应才落地。
            proxy._cache["k"] = {"value": "v3", "version": 3}
            backend.resolve_latest("k", payload={"value": "v1", "version": 1})

            r1 = await asyncio.wait_for(reader, timeout=1)
            r2 = await asyncio.wait_for(refresher, timeout=1)
            self.assertEqual(r1["version"], 1)
            self.assertEqual(r2["version"], 1)   # 拿到真实旧响应
            self.assertEqual(proxy.cached_version("k"), 3)  # 缓存不被回退

        run(scenario())


class StressTests(unittest.TestCase):
    def test_mixed_workload_keeps_invariants(self):
        async def scenario():
            backend = Backend(initial={f"k{i}": 0 for i in range(4)})
            backend.latency = 0.01  # 自动延迟模式，避免闸门与注册之间的竞争
            proxy = CacheProxy(backend)
            errors: list[BaseException] = []

            async def reader(key: str, round_no: int) -> None:
                try:
                    # 一部分读取带时限（可能超时），一部分不带。
                    timeout = 0.005 if round_no % 2 == 0 else None
                    result = await proxy.read(key, timeout=timeout)
                    # 普通读取的基本不变量：返回版本不高于后端当前版本。
                    self.assertLessEqual(result["version"],
                                         backend.current_version(key))
                except ReadTimeout:
                    pass

            async def writer(key: str, round_no: int) -> None:
                version = await proxy.write(key, f"v{round_no}")
                # 写后首读必须看到至少该版本（缓存命中或新 flight）。
                result = await proxy.read(key, min_version=version)
                self.assertGreaterEqual(result["version"], version)

            async def refresher(key: str) -> None:
                await proxy.refresh(key)

            for round_no in range(1, 6):
                tasks = []
                for i in range(4):
                    key = f"k{i}"
                    tasks.append(asyncio.create_task(writer(key, round_no)))
                    for _ in range(3):
                        tasks.append(asyncio.create_task(reader(key, round_no)))
                    if round_no == 3:
                        tasks.append(asyncio.create_task(refresher(key)))
                results = await asyncio.gather(*tasks, return_exceptions=True)
                errors.extend(r for r in results if isinstance(r, BaseException))

            self.assertEqual(errors, [])
            # 每个 key 最终缓存版本必须等于后端当前版本，且永不回退。
            for i in range(4):
                key = f"k{i}"
                self.assertEqual(proxy.cached_version(key),
                                 backend.current_version(key))
                self.assertEqual(proxy.in_flight_count(key), 0)
            self.assertEqual(backend.active, 0)

            # 缓存版本历史单调（从日志里重放 cache-store / cache-stale-skip）。
            seen: dict[str, int] = {}
            for event in proxy.log:
                if event[0] == "cache-store":
                    _, key, version = event
                    self.assertGreaterEqual(version, seen.get(key, 0))
                    seen[key] = version

        run(scenario())


if __name__ == "__main__":
    unittest.main(verbosity=2)
