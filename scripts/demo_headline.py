"""端到端演示：更新穿过一次合并读取，旧响应比新响应晚到。

运行：python3 -m scripts.demo_headline
"""

import asyncio

from cacheproxy import Backend, CacheProxy


def banner(title: str) -> None:
    print(f"\n=== {title} ===")


async def main() -> None:
    backend = Backend(initial={"k": "v1"})
    proxy = CacheProxy(backend)

    banner("r1/r2 发起普通读取，合并为同一个后端请求（singleflight）")
    r1 = asyncio.create_task(proxy.read("k"), name="reader-1")
    r2 = asyncio.create_task(proxy.read("k"), name="reader-2")
    await backend.wait_for_active(1)
    old_call = backend.calls("k")[0].call_id
    print(f"在途后端请求数 = {backend.active}（两个等待者共享），call_id={old_call}")

    banner("写 v2 穿透后端；旧 flight 继续跑")
    v2 = await proxy.write("k", "v2")
    print(f"写入返回版本 = {v2}；缓存仍为空 = {proxy.cached_version('k') is None}")

    banner("写后首读 r3 要求 min_version=2，拒绝搭旧车，另发新请求")
    r3 = asyncio.create_task(proxy.read("k", min_version=v2), name="reader-after-write")
    await backend.wait_for_active(2)
    new_call = [p.call_id for p in backend.calls("k") if p.call_id != old_call][0]
    print(f"在途后端请求数 = {backend.active}：旧 call_id={old_call}，新 call_id={new_call}")

    banner("新响应先到（v2），旧响应后到（注入 v1 载荷制造乱序）")
    backend.resolve(new_call)
    r3_result = await r3
    print(f"r3（写后首读）实际看到 -> version={r3_result['version']}, value={r3_result['value']}")
    print(f"此刻缓存 -> version={proxy.cached_version('k')}")

    backend.resolve(old_call, payload={"value": "v1", "version": 1})
    r1_result, r2_result = await asyncio.gather(r1, r2)
    print(f"r1 实际看到 -> version={r1_result['version']}, value={r1_result['value']}")
    print(f"r2 实际看到 -> version={r2_result['version']}, value={r2_result['value']}")

    banner("核对最终状态")
    print(f"最终缓存 -> version={proxy.cached_version('k')}（旧响应未回退缓存）")
    print(f"后端在途请求 = {backend.active}")
    stale_skips = [e for e in proxy.log if e[0] == "cache-stale-skip"]
    print(f"版本守卫拦截记录 = {stale_skips}")
    print(f"后端 fetch-start 次数 = {len(backend.events('fetch-start'))}")

    banner("之后的读取命中缓存，不再访问后端")
    hit = await proxy.read("k")
    print(f"读取结果 -> version={hit['version']}, cached={hit['cached']}")


if __name__ == "__main__":
    asyncio.run(main())
