"""给会长时间阻塞的工作单独的线程额度。

普通接口共用框架默认的 40 个线程。慢速中转和站点排队一旦占满它们，所有接口都会卡住，
所以两者各用自己的额度：额度用完时请求在事件循环里等待，不占线程。
"""
import functools
from typing import Callable, Dict

import anyio
import anyio.to_thread
from anyio.lowlevel import RunVar

from app.source_specs import DEFAULT_SOURCE, SOURCE_IDS


class Budget:
    def __init__(self, name: str, size: int):
        self._size = size
        # 每个事件循环各有一份，测试里会多次启动服务
        self._limiter: RunVar = RunVar(name)

    def _get(self) -> anyio.CapacityLimiter:
        try:
            return self._limiter.get()
        except LookupError:
            limiter = anyio.CapacityLimiter(self._size)
            self._limiter.set(limiter)
            return limiter

    async def run(self, func: Callable, *args, **kwargs):
        return await anyio.to_thread.run_sync(functools.partial(func, *args, **kwargs), limiter=self._get())


RELAY = Budget("relay", 64)
CLEANUP = Budget("relay-cleanup", 8)
# 每个站点各自排队，一个站点卡住不影响浏览其他站点
SITES: Dict[str, Budget] = {source: Budget(f"site-{source}", 6) for source in SOURCE_IDS}


def site_bound(endpoint: Callable) -> Callable:
    """装饰会访问站点的同步接口：按 source 参数（或请求体里的 source）选额度。"""
    @functools.wraps(endpoint)
    async def wrapper(*args, **kwargs):
        source = kwargs.get("source") or getattr(kwargs.get("body"), "source", "") or DEFAULT_SOURCE
        budget = SITES.get(str(source).strip().lower(), SITES[DEFAULT_SOURCE])
        return await budget.run(endpoint, *args, **kwargs)
    return wrapper
