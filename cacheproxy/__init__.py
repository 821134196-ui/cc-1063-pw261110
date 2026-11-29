"""缓存代理：同键合并读取、读己之写、独立时限/取消、后台刷新与乱序防护。"""

from .backend import Backend, PendingFetch
from .proxy import CacheProxy, ReadTimeout

__all__ = ["Backend", "PendingFetch", "CacheProxy", "ReadTimeout"]
