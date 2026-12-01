"""发布入口侧的 EndpointSlice 名单跟踪器。

复刻 kube-proxy / endpoints controller 的基本循环：
  1. 先 List 拿到完整分片名单和最新 resourceVersion；
  2. 从该 RV 开始 Watch，增量应用 ADDED/MODIFIED/DELETED；
  3. Watch 断线：从“最后已应用的 RV”重新 Watch，不重列；
  4. 收到 410（RV 太旧）：重新 List（重列），重列期间名单不可用于新单；
  5. 同一 (IP, port) 在任一分片 Ready 就算一个可用端点，去重合并。

并发模型：单后台任务串行执行 List/Watch 与事件应用，所有状态由一把锁保护。
选路线程通过 wait_until_usable() 等待“完整名单”可用。
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple

import httpx

EndpointKey = Tuple[str, int]

# mock 端每秒发出一个静默保活帧；超过此时长收不到任何字节即判定为半开连接
WATCH_IDLE_TIMEOUT = 20.0


@dataclass
class TrackerState:
    # 最后一次 List 或事件成功应用后的 resourceVersion
    applied_rv: int = 0
    # 全量 List 是否已完成过至少一次
    has_synced: bool = False
    # 正在重列（首次 List 或 410 后的重新 List）。为 True 时新单必须等待
    relisting: bool = True
    # 分片名 -> 该分片贡献的端点集合（key -> ready 标记）
    shards: Dict[str, Dict[EndpointKey, bool]] = field(default_factory=dict)
    # 合并去重后的可用端点（至少在一个分片 Ready）
    ready: Set[EndpointKey] = field(default_factory=set)
    # 轮询游标
    rr_cursor: int = 0
    # 人类可读的事件日志，给网页展示
    log: List[Dict[str, Any]] = field(default_factory=list)
    # 重列开始时间，用于统计耗时
    relist_started_at: Optional[float] = None
    relist_count: int = 0
    watch_reconnect_count: int = 0


class EndpointTracker:
    def __init__(self, base_url: str, namespace: str = "default") -> None:
        self._base = base_url.rstrip("/")
        self._list_url = (
            f"{self._base}/apis/discovery.k8s.io/v1/namespaces/"
            f"{namespace}/endpointslices"
        )
        self._state = TrackerState()
        self._lock = asyncio.Lock()
        # 名单“可用”信号：每次完整 List 完成后置位；进入重列时清除
        self._usable = asyncio.Event()
        self._stop = asyncio.Event()
        self._client: Optional[httpx.AsyncClient] = None

    # ------------------------------------------------------------------
    # 状态读取
    # ------------------------------------------------------------------
    def _record_log(self, msg: str) -> None:
        self._state.log.append({"at": time.time(), "message": msg})
        del self._state.log[:-200]

    async def _record_log_safe(self, msg: str) -> None:
        async with self._lock:
            self._record_log(msg)

    async def snapshot(self) -> Dict[str, Any]:
        async with self._lock:
            return {
                "appliedResourceVersion": self._state.applied_rv,
                "hasSynced": self._state.has_synced,
                "relisting": self._state.relisting,
                "relistCount": self._state.relist_count,
                "watchReconnectCount": self._state.watch_reconnect_count,
                "shards": {
                    name: [
                        {"ip": ip, "port": port, "ready": ready}
                        for (ip, port), ready in eps.items()
                    ]
                    for name, eps in self._state.shards.items()
                },
                "readyEndpoints": [
                    {"ip": ip, "port": port} for ip, port in sorted(self._state.ready)
                ],
                "log": list(self._state.log[-30:]),
            }

    async def wait_until_usable(self, timeout: float) -> bool:
        """等待完整名单可用。超时返回 False（调用方据此回 503）。"""
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self._usable.wait(), timeout=timeout)
        return self._usable.is_set()

    async def pick_endpoint(self) -> Optional[EndpointKey]:
        """在合并去重后的 Ready 端点中轮询选一个。"""
        async with self._lock:
            ready = sorted(self._state.ready)
            if not ready:
                return None
            idx = self._state.rr_cursor % len(ready)
            self._state.rr_cursor += 1
            return ready[idx]

    # ------------------------------------------------------------------
    # 分片解析与合并
    # ------------------------------------------------------------------
    @staticmethod
    def _parse_slice(obj: Dict[str, Any]) -> Dict[EndpointKey, bool]:
        """一个 EndpointSlice -> {(ip, port): ready}。

        同一地址+端口只算一个端点；slice 级 ports 适用于未单独指定端口的端点。
        """
        default_ports = [int(p["port"]) for p in obj.get("ports", []) if p.get("port")]
        out: Dict[EndpointKey, bool] = {}
        for ep in obj.get("endpoints", []):
            ready = bool(ep.get("conditions", {}).get("ready", False))
            ep_ports = [int(p["port"]) for p in ep.get("ports", []) if p.get("port")] or default_ports
            for ip in ep.get("addresses", []):
                for port in ep_ports:
                    # 同片内重复 (ip,port)：任一来源 Ready 即可
                    out[(ip, port)] = out.get((ip, port), False) or ready
        return out

    def _recompute_ready_locked(self) -> None:
        merged: Set[EndpointKey] = set()
        for eps in self._state.shards.values():
            for key, ready in eps.items():
                if ready:
                    merged.add(key)
        self._state.ready = merged

    def _apply_list_locked(self, payload: Dict[str, Any]) -> None:
        new_shards: Dict[str, Dict[EndpointKey, bool]] = {}
        for item in payload.get("items", []):
            name = item["metadata"]["name"]
            new_shards[name] = self._parse_slice(item)
        self._state.shards = new_shards
        self._recompute_ready_locked()
        self._state.applied_rv = int(payload["metadata"]["resourceVersion"])
        self._state.has_synced = True
        self._state.relisting = False
        self._state.relist_started_at = None
        self._record_log(
            f"List 完成：{len(new_shards)} 个分片，"
            f"{len(self._state.ready)} 个 Ready 端点，RV={self._state.applied_rv}"
        )

    async def _apply_event(self, event: Dict[str, Any]) -> None:
        etype = event.get("type")
        obj = event.get("object", {})
        name = obj.get("metadata", {}).get("name", "?")
        async with self._lock:
            self._apply_event_locked(etype, name, obj)

    def _apply_event_locked(self, etype: str, name: str, obj: Dict[str, Any]) -> None:
        if etype == "DELETED":
            self._state.shards.pop(name, None)
            msg = f"Watch DELETED {name}"
        else:
            self._state.shards[name] = self._parse_slice(obj)
            msg = f"Watch {etype} {name}"
        self._recompute_ready_locked()
        self._state.applied_rv = int(obj["metadata"]["resourceVersion"])
        self._record_log(
            f"{msg}，Ready 端点={sorted(self._state.ready)}，RV={self._state.applied_rv}"
        )

    # ------------------------------------------------------------------
    # 主循环
    # ------------------------------------------------------------------
    async def _enter_relist_locked(self, reason: str) -> None:
        self._state.relist_count += 1
        self._state.relisting = True
        self._state.relist_started_at = time.time()
        self._usable.clear()
        self._record_log(f"开始重列（{reason}），新单需等待完整名单")

    async def _relist(self, reason: str) -> None:
        async with self._lock:
            await self._enter_relist_locked(reason)
        backoff = 0.5
        while not self._stop.is_set():
            try:
                assert self._client is not None
                resp = await self._client.get(self._list_url, timeout=httpx.Timeout(30.0))
                if resp.status_code == 410:
                    # 极端情况下 List 本身也被要求重试
                    await self._record_log_safe("List 返回 410，退避后重试")
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, 5.0)
                    continue
                resp.raise_for_status()
                payload = resp.json()
                async with self._lock:
                    self._apply_list_locked(payload)
                self._usable.set()
                return
            except (httpx.HTTPError, json.JSONDecodeError) as exc:
                await self._record_log_safe(f"List 失败：{exc!r}，退避 {backoff:.1f}s 重试")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 5.0)

    async def _watch_loop(self) -> None:
        assert self._client is not None
        while not self._stop.is_set():
            async with self._lock:
                rv = self._state.applied_rv
            try:
                async with self._client.stream(
                    "GET",
                    self._list_url,
                    params={"watch": "true", "resourceVersion": str(rv)},
                    timeout=httpx.Timeout(connect=10.0, read=None, write=10.0, pool=10.0),
                ) as resp:
                    if resp.status_code == 410:
                        body = (await resp.aread())[:120]
                        await self._record_log_safe(
                            f"Watch 收到 410（RV={rv} 已过期）：{body!r}")
                        await self._relist("410 Gone")
                        continue
                    resp.raise_for_status()
                    if rv > 0:
                        async with self._lock:
                            self._state.watch_reconnect_count += 1
                        await self._record_log_safe(f"Watch 已从 RV={rv} 续接")
                    # 手动按行切分：aiter_lines() 在遇到不含换行符的保活分块帧时
                    # 可能提前结束迭代，长连接 watch 必须用 aiter_text 自己切。
                    buffer = ""
                    stream_iter = resp.aiter_text().__aiter__()
                    while not self._stop.is_set():
                        try:
                            # 看门狗：mock 每秒有静默心跳帧，超过 WATCH_IDLE_TIMEOUT
                            # 没有任何字节即视为半开连接，断开后从最后 RV 重连。
                            chunk = await asyncio.wait_for(
                                stream_iter.__anext__(), timeout=WATCH_IDLE_TIMEOUT)
                        except StopAsyncIteration:
                            break
                        except asyncio.TimeoutError:
                            await self._record_log_safe(
                                f"Watch {WATCH_IDLE_TIMEOUT}s 无数据，判定半开连接，主动重连")
                            break
                        buffer += chunk
                        while "\n" in buffer:
                            line, buffer = buffer.split("\n", 1)
                            line = line.strip()
                            if not line:
                                continue
                            try:
                                event = json.loads(line)
                            except json.JSONDecodeError:
                                continue
                            await self._apply_event(event)
                # 流正常结束或服务端断开：循环回到顶部，用最后已应用 RV 重连
                if not self._stop.is_set():
                    await self._record_log_safe("Watch 连接断开，将从最后已应用 RV 续接")
            except httpx.HTTPError as exc:
                if not self._stop.is_set():
                    await self._record_log_safe(
                        f"Watch 连接异常：{exc!r}，1s 后从最后 RV 续接")
                    await asyncio.sleep(1.0)

    async def run(self) -> None:
        self._client = httpx.AsyncClient()
        try:
            await self._relist("启动首次 List")
            await self._watch_loop()
        finally:
            await self._client.aclose()

    async def stop(self) -> None:
        self._stop.set()
