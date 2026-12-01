"""模拟 Kubernetes API Server 上的 EndpointSlice List/Watch。

只实现本演练需要的最小子集：
  GET  /apis/discovery.k8s.io/v1/namespaces/default/endpointslices?resourceVersion=<rv>
        List：返回当时全量分片，resourceVersion 为最新全局 RV。
  GET  .../endpointslices?watch=true&resourceVersion=<rv>
        Watch：从 rv 续接，逐条推 JSON 事件流；rv 过旧返回 410。

控制面（由发布入口的网页经网关代理调用）：
  POST /control/shard           写入/覆盖一个分片（发出对应的 MODIFIED 事件）
  POST /control/remove          删除一个分片（DELETED 事件）
  POST /control/disconnect      断开当前 Watch 连接（断线，RV 仍可续接）
  POST /control/trigger-410     使旧 RV 作废并断开 Watch，强制客户端重列
  POST /control/relist-delay    给下一次（及后续）List 增加人为延迟
  POST /control/reset           恢复初始状态
  GET  /control/state           查询当前状态
"""
from __future__ import annotations

import asyncio
import json
import os
import time
from typing import Any, Dict, List, Optional, Set

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

app = FastAPI(title="endpointslice-mock-apiserver")

# ---------------------------------------------------------------------------
# 内部状态
# ---------------------------------------------------------------------------
HISTORY_LIMIT = 500

state_lock = asyncio.Lock()
shards: Dict[str, Dict[str, Any]] = {}
rv: int = 0
# [(event_object, rv_at_event)]，按 RV 升序，用于 Watch 续接时回放
history: List[Dict[str, Any]] = []
# 被触发 410 后，低于该 RV 的续接请求一律 Gone
gone_below: int = 0
# List 人为延迟（秒），用来拖慢“下一次重列”
relist_delay: float = float(os.environ.get("MOCK_INITIAL_RELIST_DELAY", "0"))
# 当前存活的 watcher 队列
watchers: Set[asyncio.Queue] = set()
# 初始分片的生成次数（startup + 每次 reset），仅用于 /control/state 展示
epoch: int = 0
# trigger-410/reset 后置位：下一个 Watch 连接（无论带什么 RV）一律回 410，
# 保证客户端一定走“重新 List”而不是带着新 RV 悄悄续上
force_gone_pending: bool = False


def _slice_object(name: str, body: Dict[str, Any]) -> Dict[str, Any]:
    """包装成接近 EndpointSlice 的对象结构。"""
    return {
        "kind": "EndpointSlice",
        "apiVersion": "discovery.k8s.io/v1",
        "metadata": {
            "name": name,
            "namespace": "default",
            "labels": {"kubernetes.io/service-name": "order-backend"},
            "resourceVersion": str(body.get("_rv", rv)),
        },
        "addressType": "IPv4",
        "endpoints": body.get("endpoints", []),
        "ports": body.get("ports", [{"port": 8000, "protocol": "TCP"}]),
    }


def _initial_state() -> Dict[str, Dict[str, Any]]:
    """初始两个分片。容器里用服务名，本地裸跑时由测试脚本重置成 127.0.0.1。"""
    host_a = os.environ.get("BACKEND_A_HOST", "backend-a")
    host_b = os.environ.get("BACKEND_B_HOST", "backend-b")
    port_a = int(os.environ.get("BACKEND_A_PORT", os.environ.get("BACKEND_PORT", "8000")))
    port_b = int(os.environ.get("BACKEND_B_PORT", os.environ.get("BACKEND_PORT", "8000")))
    return {
        "orders-shard-0": {
            "endpoints": [
                {"addresses": [host_a], "conditions": {"ready": True}},
            ],
            "ports": [{"port": port_a, "protocol": "TCP"}],
        },
        "orders-shard-1": {
            "endpoints": [
                {"addresses": [host_b], "conditions": {"ready": True}},
            ],
            "ports": [{"port": port_b, "protocol": "TCP"}],
        },
    }


@app.on_event("startup")
async def _startup() -> None:
    global epoch
    async with state_lock:
        for name, body in _initial_state().items():
            await _emit("ADDED", name, body)
        epoch = 1


async def _emit(event_type: str, slice_name: str, body: Optional[Dict[str, Any]]) -> int:
    """在锁内推进 RV、落历史、广播给所有 watcher。"""
    global rv
    rv += 1
    if event_type == "DELETED":
        obj = shards.get(slice_name) or _slice_object(slice_name, body or {})
    else:
        obj = _slice_object(slice_name, {**(body or {}), "_rv": rv})
        shards[slice_name] = obj
    event = {"type": event_type, "object": obj}
    history.append(event)
    if len(history) > HISTORY_LIMIT:
        del history[: len(history) - HISTORY_LIMIT]
    for q in list(watchers):
        q.put_nowait(event)
    return rv


# ---------------------------------------------------------------------------
# List / Watch
# ---------------------------------------------------------------------------
@app.get("/apis/discovery.k8s.io/v1/namespaces/default/endpointslices")
async def list_or_watch(request: Request) -> Any:
    watch = request.query_params.get("watch", "false") == "true"
    raw_rv = request.query_params.get("resourceVersion", "0")
    try:
        req_rv = int(raw_rv)
    except ValueError:
        req_rv = 0

    if watch:
        return await _watch(req_rv, request)
    return await _list()


async def _list() -> JSONResponse:
    delay = relist_delay
    if delay > 0:
        await asyncio.sleep(delay)
    async with state_lock:
        items = [dict(obj) for obj in shards.values()]
        current_rv = rv
    return JSONResponse(
        {
            "kind": "EndpointSliceList",
            "apiVersion": "discovery.k8s.io/v1",
            "metadata": {"resourceVersion": str(current_rv)},
            "items": items,
        }
    )


async def _watch(req_rv: int, request: Request) -> StreamingResponse:
    async with state_lock:
        global force_gone_pending
        if force_gone_pending or req_rv < gone_below:
            force_gone_pending = False
            return JSONResponse(
                status_code=410,
                content={
                    "kind": "Status",
                    "apiVersion": "v1",
                    "status": "Failure",
                    "reason": "Gone",
                    "code": 410,
                    "message": (
                        f"too old resource version: {req_rv} "
                        f"(minimum {gone_below}, forced relist)"
                    ),
                },
            )
        # 回放 req_rv 之后的事件（history 按 RV 升序）
        replay: List[Dict[str, Any]] = []
        for ev in history:
            ev_rv = int(ev["object"]["metadata"]["resourceVersion"])
            if ev_rv > req_rv:
                replay.append(ev)
        q: asyncio.Queue = asyncio.Queue()
        for ev in replay:
            q.put_nowait(ev)
        watchers.add(q)
        heartbeat = {"_control": "heartbeat"}

        async def enqueue_heartbeats() -> None:
            # 每秒唤醒一次 stream 协程，向连接写一个空行做 TCP 保活；
            # 客户端按行切分后会跳过空行。
            while True:
                await asyncio.sleep(1.0)
                q.put_nowait(dict(heartbeat))

        hb_task = asyncio.create_task(enqueue_heartbeats())

    async def stream():
        try:
            while True:
                if await request.is_disconnected():
                    break
                event = await q.get()
                ctl = event.get("_control")
                if ctl == "close":
                    # 服务端主动断流：客户端应从最后已应用的 RV 重新 Watch
                    break
                if ctl == "heartbeat":
                    # 空行保活：对端解析时跳过，但能让半开连接被看门狗发现
                    yield "\n"
                    continue
                yield json.dumps(event, ensure_ascii=False) + "\n"
        finally:
            hb_task.cancel()
            watchers.discard(q)

    return StreamingResponse(stream(), media_type="application/json")


# ---------------------------------------------------------------------------
# 控制面
# ---------------------------------------------------------------------------
@app.post("/control/shard")
async def put_shard(payload: Dict[str, Any]) -> JSONResponse:
    name = payload.get("name")
    if not name:
        return JSONResponse(status_code=422, content={"ok": False, "error": "name is required"})
    async with state_lock:
        existed = name in shards
        new_rv = await _emit("MODIFIED" if existed else "ADDED", name, payload)
    return JSONResponse({"ok": True, "resourceVersion": new_rv})


@app.post("/control/remove")
async def remove_shard(payload: Dict[str, Any]) -> Dict[str, Any]:
    name = payload["name"]
    async with state_lock:
        if name not in shards:
            return {"ok": False, "error": "shard not found"}
        new_rv = await _emit("DELETED", name, None)
        shards.pop(name, None)
    return {"ok": True, "resourceVersion": new_rv}


@app.post("/control/disconnect")
async def disconnect_watch() -> Dict[str, Any]:
    """服务端主动断开所有 Watch 流（模拟网络中断），RV 不作废。"""
    queues = list(watchers)
    for q in queues:
        q.put_nowait({"_control": "close"})
    return {"ok": True, "disconnected": len(queues)}


@app.post("/control/trigger-410")
async def trigger_410() -> Dict[str, Any]:
    """作废所有旧 RV 并断开 Watch，客户端必须重新 List。"""
    global gone_below, force_gone_pending
    async with state_lock:
        gone_below = rv
        force_gone_pending = True
        queues = list(watchers)
        for q in queues:
            q.put_nowait({"_control": "close"})
    return {"ok": True, "goneBelow": gone_below, "disconnected": len(queues)}


@app.post("/control/relist-delay")
async def set_relist_delay(payload: Dict[str, Any]) -> Dict[str, Any]:
    global relist_delay
    relist_delay = max(0.0, float(payload.get("seconds", 0)))
    return {"ok": True, "relistDelaySeconds": relist_delay}


@app.post("/control/reset")
async def reset_state() -> Dict[str, Any]:
    global gone_below, relist_delay, epoch, force_gone_pending
    async with state_lock:
        # 旧 Watch 全部关流；旧 RV 一律 Gone，客户端只能重新 List
        for q in list(watchers):
            q.put_nowait({"_control": "close"})
        watchers.clear()
        gone_below = rv
        force_gone_pending = True
        # RV 单调递增、永不回零，符合 K8s resourceVersion 语义
        for name in list(shards):
            await _emit("DELETED", name, None)
            shards.pop(name, None)
        history.clear()
        relist_delay = float(os.environ.get("MOCK_INITIAL_RELIST_DELAY", "0"))
        for name, body in _initial_state().items():
            await _emit("ADDED", name, body)
        epoch += 1
    return {"ok": True, "resourceVersion": rv, "epoch": epoch}


@app.get("/control/state")
async def get_state() -> Dict[str, Any]:
    async with state_lock:
        return {
            "resourceVersion": rv,
            "epoch": epoch,
            "goneBelow": gone_below,
            "relistDelaySeconds": relist_delay,
            "watchers": len(watchers),
            "shards": {
                name: {
                    "resourceVersion": obj["metadata"]["resourceVersion"],
                    "endpoints": obj["endpoints"],
                    "ports": obj["ports"],
                }
                for name, obj in shards.items()
            },
            "serverTime": time.time(),
        }


@app.get("/healthz")
async def healthz() -> Dict[str, str]:
    return {"status": "ok"}
