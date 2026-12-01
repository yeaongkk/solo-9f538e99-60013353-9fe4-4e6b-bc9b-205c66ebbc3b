"""发布入口（网关）：把工单转发给 Kubernetes Service 的 Ready 后端。

关键规则（本演练的考核点）：
  * 名单来源是 EndpointSlice 的 List/Watch；同一 (IP, port) 跨分片去重，
    在任一分片 Ready 即为可用端点。
  * Watch 断线从最后已应用的 resourceVersion 续接；410 则重新 List。
  * 重列期间没有“完整名单”，新工单必须等待；选路时限到期 -> 503，
    且事后绝不补发（网关不缓存、不重试 503 的工单）。
  * 已经转发出去的工单照常等待后端回执，不受重列影响。
"""
from __future__ import annotations

import asyncio
import logging
import os
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import httpx
from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .tracker import EndpointTracker

MOCK_APISERVER = os.environ.get("MOCK_APISERVER_URL", "http://mock-apiserver:8000")

app = FastAPI(title="order-ingress-gateway")
tracker = EndpointTracker(MOCK_APISERVER)

_watch_task: Optional[asyncio.Task] = None
_forward_client: Optional[httpx.AsyncClient] = None
# 503 工单只做计数留痕，绝不保留单据本身用于补发
_metrics = {"accepted": 0, "rejected_relist_timeout": 0, "rejected_no_endpoint": 0, "forward_errors": 0}


class OrderRequest(BaseModel):
    order_no: str
    detail: str = ""
    # 选路时限（秒）：从网关收到单子开始计时，仅用于“等名单/选端点”阶段
    routing_deadline_seconds: float = Field(default=3.0, gt=0, le=60.0)
    # 让后端慢处理，验证已转发工单照常等回执
    backend_delay: float = 0.0


@app.on_event("startup")
async def _startup() -> None:
    global _watch_task, _forward_client
    _forward_client = httpx.AsyncClient()

    async def _run_tracker() -> None:
        try:
            await tracker.run()
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - 后台循环必须留痕，不能静默死掉
            logging.getLogger("gateway").exception("endpoint tracker 任务异常退出")

    _watch_task = asyncio.create_task(_run_tracker())


@app.on_event("shutdown")
async def _shutdown() -> None:
    await tracker.stop()
    if _watch_task:
        _watch_task.cancel()
    if _forward_client:
        await _forward_client.aclose()


# ---------------------------------------------------------------------------
# 工单入口
# ---------------------------------------------------------------------------
@app.post("/orders")
async def submit_order(order: OrderRequest) -> JSONResponse:
    deadline = time.monotonic() + order.routing_deadline_seconds

    # 1) 重列期间：等待完整名单。到期即 503，不缓存、不补发。
    remaining = deadline - time.monotonic()
    if remaining <= 0 or not await tracker.wait_until_usable(remaining):
        _metrics["rejected_relist_timeout"] += 1
        return JSONResponse(
            status_code=503,
            content={
                "accepted": False,
                "order_no": order.order_no,
                "reason": "endpoint list unavailable (relisting) before routing deadline",
                "hint": "工单未转发，网关不缓存，不会事后补发",
            },
        )

    # 2) 选路：合并去重后的 Ready 端点轮询
    endpoint = await tracker.pick_endpoint()
    if endpoint is None:
        _metrics["rejected_no_endpoint"] += 1
        return JSONResponse(
            status_code=503,
            content={
                "accepted": False,
                "order_no": order.order_no,
                "reason": "no ready endpoint",
            },
        )

    # 3) 转发。选路已完成，之后即使进入重列也照常等回执；失败不重试、不补发。
    ip, port = endpoint
    url = f"http://{ip}:{port}/orders"
    payload = order.model_dump()
    started = time.monotonic()
    assert _forward_client is not None
    try:
        resp = await _forward_client.post(url, json=payload, timeout=httpx.Timeout(30.0))
        body = resp.json()
    except httpx.HTTPError as exc:
        _metrics["forward_errors"] += 1
        return JSONResponse(
            status_code=502,
            content={
                "accepted": False,
                "order_no": order.order_no,
                "endpoint": {"ip": ip, "port": port},
                "reason": f"forward failed: {exc!r}",
                "hint": "转发失败不重试、不补发",
            },
        )
    _metrics["accepted"] += 1
    return JSONResponse(
        status_code=resp.status_code,
        content={
            **body,
            "gateway": {
                "endpoint": {"ip": ip, "port": port},
                "routing_elapsed_ms": round((time.monotonic() - started) * 1000, 1),
            },
        },
    )


# ---------------------------------------------------------------------------
# 观测与控制面（网页使用；控制面只是代理到 mock-apiserver）
# ---------------------------------------------------------------------------
@app.get("/status")
async def status() -> Dict[str, Any]:
    snap = await tracker.snapshot()
    return {"tracker": snap, "metrics": dict(_metrics)}


@app.get("/mock/state")
async def mock_state() -> Dict[str, Any]:
    assert _forward_client is not None
    resp = await _forward_client.get(f"{MOCK_APISERVER}/control/state", timeout=10.0)
    return resp.json()


async def _proxy_control(path: str, payload: Dict[str, Any]) -> JSONResponse:
    assert _forward_client is not None
    resp = await _forward_client.post(
        f"{MOCK_APISERVER}/control/{path}", json=payload, timeout=15.0
    )
    return JSONResponse(status_code=resp.status_code, content=resp.json())


@app.post("/mock/shard")
async def ctl_shard(payload: Dict[str, Any]):
    return await _proxy_control("shard", payload)


@app.post("/mock/remove")
async def ctl_remove(payload: Dict[str, Any]):
    return await _proxy_control("remove", payload)


@app.post("/mock/disconnect")
async def ctl_disconnect():
    return await _proxy_control("disconnect", {})


@app.post("/mock/trigger-410")
async def ctl_410():
    return await _proxy_control("trigger-410", {})


@app.post("/mock/relist-delay")
async def ctl_delay(payload: Dict[str, Any]):
    return await _proxy_control("relist-delay", payload)


@app.post("/mock/reset")
async def ctl_reset():
    return await _proxy_control("reset", {})


# ---------------------------------------------------------------------------
# 换位（swap）演练：编排逻辑在 mock-apiserver 控制面，网关只做代理
# ---------------------------------------------------------------------------
@app.get("/mock/swap/sample")
async def ctl_swap_sample():
    assert _forward_client is not None
    resp = await _forward_client.get(f"{MOCK_APISERVER}/control/swap/sample", timeout=10.0)
    return JSONResponse(status_code=resp.status_code, content=resp.json())


@app.post("/mock/swap/start")
async def ctl_swap_start(payload: Dict[str, Any]):
    return await _proxy_control("swap/start", payload)


@app.post("/mock/swap/resume")
async def ctl_swap_resume():
    return await _proxy_control("swap/resume", {})


# ---------------------------------------------------------------------------
# 后端实收记录（按 EndpointSlice 里出现过的后端地址抓取）
# ---------------------------------------------------------------------------
@app.get("/backends/records")
async def backend_records() -> Dict[str, Any]:
    snap = await tracker.snapshot()
    # 收集所有出现过的 (ip, port)，非 Ready / 已摘除的后端也尽量查一次
    targets = sorted(
        {(ep["ip"], ep["port"]) for shard in snap["shards"].values() for ep in shard}
    )
    assert _forward_client is not None
    results: List[Dict[str, Any]] = []

    async def fetch(target: tuple) -> None:
        host, port = target
        try:
            resp = await _forward_client.get(f"http://{host}:{port}/records", timeout=5.0)
            results.append(resp.json())
        except httpx.HTTPError as exc:
            results.append({"backend": f"{host}:{port}", "error": repr(exc)})

    await asyncio.gather(*(fetch(t) for t in targets))
    return {"backends": results}


@app.post("/backends/records/reset")
async def backend_records_reset() -> Dict[str, Any]:
    snap = await tracker.snapshot()
    targets = sorted(
        {(ep["ip"], ep["port"]) for shard in snap["shards"].values() for ep in shard}
    )
    assert _forward_client is not None

    async def reset(target: tuple) -> Dict[str, Any]:
        host, port = target
        try:
            resp = await _forward_client.post(
                f"http://{host}:{port}/records/reset", timeout=5.0
            )
            return resp.json()
        except httpx.HTTPError as exc:
            return {"backend": f"{host}:{port}", "error": repr(exc)}

    done = await asyncio.gather(*(reset(t) for t in targets))
    for key in _metrics:
        _metrics[key] = 0
    return {"ok": True, "results": list(done)}


# ---------------------------------------------------------------------------
# 静态网页
# ---------------------------------------------------------------------------
_STATIC_DIR = Path(__file__).resolve().parent.parent / "static"


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(_STATIC_DIR / "index.html")


app.mount("/static", StaticFiles(directory=str(_STATIC_DIR)), name="static")
