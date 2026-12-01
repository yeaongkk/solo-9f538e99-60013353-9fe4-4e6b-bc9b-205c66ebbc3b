"""模拟 Service 后面的一个真实后端 Pod。

职责很简单：
  POST /orders        收下工单，落一条实收记录，返回回执
  GET  /records       返回本后端实收的全部工单
  POST /records/reset 清空实收记录
"""
from __future__ import annotations

import os
import threading
import time
from typing import Any, Dict, List

from fastapi import FastAPI
from pydantic import BaseModel

BACKEND_NAME = os.environ.get("BACKEND_NAME", "unknown-backend")

app = FastAPI(title=f"backend-{BACKEND_NAME}")

_records: List[Dict[str, Any]] = []
_lock = threading.Lock()
_seq = 0


class OrderIn(BaseModel):
    order_no: str
    # 工单内容，演练里只是透传的字符串
    detail: str = ""
    # 可选：让后端慢一点处理，用于验证“已转发的工单照常等回执”
    delay: float = 0.0


@app.post("/orders")
async def receive_order(order: OrderIn) -> Dict[str, Any]:
    global _seq
    if order.delay > 0:
        time.sleep(order.delay)
    with _lock:
        _seq += 1
        record = {
            "seq": _seq,
            "received_at": time.time(),
            "backend": BACKEND_NAME,
            "order_no": order.order_no,
            "detail": order.detail,
        }
        _records.append(record)
    return {
        "accepted": True,
        "backend": BACKEND_NAME,
        "order_no": order.order_no,
        "received_at": record["received_at"],
    }


@app.get("/records")
async def get_records() -> Dict[str, Any]:
    with _lock:
        return {"backend": BACKEND_NAME, "count": len(_records), "records": list(_records)}


@app.post("/records/reset")
async def reset_records() -> Dict[str, Any]:
    with _lock:
        _records.clear()
    return {"ok": True, "backend": BACKEND_NAME}


@app.get("/healthz")
async def healthz() -> Dict[str, str]:
    return {"status": "ok", "backend": BACKEND_NAME}
