#!/usr/bin/env python3
"""端到端冒烟测试（仅用标准库）。

覆盖：
  T1 基线轮询：两个 Ready 端点轮流接单
  T2 跨分片去重：同一 (IP,port) 出现在两个分片，摘除一个分片后仍可接单；
     全部摘除后 503
  T3 任一分片 Ready 即接单：片0 NotReady + 片1 Ready => 仍转发
  T4 Watch 断线：从最后已应用 RV 续接，断线期间的变更续接后生效
  T5 410 + 拖慢重列：选路时限到期 => 503；重列完成后核对后端从未收到该单（不补发）
  T6 已转发工单：重列期间照常等后端回执
用法: python3 smoke_test.py [gateway_base_url]
"""
from __future__ import annotations

import json
import sys
import threading
import time
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:18080"
PASS, FAIL = 0, 0
RESULTS: list[str] = []


def call(method: str, path: str, payload: dict | None = None, timeout: float = 15.0):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        RESULTS.append(f"  PASS  {name} {detail}")
    else:
        FAIL += 1
        RESULTS.append(f"  FAIL  {name} {detail}")


def wait_synced(timeout: float = 10.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        _, st = call("GET", "/status")
        if st["tracker"]["hasSynced"] and not st["tracker"]["relisting"]:
            return st
        time.sleep(0.2)
    raise RuntimeError("gateway never synced")


def shard(name: str, ip: str, port: int, ready: bool) -> None:
    call("POST", "/mock/shard", {
        "name": name,
        "endpoints": [{"addresses": [ip], "conditions": {"ready": ready}}],
        "ports": [{"port": port, "protocol": "TCP"}],
    })


def remove(name: str) -> None:
    call("POST", "/mock/remove", {"name": name})


def order(no: str, deadline: float = 3.0, backend_delay: float = 0.0, timeout: float = 20.0):
    return call("POST", "/orders", {
        "order_no": no, "detail": "smoke",
        "routing_deadline_seconds": deadline, "backend_delay": backend_delay}, timeout=timeout)


def records() -> dict:
    _, rec = call("GET", "/backends/records")
    out = {}
    for b in rec["backends"]:
        if "error" not in b:
            out[b["backend"]] = [r["order_no"] for r in b.get("records", [])]
    return out


def reset_all() -> None:
    call("POST", "/mock/reset", {})
    call("POST", "/backends/records/reset", {})
    time.sleep(0.6)


def main() -> int:
    print(f"== 冒烟测试 against {BASE} ==")
    # 等待网关就绪
    for _ in range(50):
        try:
            wait_synced()
            break
        except Exception:
            time.sleep(0.3)
    reset_all()
    wait_synced()

    # ---------------- T1 基线轮询 ----------------
    print("T1 基线轮询")
    for i in range(4):
        code, body = order(f"T1-{i}")
        check(f"T1-{i} 200", code == 200, str(body.get("gateway", {}).get("endpoint")))
    rec = records()
    total = sum(len(v) for v in rec.values())
    check("T1 四单全部被后端实收", total == 4, str(rec))
    check("T1 两个后端都收到单", len(rec) == 2 and all(len(v) == 2 for v in rec.values()), str(rec))

    # ---------------- T2 跨分片摘除 ----------------
    print("T2 跨分片端点摘除与去重")
    reset_all(); wait_synced()
    # 把同一个端点 A:18082 同时放进两个分片
    shard("orders-shard-0", "127.0.0.1", 18082, True)
    shard("orders-shard-1", "127.0.0.1", 18082, True)
    time.sleep(0.4)
    _, st = call("GET", "/status")
    ready = st["tracker"]["readyEndpoints"]
    check("T2 同一 IP:port 跨分片只算一个端点", len(ready) == 1 and ready[0]["port"] == 18082, str(ready))
    code, _ = order("T2-DEDUP")
    check("T2 去重后仍可接单", code == 200)
    # 摘除其中一个分片：另一个分片仍 Ready，必须继续接单
    remove("orders-shard-1")
    time.sleep(0.4)
    _, st = call("GET", "/status")
    check("T2 摘除一个分片后端点仍在",
          len(st["tracker"]["readyEndpoints"]) == 1, str(st["tracker"]["readyEndpoints"]))
    code, _ = order("T2-AFTER-REMOVE-1")
    check("T2 摘除单分片后仍 200", code == 200)
    # 摘除最后一个分片：无端点 -> 503
    remove("orders-shard-0")
    time.sleep(0.4)
    code, body = order("T2-NO-ENDPOINT")
    check("T2 全部摘除后 503", code == 503, body.get("reason", ""))
    rec = records()
    check("T2 503 工单未出现在任何后端",
          all("T2-NO-ENDPOINT" not in v for v in rec.values()), str(rec))

    # ---------------- T3 任一分片 Ready 即可 ----------------
    print("T3 任一分片 Ready 即接单")
    reset_all(); wait_synced()
    shard("orders-shard-0", "127.0.0.1", 18082, False)  # 片0 NotReady
    shard("orders-shard-1", "127.0.0.1", 18082, True)   # 片1 Ready
    time.sleep(0.4)
    _, st = call("GET", "/status")
    check("T3 合并名单包含该端点", len(st["tracker"]["readyEndpoints"]) == 1)
    code, _ = order("T3-ONE-READY")
    check("T3 仍转发成功", code == 200)
    # 两个分片都 NotReady -> 503
    shard("orders-shard-1", "127.0.0.1", 18082, False)
    time.sleep(0.4)
    code, _ = order("T3-NONE-READY")
    check("T3 全 NotReady 时 503", code == 503)

    # ---------------- T4 Watch 断线续接 ----------------
    print("T4 Watch 断线从最后 RV 续接")
    reset_all()
    st = wait_synced()
    rv_before = st["tracker"]["appliedResourceVersion"]
    code, _ = call("POST", "/mock/disconnect", {})
    check("T4 断开接口 200", code == 200)
    # 断线期间改分片（事件留在 mock 的 history 里）
    shard("orders-shard-0", "127.0.0.1", 18082, True)
    time.sleep(1.5)
    _, st = call("GET", "/status")
    check("T4 重连次数增加", st["tracker"]["watchReconnectCount"] >= 1,
          f"reconnect={st['tracker']['watchReconnectCount']}")
    check("T4 续接后 RV 推进且超过断线前",
          st["tracker"]["appliedResourceVersion"] > rv_before,
          f"{rv_before} -> {st['tracker']['appliedResourceVersion']}")
    code, _ = order("T4-RECONNECTED")
    check("T4 续接后工单正常", code == 200)

    # ---------------- T5 410 + 拖慢重列，到期 503 不补发 ----------------
    print("T5 410 重列期间工单到期 503 且不补发")
    reset_all(); wait_synced()
    call("POST", "/mock/relist-delay", {"seconds": 6})
    call("POST", "/backends/records/reset", {})
    # 触发 410，网关立即进入重列（List 被拖慢 6 秒）
    call("POST", "/mock/trigger-410", {})
    time.sleep(0.5)
    _, st = call("GET", "/status")
    check("T5 网关进入 relisting", st["tracker"]["relisting"] is True)
    # 选路时限 1.5 秒 < 重列耗时 6 秒
    t0 = time.monotonic()
    code, body = order("T5-EXPIRED", deadline=1.5)
    elapsed = time.monotonic() - t0
    check("T5 到期返回 503", code == 503, body.get("reason", ""))
    check("T5 大约在选路时限附近失败", 1.2 < elapsed < 2.5, f"elapsed={elapsed:.2f}s")
    # 等重列完成
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        _, st = call("GET", "/status")
        if not st["tracker"]["relisting"]:
            break
        time.sleep(0.3)
    check("T5 重列最终完成", st["tracker"]["relisting"] is False,
          f"rv={st['tracker']['appliedResourceVersion']}")
    time.sleep(0.5)
    rec = records()
    check("T5 重列完成后后端从未收到过期工单（无补发）",
          all("T5-EXPIRED" not in v for v in rec.values()), str(rec))
    # 关闭延迟，恢复环境
    call("POST", "/mock/relist-delay", {"seconds": 0})
    # 重列后新单恢复正常
    code, _ = order("T5-RECOVERED")
    check("T5 重列后新单 200", code == 200)

    # ---------------- T6 已转发工单照常等回执 ----------------
    print("T6 重列期间已转发工单照常回执")
    reset_all(); wait_synced()
    call("POST", "/mock/relist-delay", {"seconds": 5})
    box: dict = {}

    def send_slow() -> None:
        box["code"], box["body"] = order("T6-INFLIGHT", deadline=3.0, backend_delay=2.5, timeout=15.0)

    th = threading.Thread(target=send_slow)
    th.start()
    time.sleep(0.6)  # 等单子转发出去
    call("POST", "/mock/trigger-410", {})  # 转发后才开始重列
    th.join(timeout=15)
    check("T6 慢后端工单在重列期间仍拿到 200 回执",
          box.get("code") == 200, str(box.get("body")))
    rec = records()
    check("T6 后端确实实收",
          any("T6-INFLIGHT" in v for v in rec.values()), str(rec))
    call("POST", "/mock/relist-delay", {"seconds": 0})
    reset_all()

    print("\n".join(RESULTS))
    print(f"\n合计: PASS={PASS} FAIL={FAIL}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
