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
  T7 换位（swap）一轮：样例两片四地址同端口；逐事件合并端点及 Ready 与基线一致；
     临时片借放/清除、锁分片、其他分片可编辑、工单照常转发、终态端点确实互换
  T8 换位中断续办：首次写完原分片 A 后中断，已写分片保留；续办完成；重复续办 no-op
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


def write_swap_sample() -> dict:
    """从 mock 取换位样例并逐片写入，返回样例 payload。"""
    _, sample = call("GET", "/mock/swap/sample")
    for name, body in sample["shards"].items():
        code, resp = call("POST", "/mock/shard", {"name": name, **body})
        assert code == 200, resp
    time.sleep(0.4)
    return sample


def mock_state() -> dict:
    _, st = call("GET", "/mock/state")
    return st


def ready_key_set(st: dict) -> set:
    return {(e["ip"], e["port"]) for e in st["tracker"]["readyEndpoints"]}


def shard_endpoint_pairs(st: dict) -> dict:
    return {
        name: [(ep["addresses"][0], ep["conditions"]["ready"])
               for ep in v["endpoints"]]
        for name, v in st["shards"].items()
    }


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

    # ---------------- T7 换位一轮（无中断） ----------------
    print("T7 端点换位：逐事件不变量 + 锁 + 试单 + 终态互换")
    reset_all(); wait_synced()
    sample = write_swap_sample()
    # 样例约束：同端口、四个不同地址、每片 2 个端点
    port = sample["shards"]["orders-shard-0"]["ports"][0]["port"]
    addrs = [ep["addresses"][0] for sh in sample["shards"].values() for ep in sh["endpoints"]]
    check("T7 样例四个地址互不相同", len(set(addrs)) == 4, str(addrs))
    check("T7 样例两片同端口",
          all(sh["ports"][0]["port"] == port for sh in sample["shards"].values()))
    check("T7 样例每片两个端点",
          all(len(sh["endpoints"]) == 2 for sh in sample["shards"].values()))
    not_ready = [ep["addresses"][0] for sh in sample["shards"].values()
                 for ep in sh["endpoints"] if not ep["conditions"]["ready"]]
    check("T7 样例含一个 NotReady 端点", len(not_ready) == 1, str(not_ready))

    _, st0 = call("GET", "/status")
    baseline_ready = ready_key_set(st0)
    # 样例可直接试单：Ready 端点轮询接单，NotReady 地址永不被选中
    hits = set()
    for i in range(6):
        code, body = order(f"T7-{i}")
        check(f"T7 样例试单 {i} 200", code == 200, str(body.get("gateway")))
        hits.add(body["gateway"]["endpoint"]["ip"])
    check("T7 试单只走 Ready 地址（NotReady 永不选中）",
          hits == set(addrs) - set(not_ready), str(hits))

    # 非法换位全部 422/409，且不产生写入
    code, _ = call("POST", "/mock/swap/start",
                   {"shardA": "orders-shard-0", "shardB": "orders-shard-0",
                    "indexA": 0, "indexB": 0})
    check("T7 同片互换 422", code == 422)
    call("POST", "/mock/shard", {
        "name": "orders-shard-2",
        "endpoints": [{"addresses": ["127.0.0.9"], "conditions": {"ready": True}}],
        "ports": [{"port": port, "protocol": "TCP"}]})
    code, _ = call("POST", "/mock/swap/start",
                   {"shardA": "orders-shard-0", "shardB": "orders-shard-2",
                    "indexA": 0, "indexB": 0})
    check("T7 非满分片 422", code == 422)
    code, _ = call("POST", "/mock/shard", {
        "name": "orders-shard-3",
        "endpoints": [
            {"addresses": ["127.0.0.5"], "conditions": {"ready": True}},
            {"addresses": ["127.0.0.6"], "conditions": {"ready": True}},
            {"addresses": ["127.0.0.7"], "conditions": {"ready": True}}],
        "ports": [{"port": port, "protocol": "TCP"}]})
    check("T7 单片超 2 端点 422", code == 422)
    call("POST", "/mock/remove", {"name": "orders-shard-2"})

    # 开始一轮无中断换位：A#1 <-> B#0
    code, rnd = call("POST", "/mock/swap/start",
                     {"shardA": "orders-shard-0", "shardB": "orders-shard-1",
                      "indexA": 1, "indexB": 0})
    check("T7 换位一轮 200 且 done", code == 200 and rnd["status"] == "done",
          rnd.get("status", ""))
    check("T7 恰好四个换位事件（临时片 ADDED/两 MODIFIED/临时片 DELETED）",
          len(rnd["events"]) == 4, str([(e["op"], e["shard"]) for e in rnd["events"]]))
    check("T7 每条事件前后合并签名都等于基线",
          all(e["invariantHeld"] and
              e["mergedBefore"] == e["mergedAfter"] == rnd["baselineSignature"]
              for e in rnd["events"]))
    check("T7 四个事件 RV 单调递增（Watch 逐片发布）",
          [e["rv"] for e in rnd["events"]] == sorted(e["rv"] for e in rnd["events"])
          and len({e["rv"] for e in rnd["events"]}) == 4)

    time.sleep(0.5)
    _, st1 = call("GET", "/status")
    check("T7 网关侧合并 Ready 端点与换位前完全一致",
          ready_key_set(st1) == baseline_ready,
          f"{baseline_ready} -> {ready_key_set(st1)}")
    mst = mock_state()
    check("T7 临时分片换完即删", "orders-swap-tmp" not in mst["shards"])
    pairs = shard_endpoint_pairs(mst)
    check("T7 端点确实互换（A#1 拿到 B#0 的地址）",
          pairs["orders-shard-0"][1] == ("127.0.0.3", True), str(pairs))
    check("T7 端点确实互换（B#0 拿到 A#1 的地址）",
          pairs["orders-shard-1"][0] == ("127.0.0.2", True), str(pairs))
    check("T7 终态解锁，普通写入恢复",
          call("POST", "/mock/shard", {
              "name": "orders-shard-2",
              "endpoints": [{"addresses": ["127.0.0.9"],
                             "conditions": {"ready": True}}],
              "ports": [{"port": port, "protocol": "TCP"}]})[0] == 200)
    call("POST", "/mock/remove", {"name": "orders-shard-2"})
    # 换位后工单照常转发
    code, body = order("T7-AFTER")
    check("T7 换位后工单照常 200 转发", code == 200, str(body.get("gateway")))
    rec = records()
    check("T7 后端实收试单与换位后工单",
          any("T7-AFTER" in v for v in rec.values()), str(rec))

    # ---------------- T8 换位中断与续办 ----------------
    print("T8 换位中断续办：保留已写分片，重复续办只换一次")
    reset_all(); wait_synced()
    write_swap_sample()
    time.sleep(0.3)
    _, st0 = call("GET", "/status")
    baseline_ready = ready_key_set(st0)
    rv_before = mock_state()["resourceVersion"]

    # interruptAfter=2：临时片 ADDED + 首次写完原分片 A 之后中断
    code, rnd = call("POST", "/mock/swap/start",
                     {"shardA": "orders-shard-0", "shardB": "orders-shard-1",
                      "indexA": 0, "indexB": 1, "interruptAfter": 2})
    check("T8 首轮返回 interrupted 且停在第 2 步",
          code == 200 and rnd["status"] == "interrupted" and rnd["nextStep"] == 2,
          str(rnd.get("status")))
    mst = mock_state()
    check("T8 已写分片保留（临时片在、片 A 已改、片 B 未动）",
          "orders-swap-tmp" in mst["shards"]
          and mst["shards"]["orders-shard-0"]["endpoints"][0]["addresses"] == ["127.0.0.4"]
          and [e["addresses"][0] for e in mst["shards"]["orders-shard-1"]["endpoints"]]
              == ["127.0.0.3", "127.0.0.4"],
          str(shard_endpoint_pairs(mst)))
    time.sleep(0.5)
    _, st_mid = call("GET", "/status")
    check("T8 中断态合并 Ready 与基线一致（NotReady/Ready 不漂移）",
          ready_key_set(st_mid) == baseline_ready)
    # 锁：两片+临时片拒绝普通改/删；其他分片照常
    code_locked = [
        call("POST", "/mock/shard", {
            "name": "orders-shard-0",
            "endpoints": [{"addresses": ["127.0.0.9"],
                           "conditions": {"ready": True}}],
            "ports": [{"port": port, "protocol": "TCP"}]})[0],
        call("POST", "/mock/remove", {"name": "orders-swap-tmp"})[0],
        call("POST", "/mock/remove", {"name": "orders-shard-1"})[0],
    ]
    check("T8 换位期间两片+临时片只接受本轮修改（409 x3）",
          code_locked == [409, 409, 409], str(code_locked))
    code_other, _ = call("POST", "/mock/shard", {
        "name": "orders-shard-2",
        "endpoints": [{"addresses": ["127.0.0.9"], "conditions": {"ready": True}}],
        "ports": [{"port": port, "protocol": "TCP"}]})
    check("T8 其他分片照常编辑", code_other == 200)
    code_other, _ = call("POST", "/mock/remove", {"name": "orders-shard-2"})
    check("T8 其他分片照常删除", code_other == 200)
    code, _ = call("POST", "/mock/swap/start",
                   {"shardA": "orders-shard-0", "shardB": "orders-shard-1",
                    "indexA": 1, "indexB": 0})
    check("T8 一轮未结束不能再开新轮（409）", code == 409)
    # 中断期间工单照常转发
    code, body = order("T8-DURING")
    check("T8 中断期间工单照常 200", code == 200, str(body.get("gateway")))

    # 续办：完成剩余两步
    code, r1 = call("POST", "/mock/swap/resume", {})
    check("T8 续办完成 done", code == 200 and r1["status"] == "done"
          and r1["nextStep"] == 4, str(r1.get("status")))
    check("T8 全轮仍是四个事件且不变量全程成立",
          len(r1["events"]) == 4 and all(e["invariantHeld"] for e in r1["events"]))
    rv_after_first = mock_state()["resourceVersion"]
    check("T8 续办确实推进了 RV", rv_after_first > rv_before)
    # 重复续办：no-op，不产生新事件/RV
    code, r2 = call("POST", "/mock/swap/resume", {})
    rv_after_second = mock_state()["resourceVersion"]
    check("T8 重复续办 no-op 且 RV 不变",
          code == 200 and r2["noop"] is True and rv_after_second == rv_after_first
          and len(r2["events"]) == 4,
          f"rv {rv_after_first} -> {rv_after_second}")
    time.sleep(0.5)
    _, st2 = call("GET", "/status")
    check("T8 终态合并 Ready 与本轮基线一致",
          ready_key_set(st2) == baseline_ready)
    mst = mock_state()
    check("T8 临时分片已清", "orders-swap-tmp" not in mst["shards"])
    pairs = shard_endpoint_pairs(mst)
    check("T8 端点互换落位",
          pairs["orders-shard-0"][0] == ("127.0.0.4", False)
          and pairs["orders-shard-1"][1] == ("127.0.0.1", True), str(pairs))
    rec = records()
    check("T8 中断期间的工单后端确实实收",
          any("T8-DURING" in v for v in rec.values()), str(rec))
    reset_all()

    print("\n".join(RESULTS))
    print(f"\n合计: PASS={PASS} FAIL={FAIL}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
