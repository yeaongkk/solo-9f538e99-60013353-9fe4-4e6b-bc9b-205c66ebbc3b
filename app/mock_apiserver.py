"""模拟 Kubernetes API Server 上的 EndpointSlice List/Watch。

只实现本演练需要的最小子集：
  GET  /apis/discovery.k8s.io/v1/namespaces/default/endpointslices?resourceVersion=<rv>
        List：返回当时全量分片，resourceVersion 为最新全局 RV。
  GET  .../endpointslices?watch=true&resourceVersion=<rv>
        Watch：从 rv 续接，逐条推 JSON 事件流；rv 过旧返回 410。

控制面（由发布入口的网页经网关代理调用）：
  POST /control/shard           写入/覆盖一个分片（发出对应的 MODIFIED 事件；每片最多 2 个端点）
  POST /control/remove          删除一个分片（DELETED 事件）
  POST /control/disconnect      断开当前 Watch 连接（断线，RV 仍可续接）
  POST /control/trigger-410     使旧 RV 作废并断开 Watch，强制客户端重列
  POST /control/relist-delay    给下一次（及后续）List 增加人为延迟
  POST /control/reset           恢复初始状态
  GET  /control/state           查询当前状态（含换位轮次）
  GET  /control/swap/sample     换位演练样例：同端口、四个不同地址的两个满分片
  POST /control/swap/start      开始一轮换位（可带 interruptAfter 在指定步数后模拟中断）
  POST /control/swap/resume     续办当前中断的换位轮次（重复调用为 no-op，不产生新事件）

换位（swap）语义：
  值班员从两个满分片（各 2 个端点）各选一个端点互换。只接受“端口相同且四个地址
  各不相同”的两片。每片最多 2 个端点，最多借用一个临时分片 orders-swap-tmp，
  换完立即删除。所有写操作仍走 _emit -> Watch 逐片发布；每条换位事件前后，合并后的
  端点集合与 Ready 状态必须与本轮基线完全一致（dry-run 预检 + 执行期逐事件校验）。
"""
from __future__ import annotations

import asyncio
import copy
import json
import os
import time
from typing import Any, Dict, List, Optional, Set, Tuple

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

# ---------------------------------------------------------------------------
# 换位（swap）演练状态
# ---------------------------------------------------------------------------
# 每个分片最多放几个端点（真实 EndpointSlice 上限是 100，演练收紧到 2）
MAX_ENDPOINTS_PER_SLICE = 2
# 换位期间最多借用一个临时分片，换完即删
TMP_SLICE_NAME = "orders-swap-tmp"
# 换位轮次状态机：running -> (interrupted ->) done；校验失败 -> aborted
SWAP_TERMINAL = {"done", "aborted"}

# 当前换位轮次；终态轮次保留在内存里供网页展示，reset 时清空
swap_round: Optional[Dict[str, Any]] = None
swap_seq: int = 0


def _swap_sample_from_env() -> Dict[str, Dict[str, Any]]:
    """换位样例：两个满分片，同端口、四个不同地址（3 Ready + 1 NotReady）。

    四个地址都指向真实 HTTP 后端，样例写入后可直接用④区试单。
    """
    hosts = [
        os.environ.get("SWAP_SAMPLE_HOST_1", "backend-a"),
        os.environ.get("SWAP_SAMPLE_HOST_2", "backend-b"),
        os.environ.get("SWAP_SAMPLE_HOST_3", "backend-c"),
        os.environ.get("SWAP_SAMPLE_HOST_4", "backend-d"),
    ]
    ports = [int(os.environ.get("SWAP_SAMPLE_PORT", "8000"))] * 4
    readies = [True, True, True, False]

    def ep(i: int) -> Dict[str, Any]:
        return {"addresses": [hosts[i]], "conditions": {"ready": readies[i]}}

    port = ports[0]
    ports_block = [{"port": port, "protocol": "TCP"}]
    return {
        "orders-shard-0": {"endpoints": [ep(0), ep(1)], "ports": ports_block},
        "orders-shard-1": {"endpoints": [ep(2), ep(3)], "ports": ports_block},
    }


def _slice_ports(obj: Dict[str, Any]) -> List[int]:
    return [int(p["port"]) for p in obj.get("ports", []) if p.get("port")]


def _endpoint_address(ep: Dict[str, Any]) -> str:
    return ep["addresses"][0]


def _merged_signature(slice_objs: Dict[str, Dict[str, Any]]) -> List[Tuple[str, int, bool]]:
    """若干分片的合并签名：排序后的 (ip, port, ready) 列表。

    与网关 tracker 的合并规则一致：同一 (IP, port) 在任一分片 Ready 即 Ready。
    """
    merged: Dict[Tuple[str, int], bool] = {}
    for obj in slice_objs.values():
        default_ports = _slice_ports(obj)
        for ep in obj.get("endpoints", []):
            ready = bool(ep.get("conditions", {}).get("ready", False))
            ep_ports = [
                int(p["port"]) for p in ep.get("ports", []) if p.get("port")
            ] or default_ports
            for ip in ep.get("addresses", []):
                for port in ep_ports:
                    key = (ip, port)
                    merged[key] = merged.get(key, False) or ready
    return sorted((ip, port, ready) for (ip, port), ready in merged.items())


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
        prev = shards.get(slice_name)
        if prev is not None:
            # DELETED 事件也要盖上“删除发生时”的新全局 RV：否则 tracker 的
            # applied RV 会回退到对象旧 RV，断线重连按 RV 回放时会漏掉这条删除。
            obj = dict(prev)
            obj["metadata"] = {**prev["metadata"], "resourceVersion": str(rv)}
        else:
            obj = _slice_object(slice_name, {**(body or {}), "_rv": rv})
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
def _swap_locked_names() -> Set[str]:
    """换位轮次期间只接受本轮修改的分片名（两片 + 临时片）。"""
    if swap_round and swap_round["status"] not in SWAP_TERMINAL:
        return {swap_round["shardA"], swap_round["shardB"], TMP_SLICE_NAME}
    return set()


def _guard_swap_lock(name: str) -> Optional[JSONResponse]:
    locked = _swap_locked_names()
    if name in locked:
        return JSONResponse(
            status_code=409,
            content={
                "ok": False,
                "error": (
                    f"分片 {name} 正处于换位轮次 "
                    f"{swap_round['roundId']} 中，只接受本轮换位操作；"
                    "其他分片可照常编辑，或先续办/重置本轮"
                ),
                "roundId": swap_round["roundId"],
                "roundStatus": swap_round["status"],
            },
        )
    return None


@app.post("/control/shard")
async def put_shard(payload: Dict[str, Any]) -> JSONResponse:
    name = payload.get("name")
    if not name:
        return JSONResponse(status_code=422, content={"ok": False, "error": "name is required"})
    endpoints = payload.get("endpoints", [])
    if len(endpoints) > MAX_ENDPOINTS_PER_SLICE:
        return JSONResponse(
            status_code=422,
            content={
                "ok": False,
                "error": (
                    f"每个分片最多 {MAX_ENDPOINTS_PER_SLICE} 个端点，"
                    f"本次提交 {len(endpoints)} 个"
                ),
            },
        )
    lock_resp = _guard_swap_lock(name)
    if lock_resp is not None:
        return lock_resp
    async with state_lock:
        existed = name in shards
        new_rv = await _emit("MODIFIED" if existed else "ADDED", name, payload)
    return JSONResponse({"ok": True, "resourceVersion": new_rv})


@app.post("/control/remove")
async def remove_shard(payload: Dict[str, Any]) -> JSONResponse:
    name = payload["name"]
    lock_resp = _guard_swap_lock(name)
    if lock_resp is not None:
        return lock_resp
    async with state_lock:
        if name not in shards:
            return JSONResponse(
                status_code=404, content={"ok": False, "error": "shard not found"}
            )
        new_rv = await _emit("DELETED", name, None)
        shards.pop(name, None)
    return JSONResponse({"ok": True, "resourceVersion": new_rv})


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
    global gone_below, relist_delay, epoch, force_gone_pending, swap_round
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
        swap_round = None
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
            "swapRound": copy.deepcopy(swap_round),
            "maxEndpointsPerSlice": MAX_ENDPOINTS_PER_SLICE,
            "tmpSliceName": TMP_SLICE_NAME,
            "serverTime": time.time(),
        }


# ---------------------------------------------------------------------------
# 换位（swap）演练
# ---------------------------------------------------------------------------
def _error(status: int, message: str, **extra: Any) -> JSONResponse:
    body: Dict[str, Any] = {"ok": False, "error": message}
    body.update(extra)
    return JSONResponse(status_code=status, content=body)


def _build_swap_plan(
    shard_a_name: str,
    shard_b_name: str,
    idx_a: int,
    idx_b: int,
) -> Tuple[Optional[JSONResponse], Optional[Dict[str, Any]]]:
    """校验并构建换位计划。返回 (错误响应, 计划)，二者恰有一个非空。"""
    if swap_round and swap_round["status"] not in SWAP_TERMINAL:
        return (
            _error(
                409,
                f"已有进行中的换位轮次 {swap_round['roundId']}"
                f"（状态 {swap_round['status']}），请先续办或重置",
                roundId=swap_round["roundId"],
                roundStatus=swap_round["status"],
            ),
            None,
        )
    if shard_a_name == shard_b_name:
        return _error(422, "换位必须选择两个不同的分片"), None
    if shard_a_name == TMP_SLICE_NAME or shard_b_name == TMP_SLICE_NAME:
        return _error(422, f"{TMP_SLICE_NAME} 是换位专用临时分片，不能作为源分片"), None
    obj_a = shards.get(shard_a_name)
    obj_b = shards.get(shard_b_name)
    if obj_a is None or obj_b is None:
        return _error(422, f"分片不存在：{shard_a_name if obj_a is None else shard_b_name}"), None
    eps_a, eps_b = obj_a["endpoints"], obj_b["endpoints"]
    if len(eps_a) != MAX_ENDPOINTS_PER_SLICE or len(eps_b) != MAX_ENDPOINTS_PER_SLICE:
        return (
            _error(
                422,
                f"只处理两个满分片（各 {MAX_ENDPOINTS_PER_SLICE} 个端点），"
                f"当前 {shard_a_name}={len(eps_a)} 个、{shard_b_name}={len(eps_b)} 个",
            ),
            None,
        )
    if not (0 <= idx_a < len(eps_a)) or not (0 <= idx_b < len(eps_b)):
        return _error(422, "选中的端点下标越界"), None
    ports_a, ports_b = _slice_ports(obj_a), _slice_ports(obj_b)
    if not ports_a or ports_a != ports_b or len(set(ports_a)) != 1:
        return _error(422, f"两片端口必须相同且各只有一种端口：{ports_a} vs {ports_b}"), None
    addresses = [_endpoint_address(ep) for ep in eps_a + eps_b]
    if len(set(addresses)) != len(addresses):
        return _error(422, f"四个地址必须各不相同：{addresses}"), None
    if any(len(ep.get("addresses", [])) != 1 for ep in eps_a + eps_b):
        return _error(422, "演练限制：每个端点只能有一个地址"), None
    if TMP_SLICE_NAME in shards:
        return _error(409, f"临时分片 {TMP_SLICE_NAME} 已存在，请先重置或清理"), None

    pick_a = copy.deepcopy(eps_a[idx_a])
    pick_b = copy.deepcopy(eps_b[idx_b])
    # 互换后的两片（端点在片内的相对位置随选中下标交换，其余端点不动）
    new_eps_a = [copy.deepcopy(ep) for ep in eps_a]
    new_eps_b = [copy.deepcopy(ep) for ep in eps_b]
    new_eps_a[idx_a] = copy.deepcopy(pick_b)
    new_eps_b[idx_b] = copy.deepcopy(pick_a)

    # 四步换位。关键：临时片先借放 A 自己被换走的端点，使整个过程中每个端点
    # 始终至少有一个带原 Ready 标记的副本，合并签名（端点集合 + Ready）逐事件不变。
    plan = {
        "shardA": shard_a_name,
        "shardB": shard_b_name,
        "indexA": idx_a,
        "indexB": idx_b,
        "port": ports_a[0],
        "steps": [
            {"op": "put", "name": TMP_SLICE_NAME,
             "endpoints": [copy.deepcopy(pick_a)], "ports": obj_a["ports"],
             "desc": f"临时分片 {TMP_SLICE_NAME} 借放 {shard_a_name} 被换走的端点"},
            {"op": "put", "name": shard_a_name,
             "endpoints": new_eps_a, "ports": obj_a["ports"],
             "desc": f"改写 {shard_a_name}：选中端点换成 {shard_b_name} 的端点"},
            {"op": "put", "name": shard_b_name,
             "endpoints": new_eps_b, "ports": obj_b["ports"],
             "desc": f"改写 {shard_b_name}：选中端点换成 {shard_a_name} 的端点（原副本收回）"},
            {"op": "remove", "name": TMP_SLICE_NAME,
             "endpoints": None, "ports": None,
             "desc": f"删除临时分片 {TMP_SLICE_NAME}，换位完成"},
        ],
    }
    return None, plan


def _dry_run_swap(plan: Dict[str, Any]) -> Tuple[bool, str]:
    """按计划在内存副本上预演四步，断言每一步前后合并签名与基线一致。"""
    sim: Dict[str, Dict[str, Any]] = {name: copy.deepcopy(obj) for name, obj in shards.items()}
    baseline = _merged_signature(sim)
    for i, step in enumerate(plan["steps"]):
        before = _merged_signature(sim)
        if before != baseline:
            return False, f"dry-run 第 {i} 步前合并签名已偏离基线"
        if step["op"] == "put":
            sim[step["name"]] = {
                "endpoints": copy.deepcopy(step["endpoints"]),
                "ports": copy.deepcopy(step["ports"]),
            }
        else:
            sim.pop(step["name"], None)
        after = _merged_signature(sim)
        if after != baseline:
            return False, (
                f"dry-run 第 {i} 步（{step['desc']}）后合并签名变化："
                f"{before} -> {after}，基线 {baseline}"
            )
    return True, "dry-run 通过：四步前后合并端点及 Ready 状态均与基线一致"


async def _run_swap_steps_locked(round_obj: Dict[str, Any]) -> None:
    """执行轮次计划中 nextStep 起的剩余步骤（调用方持有 state_lock）。

    每一步：先快照合并签名 -> 发 Watch 事件 -> 再快照，与本轮基线比对。
    interruptAfter 命中时把轮次置为 interrupted 并停手，已写分片原样保留。
    """
    plan = round_obj["plan"]
    baseline = [tuple(item) for item in round_obj["baselineSignature"]]
    while round_obj["nextStep"] < len(plan["steps"]):
        step_no = round_obj["nextStep"]
        step = plan["steps"][step_no]
        before = _merged_signature(shards)
        if before != baseline:
            round_obj["status"] = "aborted"
            round_obj["finishedAt"] = time.time()
            round_obj["abortReason"] = f"第 {step_no} 步前合并签名偏离基线：{before}"
            return
        if step["op"] == "put":
            body = {"endpoints": step["endpoints"], "ports": step["ports"]}
            existed = step["name"] in shards
            new_rv = await _emit("MODIFIED" if existed else "ADDED", step["name"], body)
        else:
            new_rv = await _emit("DELETED", step["name"], None)
            shards.pop(step["name"], None)
        after = _merged_signature(shards)
        event_record = {
            "step": step_no,
            "rv": new_rv,
            "op": step["op"],
            "shard": step["name"],
            "desc": step["desc"],
            "mergedBefore": before,
            "mergedAfter": after,
            "invariantHeld": after == baseline,
        }
        round_obj["events"].append(event_record)
        if after != baseline:
            round_obj["status"] = "aborted"
            round_obj["nextStep"] = step_no + 1
            round_obj["finishedAt"] = time.time()
            round_obj["abortReason"] = (
                f"第 {step_no} 步（{step['desc']}）后合并签名偏离基线：{before} -> {after}"
            )
            return
        round_obj["nextStep"] = step_no + 1
        # 模拟中断：在第 interruptAfter 个换位事件写完后停手（已写分片保留）
        if round_obj.get("interruptAfter") and len(round_obj["events"]) == round_obj["interruptAfter"]:
            round_obj["status"] = "interrupted"
            round_obj["interruptedAt"] = time.time()
            return
    round_obj["status"] = "done"
    round_obj["finishedAt"] = time.time()


@app.get("/control/swap/sample")
async def swap_sample() -> Dict[str, Any]:
    sample = _swap_sample_from_env()
    return {
        "ok": True,
        "maxEndpointsPerSlice": MAX_ENDPOINTS_PER_SLICE,
        "tmpSliceName": TMP_SLICE_NAME,
        "shards": sample,
        "hint": "两个满分片：同端口、四个不同地址（3 Ready + 1 NotReady），写入后可直接试单",
    }


@app.post("/control/swap/start")
async def swap_start(payload: Dict[str, Any]) -> JSONResponse:
    global swap_round, swap_seq
    shard_a_name = payload.get("shardA")
    shard_b_name = payload.get("shardB")
    idx_a = int(payload.get("indexA", 0))
    idx_b = int(payload.get("indexB", 0))
    # 模拟中断：在第 N 个换位事件（即首次写完原分片 A 之后，N=2）停手
    interrupt_after = payload.get("interruptAfter")
    if interrupt_after is not None:
        try:
            interrupt_after = int(interrupt_after)
        except (TypeError, ValueError):
            return _error(422, "interruptAfter 必须是正整数")
        if interrupt_after <= 0:
            return _error(422, "interruptAfter 必须是正整数")

    async with state_lock:
        err, plan = _build_swap_plan(shard_a_name, shard_b_name, idx_a, idx_b)
        if err is not None:
            return err
        assert plan is not None
        ok, dry_msg = _dry_run_swap(plan)
        if not ok:
            return _error(409, f"换位预检失败，未做任何写入：{dry_msg}")
        swap_seq += 1
        round_obj = {
            "roundId": f"swap-{swap_seq}",
            "status": "running",
            "startedAt": time.time(),
            "shardA": plan["shardA"],
            "shardB": plan["shardB"],
            "indexA": plan["indexA"],
            "indexB": plan["indexB"],
            "interruptAfter": interrupt_after,
            "nextStep": 0,
            "baselineSignature": _merged_signature(shards),
            "plan": plan,
            "events": [],
            "dryRun": dry_msg,
        }
        swap_round = round_obj
        await _run_swap_steps_locked(round_obj)
        return JSONResponse(
            status_code=200,
            content={
                "ok": True,
                "roundId": round_obj["roundId"],
                "status": round_obj["status"],
                "nextStep": round_obj["nextStep"],
                "totalSteps": len(plan["steps"]),
                "baselineSignature": round_obj["baselineSignature"],
                "events": round_obj["events"],
                "dryRun": dry_msg,
            },
        )


@app.post("/control/swap/resume")
async def swap_resume() -> JSONResponse:
    async with state_lock:
        if swap_round is None:
            return _error(404, "没有可续办的换位轮次，请先开始一轮换位")
        if swap_round["status"] == "interrupted":
            await _run_swap_steps_locked(swap_round)
        # running/done/aborted 下重复续办都是 no-op：不写任何分片、不产生新 RV
        return JSONResponse(
            status_code=200,
            content={
                "ok": True,
                "roundId": swap_round["roundId"],
                "status": swap_round["status"],
                "nextStep": swap_round["nextStep"],
                "totalSteps": len(swap_round["plan"]["steps"]),
                "noop": swap_round["status"] != "done" or swap_round["nextStep"] >= len(
                    swap_round["plan"]["steps"]
                ),
                "events": swap_round["events"],
            },
        )


@app.get("/healthz")
async def healthz() -> Dict[str, str]:
    return {"status": "ok"}
