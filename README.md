# EndpointSlice 选路演练：发布入口 → Kubernetes Service 的 Ready 后端

用 FastAPI 搭的单 Service 演练环境，模拟「发布入口把工单交给 Service 的就绪后端」这一链路，
重点演练 EndpointSlice 分片、Watch 断线续接、410 重列、重列期间选路到期 503 且事后不补发，
以及**值班员在两个满分片之间做端点换位（swap）**。

## 组件

| 组件 | 模块 | 职责 |
| --- | --- | --- |
| `mock-apiserver` | `app/mock_apiserver.py` | 模拟 kube-apiserver 的 EndpointSlice List/Watch；支持改分片、断 Watch、触发 410、拖慢重列、换位轮次编排 |
| `backend-a` ~ `backend-d` | `app/backend.py` | 四个真实 HTTP 后端，各自落库实收工单，提供 `/records` 查询（换位样例的四个不同地址各指一个） |
| `gateway`（发布入口） | `app/gateway.py` + `app/tracker.py` | 维护分片名单、选路转发、重列闸门、503 不补发；换位控制面仅做代理 |
| 演练网页 | `static/index.html` | 改分片 / 断 Watch / 触发 410 + 延迟 / 试单 / 换位演练 / 查看后端实收 |

## 核心语义（与 K8s 行为对齐）

1. **端点身份 = (IP, port)**。同一 `(IP, port)` 出现在多个分片只算一个端点；
   在**任一分片** Ready，合并名单里就是 Ready，可以接单（见 `tracker.py` 的 `_parse_slice` / `_recompute_ready_locked`）。
2. **先 List 后 Watch**。List 拿到完整分片名单与最新 `resourceVersion`（RV），再从该 RV 开 Watch。
3. **断线从最后已应用的 RV 续接，不重列**。Watch 流断开（含模拟断网、半开连接看门狗）后，
   用 tracker 内存里「最后一个已成功应用事件」的 RV 重新 Watch，期间积压事件由 mock 的 history 回放。
4. **410 立即重列**。RV 过期（`trigger-410` 或 reset）后，下一次 Watch 收到 HTTP 410，
   tracker 放弃增量、重新走完整 List；重列期间 `relisting=true` 且清掉「名单可用」信号。
5. **重列期间新单等完整名单，到期 503，绝不补发**。
   工单在网关只活到选路结束：等名单超时直接 503，单据内容不缓存、不入队，重列完成后也不会重发。
6. **已转发的工单照常等回执**。选路完成后转发动作不受重列影响，后端慢处理时网关一直等响应（测试 T6）。
7. **RV 单调递增**。mock 的全局 RV 只增不减，reset 也不回零，并把旧 RV 标记为 Gone，避免跨纪元错读历史。
8. **端点换位（swap）逐片发布，合并名单零漂移**。值班员从两个满分片（各 2 个端点）各选一个端点
   互换，只接受「端口相同且四个地址各不相同」的两片；每片最多 2 个端点，最多借用一个临时分片
   `orders-swap-tmp`，换完立即删除。四步计划全部走普通 Watch 事件：
   ① 临时片借放 A 被换走的端点 → ② 改写片 A → ③ 改写片 B（原端点收回）→ ④ 删临时片。
   每一步前后都对合并签名 `(IP, port, ready)` 做断言（dry-run 预检 + 执行期逐事件校验），
   任一事件前后合并端点集合及 Ready 状态必须与本轮基线完全一致；工单转发完全不受影响。
9. **换位轮次可中断、可续办，且只换一次**。网页可要求在「首次写完原分片 A」后模拟中断：
   已写分片原样保留、轮次状态留在 mock 内存，续办从下一步继续；重复点续办是 no-op，不产生新
   RV/事件。一轮未结束不能再开新轮；轮次期间这两片与临时分片只接受本轮修改（普通写入返回 409），
   其他分片照常编辑，续办后这些改动仍然保留。

## 用 Docker Compose 启动

```bash
docker compose up --build
# 网页：     http://localhost:8080/
# mock API： http://localhost:18080/  （仅排障用）
```

六个服务共用一个镜像，靠启动命令区分；gateway `depends_on` 另外五个服务的 healthcheck 通过后才启动。

### 网页推荐演练路径

1. 打开 `http://localhost:8080/`，确认①区两个 Ready 端点、状态「名单已同步」。
2. **跨分片摘除**：②区把同一后端地址同时写进 `orders-shard-0` / `orders-shard-1`，
   观察合并名单只有一个端点；删掉其中一个分片仍可接单，两个都删则试单返回 503。
3. **断线续接**：③区「断开 Watch」，观察④区日志「从 RV=x 续接」，RV 持续推进、不重列。
4. **重列到期 503**：③区把重列延迟设为 8 秒 → 点「触发 410」→ 立刻在④区提交一个
   选路时限 2 秒的工单，约 2 秒后收到 503；等重列完成后看⑤区，该单号从未出现在任何后端。
5. **已转发单不受影响**：④区后端处理延迟填 3 秒，提交后立刻触发 410，工单仍正常拿到 200 回执。
6. **端点换位（⑥区）**：点「写入换位样例」得到同端口、四个不同地址的两个满分片
   （3 Ready + 1 NotReady，四个地址分别是 backend-a/b/c/d，可直接在④区试单）；
   勾选「模拟中断」后点「开始一轮换位」，观察前两个 Watch 事件后停手、临时片存在且合并名单
   零漂移；此时②区改这两片会收到 409、改其他分片正常、④区工单照常转发；点「续办本轮」
   完成剩余两步、临时片被删；再点一次续办确认 RV 不再变化（只换一次）。
   不勾中断时一轮四步直接完成，事件表里可逐条核对事件前后合并签名一致。

## 本机无 Docker 时的等价跑法（本次实测使用）

```bash
# 依赖装到独立目录，不污染系统 Python
python3 -m pip install --target=/tmp/pylibs -r requirements.txt
PYLIBS=/tmp/pylibs bash scripts/run_local.sh start      # 六进程：18080 网关 / 18081 mock / 127.0.0.1~4:18082 四后端
PYTHONPATH=/tmp/pylibs python3 -I scripts/smoke_test.py
bash scripts/run_local.sh stop
```

> 注：`python3 -I` 隔离模式不读 `PYTHONPATH`；依赖通过 `run_local.sh` 里的 `PYTHONPATH`
> 注入服务进程，冒烟测试本身只用标准库。

## 自动化测试

`scripts/smoke_test.py` 仅用标准库，共 68 个断言，覆盖：

- T1 基线轮询：两后端轮流收单、各自实收记录正确
- T2 跨分片去重与摘除：同 `(IP,port)` 两片只算一个；摘一片仍可接单；全摘 503 且后端无记录
- T3 任一分片 Ready 即接单；全 NotReady 时 503
- T4 断 Watch 后从最后 RV 续接，断线期间变更在重连后正确应用
- T5 410 + 6 秒重列延迟：1.5 秒选路时限的工单在 ~1.5 秒拿到 503；重列完成后核对后端**从未收到**该单
- T6 已转发工单（后端慢处理 2.5 秒）在重列期间照常拿到 200 回执且后端实收
- T7 换位一轮：样例约束（同端口/四地址/每片 2 端点/含 NotReady）、非法输入 422、四事件 RV 单调、
  逐事件合并签名等于基线、临时片借放后清除、端点确实互换、锁与解锁、换位前后工单照常转发
- T8 换位中断续办：首个原分片写完后中断且已写分片保留、中断态名单零漂移、三片 409 而其他分片
  照常、中断期间工单 200、续办完成、重复续办 no-op 且 RV 不变、终态互换落位

## 目录

```
app/mock_apiserver.py   EndpointSlice List/Watch 模拟端 + 控制面（含换位轮次编排）
app/tracker.py          网关侧名单跟踪器（List/Watch/续接/410 重列/重列闸门）
app/gateway.py          FastAPI 入口：/orders、/status、控制面代理（含 /mock/swap/*）、后端记录聚合、静态页
app/backend.py          记录实收工单的 HTTP 后端（a/b/c/d 四个实例）
static/index.html       演练网页（⑥区为换位演练）
scripts/smoke_test.py   端到端冒烟测试（标准库，T1~T8）
scripts/run_local.sh    无 Docker 时的本地六进程启停
docker-compose.yml      六服务编排（mock + 四后端 + 网关）
```

## 简化与边界（未做成完整 K8s）

- 只模拟 EndpointSlice 的 discovery.k8s.io/v1 List/Watch 子集，没有 informer 分页、
  bookmark、protobuf；事件历史保留最近 500 条。
- 端点端口取 slice 级 `ports`（真实 EndpointSlice 还有 endpoint 级端口覆盖，解析代码已兼容但网页不演示）。
- 转发失败（连接错误）返回 502 且同样不重试、不补发；没有实现真实 Service 的会话亲和性。
- 单 uvicorn 进程内的 asyncio 演练，不涉及多副本网关的名单一致性。
- 换位轮次状态保存在 mock 进程内存里，模拟的是「控制面调用中断/页面刷新后续办」；
  mock 进程本身重启不会恢复未完成轮次（reset 后从初始状态重新开始）。
- 演练把每片端点数收紧到 2 个（真实 EndpointSlice 上限 100），由 `/control/shard` 强制校验。
