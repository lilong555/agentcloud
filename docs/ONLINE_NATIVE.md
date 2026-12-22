# 原生 ThunderAgent 与在线沙箱的生命周期联动

[多用户双轮实机对照](ONLINE_FIELD.md)使用整机逻辑容量和共享配额分别测量收益频率、首个工具参数延迟及完整任务吞吐。下文的 320 Token 实验用于定位机制生效条件。

**在 320 Token 的受控逻辑上限下，沙箱反馈让一个原本要等待约 10 秒的请求直接获得准入。** 该请求从 Go 派发到首段正文用时由 10.505 秒降至 0.599 秒。上限为 8,192 Token 时，两组都能直接放行。每个组合只有一条竞争请求，结论针对准入机制。

[实机运行 50973003353](https://github.com/lilong555/agentcloud/actions/runs/50973003353) · [运行源码 e2fc0db](https://github.com/lilong555/agentcloud/commit/e2fc0dbf085201904a5587d03636aad5a3c604eb) · [原生回执与请求记录](evidence/online-turn/native-50973003353/summary.json) · [vLLM 对账](evidence/online-turn/native-50973003353/audit.json) · [Runner 清理](evidence/online-turn/native-50973003353/runner-cleanup.json)

## 准入与首段正文

竞争请求的输入固定为 172 Token。四次请求都在沙箱等待容量时派发，Rust 准入等待计入首段正文耗时。最后一列用正文到达时间减去沙箱就绪时间，负值表示提前收到正文。

| 逻辑上限 | 调度 | Rust 准入等待 | 派发至首段正文 | 首段正文相对沙箱就绪 |
|---:|---|---:|---:|---:|
| 8,192 | D 独立 | 0.188 ms | 0.991 s | −4.368 s |
| 8,192 | E 联动 | 0.183 ms | 0.982 s | −8.349 s |
| 320 | D 独立 | 10,001.959 ms | 10.505 s | +5.548 s |
| 320 | E 联动 | 0.203 ms | 0.599 s | −4.255 s |

首个会话已有 180 个输入和 32 个输出 Token。D 在等待用户时保留 212 个额度，连同新请求共需 384，超过 320。E 收到有效空闲信号后将 212 按 0.1 倍向下取整为 21，同一请求只需 193。小上限下仅 D 观测到该请求进入原生等待队列，等待时长与 10 秒超时恢复参数吻合。这里的 320 是为触发调度分支而设置的逻辑上限，远端推理服务的显存和上下文配置保持不变。

| 主会话时间线 | D 逻辑 Token | E 逻辑 Token |
|---|---:|---:|
| 首次生成完成 | 212 | 212 |
| 已交付整轮，等待用户 | 212 | 21 |
| MEMORY 挂起完成 | 212 | 0 |
| 沙箱仍挂起，回访请求正在推理 | 170 | 170 |
| 回访生成完成，尚未恢复 | 202 | 0 |
| 工具触发恢复，正常运行 | 202 | 202 |

两种容量下都取得了相同的记账序列。回访正在推理时，E 的快照同时报告 `state=SUSPENDED` 和 `execution_multiplier=0`，原生 `Reasoning` 阶段仍按 170 Token 全额记账。生成结束后，只有 `Acting` 重新获得折扣。

四批共 20 次模型调用，12 次普通请求、8 次 FINAL，预检另计。每批 806 个输入和 160 个输出 Token，全部与服务端计数匹配。20 次均达到 32 Token 输出上限。前缀缓存查询 3,224 Token、命中 0，抢占 0 次。四次挂起期间的写入都被拦截，四次恢复均通过内存核验和旧代次拒绝检查。12 个 Actor、16 个 Tag 均有删除或已不存在回执，每批原生绑定归零。

### 证据范围

[联通检查 50969366096](https://github.com/lilong555/agentcloud/actions/runs/50969366096)完成 8 次请求，其中竞争请求带有 FINAL 标记，仅用于验证链路。[运行 50971147796](https://github.com/lilong555/agentcloud/actions/runs/50971147796)完成 20 次请求并清理，摘要缺少 `program_present` 字段，离线审计失败。以上两次均排除在表格之外。表中结果来自独立完整复验。采样等待状态生效后才推进下一步，测量范围为固定步骤下的单次请求。常规流量中的端到端吞吐与 SLO 达标率仍需独立评估。

## 执行路径

```mermaid
flowchart LR
    H[外置 Harness] -->|模型请求与轮次边界| G[Go Coordinator]
    G -->|受信绑定与模型请求| D[Dynamo Frontend]
    D --> T[ThunderAgent Rust 准入器]
    T --> W[受限 Token Worker]
    W -->|HTTPS 与 SSE| Q[Ascend Qwen4]
    H -->|工具请求| G
    G -->|准入、排空和恢复| S[gVisor MEMORY]
    S -->|UID、快照与工具回执| G
    G -->|仅联动组发送状态| T
    T -->|准入记录与逻辑预算| G
```

主基线 D 与联动组 E 都使用带 AgentCloud 执行接口的原生 Dynamo 构建。两组都由 ThunderAgent 决定推理准入，都在沙箱有排队压力时提前回收完整轮次后的空闲 Actor。首次排队时允许已取得可信 UID 的会话先推理。用户回访时可在挂起状态下完成推理，工具请求仍需等待真实恢复。Go 读取原生准入回执与预算快照，沙箱回收仍按真实沙箱排队和轮次状态决定。

| 路径 | 独立调度 D | 生命周期联动 E |
|---|---|---|
| 绑定与代次 | 绑定 Actor，恢复时轮换租约 | 相同 |
| 推理中 | 当前上下文全额计入 | 相同 |
| ACTING 普通准入 | 固定权重 1 | 全额乘以已生效的沙箱状态系数 |
| 轮次结束后等待用户 | 全额 | `PARKED`，系数 0.1 |
| 已提交 MEMORY 快照、Actor 挂起 | 全额 | `SUSPENDED`，系数 0 |
| 恢复保护及恢复后的正常运行 | 全额 | 全额 |
| 原生超时恢复 | 保留原生指数衰减分支 | 相同，叠加状态系数 |

[原生记账逻辑](../integrations/dynamo/files/lib/router-plugins/builtin/src/thunderagent/request_classifier/scheduler.rs)按 Program 的阶段和生命周期计算预算。普通准入使用固定基础权重。原生的超时恢复路径使用衰减后的用量选择 Worker，本次配置半衰期 1 秒、恢复超时 10 秒、每 Program 缓冲 0。和[早期 Python 准入数据](ONLINE_WORKLOADS.md)分开解读。旧 I、C、J 仅对照固定 TTL、压力回收与首次推理并行。

### 生命周期和身份约束

1. 外置 Harness 交付完整轮次、确认依赖 Actor 的后台工作结束后声明 `idle-window START`。控制器检查已认领模型结果、工具回执水位与当前代次。有效空闲窗口触发 `PARKED`，用户到达时发送 `END`。单次模型调用完成不会自动开启跨轮窗口。
2. 轮间空闲 TTL 为 30 秒。竞争时，控制器从已空闲至少 1 秒的候选中回收最早进入空闲的 Actor。挂起仍经过排空和快照提交。挂起中的回访推理要求 manifest、Actor UID、快照代次与回执水位一致。
3. 绑定覆盖租户、工作区、会话、Actor UID 和执行代次。首次 Create 被拒且缺少 UID 时，原生路径等待已核验身份。推理请求携带内部路由 ID、租约与尝试 ID。外置 Harness 只能看到[受限快照](../internal/control/http.go)。恢复后用旧代次的注册凭证重新查询，应得到 `409 stale_generation`。
4. [反馈策略](../integrations/dynamo/files/lib/router-plugins/builtin/src/thunderagent/request_classifier/execution_feedback.rs)在状态稳定 250 毫秒后允许降权。控制面每 2 秒刷新，默认有效期 5 秒，过期回到全额。推理中的扣费由程序阶段决定，核验时同时检查 `phase`、`lifecycle`、`baseline_tokens` 与 `logical_budget_tokens`。
5. 最后一次推理显式标记 `terminal_turn`，由原生 FINAL 路径退休 Program。已退休的回执保留原代次，单独唤醒沙箱不会重建推理绑定。只有新的持久推理请求会重新申请租约。

## 验收设计

[运行器](../bench/online/native.py)在 GitHub Actions x86 Ubuntu 24.04 上使用两个真实槽位、三个会话、PostgreSQL、Go Coordinator 与 gVisor MEMORY。主会话保留 16 MiB 内存探针，另一个 Actor 占据第二个槽位。第三个会话请求沙箱，触发真实容量拒绝和压力回收。随后主会话在挂起状态下回访。一次受控写入检查关闭的工具门，恢复后核对原 Actor 的进程 ID、随机标记、堆摘要与语法树身份。

推理经[受限 Worker](../bench/online/native_worker.py)发往已有的 Qwen4-35B-A3B 服务。固定使用 HumanEval 的第 0、1、2、6 题，输入来自服务端同模板预分词。Dynamo 通过 `nvext.token_data` 接收真实 Token ID，Worker 只接受冻结清单中的完整序列。返回流带有原始 Token ID 和服务端解码正文。对账逐次核对正文摘要、输入和输出数量、结束原因和原生准入尝试 ID。温度为 0，关闭思考，每次最多生成 32 Token。题目用于检查推理和状态传播，任务正确率另见[可执行答案实验](ONLINE_WORKLOADS.md)。

每组 5 次调用，包含 3 次普通推理和 2 次 FINAL。竞争请求固定为第三个会话首次发出的普通请求。两个上限分别对应 512 和 20 个 16 Token 逻辑块，分别按 D→E、E→D 运行。小上限专门构造准入边界。物理 KV 仍由远端 vLLM 管理，前缀缓存沿用服务配置。Dynamo Worker 未接入远端 KV 事件。每格一次，只解释链路与机制，生产并发容量、缓存命中提升和吞吐收益需要独立证据。

## 复现与核验

[实机工作流](../.github/workflows/online-turn.yml)的 `native` 阶段只在实验分支执行。启用 `--turn-idle-ttl=30s`、`--external-queued-inference` 和 `--external-suspended-inference`。模型地址指向本机 Dynamo Frontend，控制地址指向同一主机的已认证控制端口，远端模型密钥只提供给受限 Worker。实验的 `--enable-experiment-controls` 用于选择控制器的 D、E 两组。在正常在线模式下，配置原生桥且省略实验组即启用状态反馈。

- [原生构建](https://github.com/lilong555/agentcloud/actions/runs/50967199893)使用 [Dynamo 锁定源及补丁](../integrations/dynamo/manifest.json)。工作流校验构建来源、补丁文件、wheel 与已安装原生扩展的摘要。制品过期时可用 [wheel 工作流](../.github/workflows/kv-event-wheel.yml)按相同清单重建，固定新构建的运行号与提交。
- 输入通过预分词服务获取，服务端只接收已公开的固定题目。下列命令从仓库根目录生成输入清单。运行器核验清单摘要和各题长度，原文与生成答案都留在实验环境。
- `AGENTCLOUD_ONLINE_IDS` 是下列命令生成的 JSON。`AGENTCLOUD_ONLINE_QWEN4` 是 HTTPS v1 基址与访问凭据组成的二元 JSON 数组。两项仅供运行时注入，工作流使用 `[online-native]` 提交标记触发，原生前端预检通过后才分配沙箱。
- [观测脚本](../bench/online/observe.py)在推理服务所在机器只读采样。对照结束后按请求数、输入和输出 Token 数与结束原因匹配计数窗口。计数不一致的窗口保留为全局观测。

```bash
set -euo pipefail
umask 077
mkdir -p artifacts/online-private
python3 -m bench.online.workloads --fetch
python3 -m bench.online.native_worker inputs |
  ssh -T cannlab "python3 -c '$(cat bench/online/tokenize.py)' --ids" \
  > artifacts/online-private/ids.json
```

`GET /v1/sessions/{id}/native` 返回按租户鉴权的快照。控制器以模型尝试 ID 关联 Rust 准入历史，再用 Worker 收到的模型用量与正文摘要检查唯一性。准入等待从 Rust 分类器接收请求计到放行，控制器首片段从 Go 选中请求计到收到第一段非空正文。沙箱就绪则由真实准入回执单独计时。

直接运行 `python3 -m unittest discover -s tests/tooling -p test_online_native.py` 可复核仓库内的分组、预算、时间与清理分母。完整复算使用原始 Actions 制品和独立服务采样，两者的摘要见[归档清单](evidence/online-turn/native-50973003353/SHA256SUMS)。在仓库根目录将 `ARCHIVE` 指向这两个文件所在的目录。

```bash
ID=50973003353
E="$PWD/docs/evidence/online-turn/native-$ID"
(cd "$ARCHIVE" && sha256sum -c "$E/SHA256SUMS")
mkdir -p artifacts
unzip -qn "$ARCHIVE/online-turn-native.zip" -d "artifacts/native-$ID"
gzip -dc "$ARCHIVE/qwen-$ID.jsonl.gz" > "artifacts/qwen-$ID.jsonl"
python3 -m bench.online.native_audit "artifacts/native-$ID" \
  --metrics "artifacts/qwen-$ID.jsonl" --out "artifacts/native-$ID-joined.json"
cmp "$E/summary.json" "artifacts/native-$ID/native/summary.json"
cmp "$E/audit.json" "artifacts/native-$ID-joined.json"
```
