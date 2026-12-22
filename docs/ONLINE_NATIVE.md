# 原生 ThunderAgent 与在线沙箱的生命周期联动

在线 Agent 的一次回访可以先请求模型，等到产生文件或命令需求再恢复沙箱。AgentCloud 把这项能力和压力回收同时交给两组。本次考察同一个 Rust 准入器在收到可信的沙箱状态后，如何释放空闲会话的逻辑额度，同时为正在推理的请求保留完整额度。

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
