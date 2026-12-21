# 在线多轮 Agent 的推理准入与沙箱恢复

实验考察用户回访时模型能否先响应，以及逻辑 Token 预算会怎样改变整轮时延、任务吞吐和沙箱预留成本。外置 Harness 持有历史和模型输入，Go Coordinator 持久登记请求，实际工具在 gVisor Actor 内执行。推理由部署在 Ascend 上的 Qwen4-35B-A3B 提供。

## 生命周期

- `--turn-idle-ttl=30s` 启用外置会话的跨轮回收，与原有自主调度器互斥。模型推理、自动续轮及工具调用中的间隔均保持驻留。未指定参数时沿用原有路径。
- Harness 在交付最终回复、全部前台及依赖 Actor 的后台工作结束后调用 [idle-window START](SCHEDULING.md#agent-接入)。实验采用 600 秒观测有效期。它限定空闲声明的可信期限，30 秒决定正常回收时刻。运行中的工具、未知回执、未认领请求、代次不符和冷却都阻止挂起。
- 当 Native 准入实际出现 `WAITING_CAPACITY`，可提前回收已空闲至少 1 秒的最久闲置会话。控制器串行选择，关闭 gate 前在同一锁内重新验证窗口、队列和资格，沿用原有排空、持久化与 Tag 校验。用户回访使用原空闲窗口的身份发送 END。若快照已经开始，等待生命周期结果确定后继续。
- `--external-suspended-inference` 允许外置 Harness 在稳定的 SUSPENDED 状态登记并认领推理。要求 COMMITTED 清单与 Actor、快照代次、Epoch 和回执水位相符。执行 gate 始终关闭。实际工具需求经 [return-demand](SCHEDULING.md#agent-接入) 恢复，检查新 Epoch 和内存连续性后执行。挂起期间直接写入被拒绝，并登记原生恢复需求。
- Actor 内循环、原有 v2 和原生 Dynamo 控制桥沿用独立配置。本实验采用外置、可信、串行的会话驱动和审核过的命令集。挂起资格来自 Harness 的轮次声明和运行时回执，两者共同工作。常驻服务及终态不明的后台任务应保持活跃，通用进程自动识别超出本次覆盖范围。

[控制器](../internal/control/turn_idle.go) · [推理准入](../internal/control/inference.go) · [生命周期测试](../internal/control/turn_idle_test.go)

## 对照与统计口径

| 组 | 逻辑预算 | 已挂起用户的回访路径 |
|---|---|---|
| A | 指数衰减 | 完成恢复后登记推理 |
| B | 回访预留与借用 | 完成恢复后登记推理 |
| C | 指数衰减 | 先登记推理，工具需要时恢复 |
| D | 回访预留与借用 | 先登记推理，工具需要时恢复 |

[外置准入队列](../bench/online/budget.py)使用同一实现和 10,240 Token 逻辑上限。该上限是施加准入压力的实验参数，物理缓存由 vLLM Ascend 独立管理。基准采用 [ThunderAgent](https://arxiv.org/abs/2602.13692) 的 1 秒半衰期、5 秒复核和活跃续轮规则。增强组采用 5 秒半衰期、ACTING 合计最多占推理后余额的 25%、每个活跃 Program 100 Token 缓冲、自动续轮 75% 检查和最多一次回访的可借用预留。队列使用当前请求的模板 Token 数，输出增长按流末尾实际 usage 入账。两组均为 HTTP 单后端规则移植，不涉及原生 Dynamo 多 Worker 路由。完成会话时立即清理逻辑占用。

B 对 A、D 对 C 衡量整套预算规则的差异。C 对 A、D 对 B 衡量推理和恢复解耦的差异。D 对 A 是组合差异。每块内计算同名指标的候选组除以对照组再减一。两个调度顺序使用相同样本，逐块列出结果，避免将重复执行当作独立用户。

- 首响应从预定首轮到达或上一轮交付加回访间隔开始，到 Go Coordinator 读到首个非空生成片段为止。包含真实准入、网络与恢复等待。自动续轮从请求就绪开始。同一台 Runner 记录端点，首片段类型另计。
- 一轮时长包括预算等待、执行准入、推理和工具。每个小组只有三次回访，最近秩 P95 对应最大值，另报中位数。回访首个工具阶段结束时间还包括按需恢复、内存校验和工具执行。
- 任务吞吐按完成整条双轮回放的会话数除以首个计划到达到最后会话完成的墙钟小时数计算，包含用户间隔。终态归档和环境销毁单列。Actor GB·s 从每台 Worker 的实际分配按 UID 归属、100 ms 左端采样积分，单段最多覆盖 300 ms，缺口单列。这里统计预留内存，RSS 另需实测。
- 两组顺序为 ABDC 和 CDBA。每次独立创建 PostgreSQL 库和 Actor。所有组使用同一常驻推理端点，前缀缓存开启，缓存状态可能跨组保留。重复相同输入、广域网波动及有限样本均影响比较。

## 样本与执行边界

[输入构造](../bench/online/corpus.py)使用仓库公开的 [DeerFlow 研究任务](evidence/real-model/realmodel-74bd7470d2c7/deerflow.json)和三份真实 Coding Agent 记录（[1](evidence/real-model/realmodel-5b80fdc027c8/coding.json)、[2](evidence/real-model/realmodel-406e455fc4dd/coding.json)、[3](evidence/real-model/realmodel-f1c226e84ad1/coding.json)）。一次完整研究任务和一次完整修复任务组成一条工程验证会话。不同会话计划到达错开 50 ms。两轮间隔取自 TraceLab Claude 开发样本中的用户触发前请求间隔，选取前三个回访中存在 35–40 秒窗口的前三条会话，分别为 35.611、35.268、37.679 秒。仅用作经过 TTL 边界的时序对照，两种数据来源独立，原始分母与进程终态限制见[人类交互轨迹审计](evidence/human-traces/2026-11-22/README.md)。

[回放器](../bench/online/paired.py)使用原生 DeerFlow Sandbox 接口的 AgentCloud 适配器。历史远端文档使用存档内容，执行文件读写、摘要与测试退出状态核验。历史助手完整正文缺失处以记录的工具调用重建消息。每个推理节点实际消费 Qwen4 SSE，关闭思考，温度为 0，输出上限为 64 Token，记录结束原因和用量。下一步操作由固定记录决定，模型输出仅用于耗时和计量。工作流计量的是固定分支执行性能，自主修复率、自然用户容量以及前缀缓存的独立收益需另行测量。

## 复算与执行

下载 [Actions 工作流](../.github/workflows/online-turn.yml) 的配对制品后可离线复算，无需访问模型或启动沙箱。

```bash
gh run download "$RUN_ID" --name online-turn-paired --dir "artifacts/paired-$RUN_ID"
python3 -m bench.online.audit "artifacts/paired-$RUN_ID" --out "artifacts/paired-$RUN_ID-summary.json"
```

分词与回访间隔可分别在提供模型的环境和保存开发样本的离线主机复核。命令只传输仓库中的公开请求及处理脚本。

```bash
python3 -m bench.online.corpus | ssh -T cannlab "python3 -c '$(cat bench/online/tokenize.py)'" | diff -u bench/online/counts.json -
ssh -T cannlab 'python3 - /mnt/workspace/agentcloud-user-ttft-*/base.tar.zst' < bench/online/timings.py
python3 -m unittest discover -s tests/tooling -p test_online_turn.py -v
```

运行入口限定在 experiment/online-turn 分支。推理配置来自受信任 Runner 上的临时 Actions Secret `AGENTCLOUD_ONLINE_QWEN4`，内容为 HTTPS OpenAI 兼容 v1 地址和 API 密钥组成的双元素 JSON 数组。使用 Actions 支持的重新运行功能可以重复相同提交。工作流在每次部署时核验模型身份、流终态、x86、4 KiB 页、两个空闲原生槽位、PostgreSQL 和真实 MEMORY。平台在任务结束时按 UID 清理 Actor 和 Tag，并销毁临时 Kind 集群。输入消息、生成正文与私有连接配置均留在受信任执行路径。
