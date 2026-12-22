# 128K 编程会话中的沙箱状态反馈

[持续到达与多步工具回放](ONLINE_FLOW.md)使用独立工作区、真实会话内回访间隔和自然前缀复用。下文记录整批预热条件下的独立对照。

**16 会话下，沙箱状态反馈在两个执行顺序中都消除了同一条上轮末次推理的约 10 秒逻辑排队，回放窗口吞吐提高 3.48%。用户回访首段延迟没有改善。** 两档合计 48 对回访，独立组和联动组的回访准入等待都低于 4 毫秒。实测收益集中在多个会话已完成推理、仍在等沙箱的阶段。

[实机运行 51007968547](https://github.com/lilong555/agentcloud/actions/runs/51007968547) · [实验提交](https://github.com/lilong555/agentcloud/commit/7af928a8a6a3316bc7da657ca6737a897d9963b0) · [48 对回访](evidence/online-turn/context-51007968547/pairs.csv) · [分批指标与服务端对账](evidence/online-turn/context-51007968547/summary.json) · [短上下文和小配额实验](ONLINE_FIELD.md)

![左图展示同一会话两次上轮调用的准入等待，右图展示全部配对用户回访](evidence/online-turn/context-51007968547/comparison.svg)

## 对照与结果

**D 独立调度**使用原生 ThunderAgent，无沙箱状态反馈。**E 联动调度**通过已有的鉴权绑定接收 Go Coordinator 的执行状态，按原生策略调整 ACTING 预算，推理时全额计费。两组都开启前缀缓存、首次推理与沙箱准入并行、用户回访先推理、工具按需恢复，并共用压力回收与 30 秒跨轮 TTL。每档交换 D/E 顺序各跑一对。表中从 D 到 E 的变化均以 D 为基准。

| 会话规模 | 回访对数 | 回访首段均值 | 回访首段 P95 | 回访至工作区验证完成 P95 | 窗口数/分钟 | 吞吐变化 |
|---|---:|---:|---:|---:|---:|---:|
| 8 | 16 | 1.98 → 2.12 s | 2.34 → 2.50 s | 5.52 → 5.73 s | 2.516 → 2.525 | +0.36% |
| 16 | 32 | 1.93 → 2.02 s | 2.23 → 2.57 s | 9.42 → 7.76 s | 4.616 → 4.777 | +3.48% |

- 首段延迟从约定回访时刻计至 Go 收到第一段非空正文或工具参数。30 对首段为正文，18 对为工具参数。两组首段类型逐对一致，34 对的完整输出摘要相同。16 会话下，18 对正文首段的平均延迟从 1.93 秒变为 2.06 秒。
- 以 100 毫秒为明显排队阈值，两组均为 0/48。以 1 秒为体感差异阈值，回访首段有 0 对变快、1 对变慢、47 对差异小于 1 秒。两组的全部回访均在 5 秒内收到首段。16 会话下，回访至工作区验证完成的均值从 5.02 秒变为 5.17 秒，P95 的下降集中在尾部。
- 吞吐按完成的窗口数除以各批墙钟时长之和计算。每批从第一条计划到达计到最后一次回访的工作区校验完成，包含等待用户的间隔。16 会话两对的吞吐变化分别为 +5.02% 和 +1.96%。每档只有两个组序，复用同一批输入，P95 使用最近秩，16 个样本的 P95 即最大值。
- 计量对象为固定历史的跨轮片段。实验没有执行完整仓库开发任务，也没有对新增用户做 SLO 容量扫描。结果支持进一步验证准入竞争场景，尚缺提高相同 TTFT 目标下用户容量的证据。

## 约 10 秒的等待发生在哪里

16 会话的 32 对上轮末次调用中，D 有 2 次准入等待超过 100 毫秒，E 为 0 次。两次都来自 `cli-task-c01017`，输入 109,801 Token，均为工具结果之后的模型续调。8 会话时两组均为 0/16。

| 组序 | 上轮准入 D → E | 计划到达到上轮首段 D → E | 派发时已完成推理、仍等首次沙箱的会话 D → E |
|---|---:|---:|---:|
| E 先运行 | 10,029.11 → 0.31 ms | 18.83 → 11.09 s | 8 → 9 |
| D 先运行 | 10,002.84 → 0.33 ms | 19.47 → 11.96 s | 8 → 8 |

该请求两次均为第 16 个派发。当时尚无会话上报跨轮空闲。按[控制器的状态映射](../internal/control/controller.go)，已取得模型回执但仍处于 `WAITING_CAPACITY` 的会话可按 `PARKED` 反馈。这个机制与观察到的时间顺序吻合。上表的并发数由模型完成时间和首次沙箱就绪时间重建，未采集这些会话在该瞬间的逐条倍率。两次 D 的等待与 10 秒超时恢复配置相符。

回访前约一秒的 48 次配对抽样中，E 全部收到有效 `SUSPENDED` 状态，逻辑记账降至 0。D 在 8、16 会话下分别平均保留 90,176、75,202 Token。此时 D 也几乎无需等待准入。16 会话下首次沙箱容量等待均值由 44.84 秒降到 41.46 秒，批次完成时间还受两槽位排队顺序及最晚返回会话影响。吞吐差异涵盖这些共同作用。

## 负载、硬件与边界

- [SWE-Together](https://github.com/Togetherbench/SWE-Together/tree/e9ce8cfcbe2804a959799726f416e63686ea1824) 提供正文、历史工具参数和结果。8 条原选会话来自 6 个仓库，16 条扩展会话来自 8 个仓库，每个仓库至多占四分之一。按[清单](../bench/online/context_panel.json)从源消息重建上轮末次输入和用户回访输入，历史回答保持归档内容。以已见工具名和参数类型重建最小声明。回访请求长 29,449–123,988 Token，8 会话子集为 65,223–123,988 Token。独立用户身份未核定。
- 跨源配对时钟取自 TraceLab Claude 开发集。按源顺序选取前 16 个有 45–150 秒回访间隔的不同会话，每条取首个符合条件的间隔，实际 54.138–148.914 秒。首批到达按 250 毫秒确定性错峰。每条会话在前序推理和文件落盘后开始计时。SWE-Together 原始记录间隔另存于清单中的 `record_gap_ms`。该设计聚焦长空闲回访，不估计其在自然流量中的占比。
- `cannlab` 运行昇腾 Qwen4-35B-A3B、BF16、TP2、MTP3、vLLM Ascend。上下文 131,072 Token，最大两条在途推理序列，生成上限 64 Token，温度为 0。按[服务计数](evidence/online-turn/context-51007968547/service-config.json)报告的 1,150,349 Token、每块 2,048 Token，原生路由按 561 个整块计 1,148,928 Token。8 与 16 会话的回访输入总和分别为 727,009 和 1,210,759 Token，静态全额记账占 63.3% 和 105.4%。
- 每批开始前逆序预热同一组历史。正式批次含会话清理的前缀命中率分别为 98.37% 和 98.12%，独立计数中无抢占。1 秒采样的 KV 使用比例峰值为 21.07%。静态输入总和描述逻辑压力，物理 KV 驻留以服务计数为准。
- GitHub Actions `ubuntu-24.04` x86 运行 PostgreSQL 18、Go Coordinator、原生 Dynamo/ThunderAgent 和两个 gVisor MEMORY 槽位。每个 Actor 预留 896 MiB，保留 16 MiB 内存探针。沙箱内写入最近的非空历史工具结果，回访推理后恢复并校验进程、内存和文件内容。历史命令与新生成的工具调用均不执行，真实工作区操作限定为上述受控验证。

## 证据和复算

8 批中共 96 次上轮末次调用、96 次回访、96 次独立 FINAL 清理和 96 次预热。FINAL 借用该会话的首条用户输入，走单独的绑定退休路径。384 次均与独立计数匹配，共 23,282,340 个输入和 22,064 个生成 Token。另有 3 次启动预检。96 次跨轮 MEMORY 恢复全部通过，84 次由压力触发、12 次由 TTL 触发。96 个 Actor 和 192 个 Tag 的删除或已不存在回执齐全，逐批活动绑定归零。[Runner 清理](evidence/online-turn/context-51007968547/runner-cleanup.json)确认无残留容器。

两次未完成的运行单独归档，均排除在成绩表之外。[运行 51002527536](https://github.com/lilong555/agentcloud/actions/runs/51002527536)在预热中遇到空流。独立对照中，缺少工具声明时有 11/48 份输入生成了工具调用但没有可计时片段，声明已见工具后 48/48 均通过[输出检查](evidence/online-turn/context-51007968547/input-checks.json)。[运行 51005187609](https://github.com/lilong555/agentcloud/actions/runs/51005187609)的 16 Token 分块导致长序列哈希回执超过 64 KiB。按服务端分块后，123,084 Token 的受信准入预检记录 60 个哈希，紧凑 JSON 重新编码为 3,166 字节。Go 保护上限和生产调度策略保持原值。

从仓库根目录使用 Python 3.12，`ARCHIVE` 指向 `cannlab` 的 `/mnt/workspace/agentcloud-online-turn-51007968547` 或其本地副本。原始归档留在实验机。前两次失败归档按各自运行编号存于相邻目录。

```bash
set -euo pipefail
E="$PWD/docs/evidence/online-turn/context-51007968547"
B="$PWD/artifacts/recompute-context"
mkdir -p "$B"
(cd "$ARCHIVE" && sha256sum -c "$E/SHA256SUMS")
unzip -oq "$ARCHIVE/online-turn-context.zip" -d "$B/live"
python3.12 -m bench.online.context_report "$B/live" --metrics "$ARCHIVE/qwen-51007968547.jsonl.gz" --out "$B/report"
python3.12 -m bench.online.context_figure "$B/report"
for f in summary.json pairs.csv comparison.svg; do cmp "$E/$f" "$B/report/$f"; done
```

[实机工作流](../.github/workflows/online-turn.yml)的 `context` 阶段依赖受限的 `AGENTCLOUD_CONTEXT_QWEN4` 凭据、固定的原生 wheel 及匹配的服务配置。复跑时在服务侧用 [observe.py](../bench/online/observe.py) 采样，预检结束后、预热开始前保存一条空闲采样为 `pretrial.json`。输入重建由 [context_inputs.py](../bench/online/context_inputs.py) 按文件与 Token ID 摘要校验，计时选择可用 [verify_gaps](../bench/online/context_run.py) 对原始开发集归档复核。
