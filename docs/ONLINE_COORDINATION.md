# 在线 Agent 的沙箱准入与推理协同

[七种负载的扩展实测](ONLINE_WORKLOADS.md)覆盖短回访、长回访、错峰、不同工作集与 2 至 6 个会话，并单独核验真实模型输出的执行正确率。

**同一台 Runner、三个会话竞争两个沙箱槽位时，压力回收稳定提高了任务吞吐，首次推理前移进一步缩短了首轮响应。** I、C、J 三组均在 Python 侧做逻辑准入。原生 ThunderAgent 的反馈对照以 J 的沙箱能力为共同起点。

[实机运行 50837754768](https://github.com/lilong555/agentcloud/actions/runs/50837754768) · [执行代码 8b4b8db](https://github.com/lilong555/agentcloud/commit/8b4b8db) · [配对与逐会话数据](evidence/online-turn/coordination-50837754768/results.json) · [vLLM 计数](evidence/online-turn/coordination-50837754768/service.json) · [归档校验清单](evidence/online-turn/coordination-50837754768/SHA256SUMS)

## 主要结果

| 指标 | I 独立 TTL | C 压力回收 | J 压力回收＋首次推理前移 |
|---|---:|---:|---:|
| 首次容量等待合计，秒/批 | 46.33 | 17.50 | 17.35 |
| 最慢首轮模型首片段，秒 | 50.43 | 21.87 | **6.11** |
| 最慢首批业务工具完成，秒 | 54.56 | 26.19 | **24.34** |
| 最慢首轮完成，秒 | 61.87 | 33.05 | **30.56** |
| 最慢回访整轮完成，秒 | **45.69** | 48.52 | 56.72 |
| 最慢双轮会话完成，秒 | 124.99 | **113.49** | 118.45 |
| 双轮会话/小时 | 86.38 | **95.28** | 91.58 |
| Actor 预留 GB·s/会话 | 65.19 | **62.99** | 68.80 |

每批独立统计，表中每格为三批统计量的算术平均值。下文整体变化率使用未舍入的表内均值计算，逐轮变化率另列。最慢时间先在每批的三条会话中取最大值，再对三批求均值。

**压力回收的贡献。** C 相对 I 的首次容量等待减少 62.2%，首轮完成尾部缩短 46.6%，任务吞吐提高 10.3%。三轮配对吞吐均有提升，分别为 10.6%、14.9%、5.4%。C 的 Actor 预留成本均值降低 3.4%，其中一轮升高 3.7%。I 与 C 的差异来自沙箱回收使用了真实排队信号。

**推理前移的增量。** J 相对 C 的最慢首片段缩短 72.1%，最慢首批工具完成时间缩短 7.1%，最慢首轮完成时间缩短 7.5%。三轮首批工具完成均提前，分别缩短 9.5%、5.9%、5.9%。这项比较固定了压力回收、预算逻辑和回访路径，直接检验推理与沙箱准入重叠的价值。

**完整组合与代价。** J 相对 I 的最慢首轮完成时间从 61.87 秒降至 30.56 秒，缩短 50.6%。吞吐均值提高 6.0%，三轮变化为 +11.3%、−5.7%、+12.9%。相对 C，J 的吞吐均值下降 3.9%，Actor 预留成本上升 9.2%。当前样本支持首轮提速，持续吞吐仍以 C 为优。

### 第三条会话的真实时间线

![三轮配对的第三条会话从到达到首轮完成的时间线](evidence/online-turn/coordination-50837754768/initial.svg)

9 批中均为第三条会话遇到首次容量拒绝。图中固定展示该会话，表中展示各批最慢值，两者在 J 组对应不同请求。J 的三次排队会话均在沙箱就绪前完成首次推理，首片段均为正文。控制器平均在到达后 1.63 秒读到首片段，2.10 秒收到完整模型结果，沙箱在 20.30 秒就绪，首个受保护操作在 20.35 秒开始。实际与准入重叠的模型请求时长平均为 2.02 秒。工具仍需等待沙箱就绪，首响应所节省的等待只有一部分能够传递到工具和整轮完成时间。

### 逐轮结果与反例

| 执行顺序 | 组 | 最慢首片段 s | 最慢首批工具 s | 最慢首轮 s | 最慢回访整轮 s | 双轮会话/h | Actor GB·s/会话 |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 | I | 50.61 | 54.77 | 64.22 | 49.25 | 83.60 | 69.20 |
| 1 | C | 21.64 | 25.69 | 32.87 | 63.24 | 92.44 | 67.46 |
| 1 | J | 8.55 | 23.26 | 29.44 | 48.91 | 93.00 | 66.54 |
| 2 | C | 22.12 | 26.85 | 34.52 | 34.48 | 101.39 | 56.31 |
| 2 | J | 5.27 | 25.26 | 30.74 | 76.82 | 83.19 | 75.89 |
| 2 | I | 51.45 | 55.59 | 61.47 | 43.06 | 88.25 | 63.47 |
| 3 | J | 4.52 | 24.50 | 31.49 | 44.42 | 98.56 | 63.98 |
| 3 | I | 49.22 | 53.34 | 59.90 | 44.76 | 87.30 | 62.90 |
| 3 | C | 21.84 | 26.03 | 31.75 | 47.85 | 92.01 | 65.20 |

第二轮 J 的第一条会话有两次自动续轮等待，分别为 18.97 秒和 28.36 秒，期间仍持有沙箱。按 [保守排队区间](ONLINE_TURNS.md#预算预留的影响) 复算，两段与第三条会话的恢复请求分别重叠 18.61 秒和 3.92 秒。第三条会话的恢复容量等待为 28.91 秒，首批回访工具在 33.05 秒完成。这解释了首轮能更快、整条任务却可能更慢的现象。重叠记录只支持确认资源同时受阻，单独解除其中一道等待能回收的时间仍需独立验证。

## 比较设计

面向外置 Harness 的在线多轮会话，实验分别测量两个工程机制的价值。第一项用原生准入队列通知控制器提前回收空闲沙箱。第二项让已登记的会话在等待首个沙箱槽位时处理独立于工作区的首个模型请求。两项开关都保留原生准入顺序、执行门与工具排空检查。

| 组别 | 已交付轮次的空闲回收 | 首次容量拒绝后 | 回访时 |
|---|---|---|---|
| I 固定 TTL | 仅 TTL 30 秒 | 等沙箱就绪再推理 | 先推理，按需恢复 |
| C 压力回收 | TTL 30 秒，真实排队时可提前回收 | 等沙箱就绪再推理 | 先推理，按需恢复 |
| J 压力回收与首次推理并行 | 同 C | 首个独立推理请求可与准入等待重叠 | 先推理，按需恢复 |

I 组保留前缀缓存、超卖、MEMORY 恢复和回访先推理能力。这里的独立性限定在初次推理与首次放置的串行关系，以及定时回收对队列压力的隔离。三组都采用 [C 组逻辑预算](ONLINE_TURNS.md)，推理中全额记账，ACTING 半衰期 1 秒，5 秒复核。对照中没有调整权重或新增预测算法。

### 事先约定的比较口径

- **J 对 C** 只改变首次推理启动条件。主要观察首轮最慢的首片段和首批业务工具完成时间，核对模型是否在沙箱就绪前完成，以及就绪前执行的工具数。
- **C 对 I** 只改变排队压力下的回收许可。主要观察首次容量等待、双轮任务吞吐和每条会话的 Actor 预留 GB·s。
- **J 对 I** 观察完整组合，保留每轮原始值、回访等待、最长整轮时间、失败和输出长度，分别展示前台响应和任务完成成本。变化率按每轮的候选组除以同轮对照组再减一计算。

[执行计划](../bench/online/paired.py)按 ICJ、CJI、JIC 轮换，每组各处于第一、第二、第三位一次。每批 3 条双轮会话竞争两个槽位，固定 35 次推理。首轮到达错开 50 毫秒，回访从第一轮结束时刻加相同的实测间隔计算。每批首轮只有 3 个观测，最近秩 P95 即最大值。每组 3 次执行重复使用同一个任务面板，保留配对方向与离散程度。

推理使用昇腾上的 Qwen4-35B-A3B，执行使用 GitHub Actions x86 上的真实 gVisor MEMORY。输入、计时和样本来源见[在线实验协议](ONLINE_TURNS.md)。三条会话都先执行同一研究任务再执行修复任务，组合使用公开工作流记录和 TraceLab 开发集间隔。工具按记录的依赖分支执行。首片段记录在控制器，可能是正文或工具参数。首批工具完成时间包含 16 MiB 内存探针准备、文件写入和核验。吞吐包含回访间隔，按每批 3 条会话除以实际墙钟时间换算。

## 执行边界

启用 `--turn-idle-ttl=30s --external-suspended-inference` 对应 C。I 另加 `--turn-idle-ttl-only`。J 在 C 的基础上加 `--external-queued-inference`。这些开关默认关闭。

[控制面](../internal/control/turn_idle.go)仅对已持久化首次容量拒绝的外置会话开放一次推理。首轮提示必须能由 Harness 独立提供。模型请求沿用租户、会话、逻辑请求 ID 和执行代次校验。已有 Actor 需与首次准入回执匹配，直连模型时首次 Create 被拒可暂缺 UID。使用原生 Dynamo 时，等待取得已核验的 Actor UID 后再登记推理。原生重试与唤醒保持运行。Harness 在第一次文件操作前复核代次、Actor 身份、RUNNING 与 OPEN。模型成功和执行就绪分别记账。

同一代次内的短回访可能连续发生。Harness 以结束该轮的逻辑请求 ID 标识空闲窗口，重复通知共享回执，下一轮独立计时。逻辑预算队列在超时退出时清理等待条目，避免后续新会话一直排在失效条目之后。相关测试见[控制器生命周期](../internal/control/turn_idle_test.go)与[回放验证](../tests/tooling/test_online_turn.py)。

## 证据与复算

9 批共完成 27 条双轮会话、315 个唯一物理模型请求、756 个工具回执和 27 次 MEMORY 恢复，含 15 次 TTL 回收、12 次压力回收。工具代次、序号及就绪后启动全部通过检查。资源预留积分覆盖率各批均为 100%。独立冒烟覆盖挂起期间拒绝写入与恢复后 RAM 连续性。计入冒烟共核验 28 个 Actor 和 56 个 Tag 清理回执。

推理侧 9 个窗口的请求数和输入输出 Token 与执行端一致。每批输入均为 139,829 Token，前缀命中 106,496 Token（76.16%）。输出合计 19,274 Token，243 次达到 64 Token 上限。物理 KV 采样峰值 5.64%，抢占 0 次。首轮直接触发的 27 个首片段中 23 个为正文、4 个为工具参数。27 次回访均先收到工具参数。实测覆盖了固定分支下的模型、准入、工具与恢复路径，用户界面实际展示时间、模型自主完成质量和高 KV 压力下的伸缩性仍属独立问题。

下载 [实机工作流](../.github/workflows/online-turn.yml) 的 `online-turn-coordination` 制品，或解压同名归档。使用 Python 3.11 在仓库根目录复算。可单独用仓库摘要重绘图表。

```bash
ID=50837754768
E=docs/evidence/online-turn/coordination-$ID
mkdir -p artifacts
gh run download "$ID" --name online-turn-coordination --dir "artifacts/coordination-$ID"
python3 -m bench.online.audit "artifacts/coordination-$ID" --out artifacts/coordination.json
cmp "$E/results.json" artifacts/coordination.json
python3 -m bench.online.figure "$E/results.json" --out artifacts/initial.svg
cmp "$E/initial.svg" artifacts/initial.svg
```

使用离线归档时，设置 `ARCHIVE` 为含配对制品和 vLLM 采样的目录。可选的短回访筛查需要以 `DEVELOPMENT_ARCHIVE` 指定 TraceLab 开发归档。开发样本的 172 对相邻回访间隔中，31 对满足前一间隔在 0 至 30 秒之间、后一间隔至少 30 秒，涉及 27 条会话中的 20 条。该统计仅描述请求间隔，实际空闲窗口是否重设由控制器回归测试检查。

```bash
ID=50837754768
E=docs/evidence/online-turn/coordination-$ID
mkdir -p artifacts
cmp "$ARCHIVE/SHA256SUMS" "$E/SHA256SUMS"
(cd "$ARCHIVE" && sha256sum -c SHA256SUMS)
unzip -qn "$ARCHIVE/online-turn-coordination.zip" -d "artifacts/coordination-$ID"
python3 -m bench.online.audit "artifacts/coordination-$ID" --out artifacts/coordination.json
cmp "$E/results.json" artifacts/coordination.json
gzip -dc "$ARCHIVE/qwen-$ID.jsonl.gz" > "artifacts/qwen-$ID.jsonl"
python3 -m bench.online.service "artifacts/coordination-$ID" "artifacts/qwen-$ID.jsonl" --out artifacts/service.json
cmp "$E/service.json" artifacts/service.json
if [ -n "${DEVELOPMENT_ARCHIVE:-}" ]; then python3 -m bench.online.timings "$DEVELOPMENT_ARCHIVE" --short-returns; fi
python3 -m unittest discover -s tests/tooling -p test_online_turn.py
```
