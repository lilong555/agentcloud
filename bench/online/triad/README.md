# 在线 Agent 三组实机对照

`B0` 使用 Dynamo 默认 KV 路由，`B1` 使用固定版本 ThunderAgent 默认参数，`J` 使用同版本参数并接收真实沙箱执行状态。三组都通过原生前端和受限 Worker 调用同一 Qwen4 服务。服务端 APC、会话软亲和、分块预填充、FCFS、首次推理先行、整轮空闲 30 秒回收、压力回收、安全排空和按需恢复一致。退役请求独立计量。

## 数据

[分析协议](PROTOCOL.md) · [受控输入](prompt.py) · [批次方案](design.py) · [收据审计](audit.py) · [配对统计](compare.py)

[UW SyFI TraceLab v0.0.2](https://github.com/uw-syfi/TraceLab/releases/tag/v0.0.2) 按 [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) 使用。[workload.json](workload.json) 为筛选、匿名化和相对计时后的轻量元数据。源文件 `syfi_coding_trace.jsonl.gz` SHA256 为 `11ce51ec0a25e3d1d95b025bca2f7d1647e47571eb7cc968acd5fc64d4b4fb65`。不含用户文本、生成答案、可执行指令或原始身份。每次调用依次记录输入长度、解码长度、回访间隔毫秒和工具 RPC 列表。空间隔代表自主续调，首次触发为零。工具三元组记录相对末段输出的起止毫秒与源端错误标记。原始后台终态缺失按会话保留。

- `core` 按生产分布参照在 train 选取 24 条整会话。含 105 个用户轮和 601 次调用。
- `pilot` 使用 train 中另外 16 个双轮窗口。仅用于调通三条路径与估计 B0 有限批次负载，组间规模不同，无性能比较资格。
- `validation` 使用与 train 贡献者隔离的 24 个双轮窗口，包含 48 个用户轮和 128 次调用，每条源会话至多一个窗口。6 名贡献者中最大一名占 13 个窗口。完整会话与双轮窗口分别统计。

每个新接入窗口冷启动。按源长度构造定长合成代码词序列，使用独立工作区首块，相同会话按上下文长度共享前缀，缩短时截取较短的合成前缀。原始共享 Token 身份未知。模型生成长度由 Worker 在接单后约束，Dynamo 只见统一上限。控制面观测来自受控 gVisor 操作。一次模型调用内，额外计时取末段输出之后工具区间的并集，前段重叠保留在元数据。每个含工具的批次执行可确认终态的定时命令，超过 20 秒分段，段间有实测开销。回访从上一轮实际完成时计时。工具语义、代码正确率和原始后台进程恢复不在本回放测量范围内。

## 运行

[工作流](../../../.github/workflows/online-turn.yml) 在独立实验分支接收 `[triad pilot]` 开头的提交。所需的受限模型凭据只注入回放步骤。归档包含输入摘要、逐请求收据、时钟、引擎账本、Worker 分配以及清理证明。工作流使用临时 x86 集群与数据库。原始轨迹、服务凭据和模型内容留在实验环境。

在持有公开源文件的数据处理主机上运行以下命令。重建脚本使用 Python 3.11，自动清理中间数据。分词复核需要本机 Qwen4 服务，向部署的 tokenizer 提交合成文本，比较完整 Token ID 序列。该检查不运行模型解码。

```bash
bash bench/online/triad/rebuild.sh /path/to/syfi_coding_trace.jsonl.gz
python3 -m bench.online.triad.token_check >token-checks.txt
sha256sum token-checks.txt
```

初始分词检查含 807 个业务输入和 64 个收尾输入，摘要为 `a588420b866de1025da068f11fbe78bfda02dca79730161dce7d3c917493052b`。正式回放采用等长的独立工作区标识，每次传输都校验已批准的输入、上游 usage、输出 ID 数、可见内容摘要、终态及流完整性。

运行原生策略差分时，先按仓库版本锁准备上游源码。检查进程同时编译官方 git 对象及仓库交付版本，使用相同的单 Worker 和事件时钟，核对无反馈时的生命周期、准入、放行目标及强制恢复。该检查覆盖调度状态机，HTTP 请求和 Worker 转发由实机回放单独验收。

```bash
python3 scripts/upstream.py --fetch dynamo
cargo +1.96.1 run --locked --manifest-path bench/online/triad/parity/Cargo.toml --target-dir artifacts/triad/target -j 2
python3 -m unittest discover -s tests/tooling -p test_online_triad.py
```

在模型侧独立的工作目录中保存采样器，设置 Python 模块路径为源码根目录。服务计数每 500 毫秒读取一次。每次运行结束后在目录内创建 `STOP` 结束采样，按运行 ID 存档。使用配套的 [归档脚本](archive.sh) 时，目录名为 `/mnt/workspace/agentcloud-triad-<ID>`，采样器 PID 写入 `sample.pid`。采样器在时限到达时也会自行退出。

```bash
python3 -m bench.online.triad.sample 15800 >service.jsonl
```

在具有 GitHub 读取权和数据主机访问权的工作区执行归档，核对 GitHub SHA256、两端副本及运行状态。每项审计从完整的压缩归档流式读取 Worker 分配，通过 `verified.json` 将合格结果传给配对统计。仅有完整三组时生成该批成绩，`--partial` 允许查看已经到齐的批次。

```bash
bash bench/online/triad/archive.sh "$RUN_ID"
python3 -m bench.online.triad.audit "artifacts/triad/$RUN_ID"
python3 -m bench.online.triad.compare artifacts/triad/*/verified.json --out artifacts/triad/summary
```
