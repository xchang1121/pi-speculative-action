# 透明计算缓存架构与 ThinkFS 执行引擎

本文说明 `pi-speculative-action` 中**透明计算缓存（Transparent Computation Cache）**与 **ThinkFS 沙箱驱动**的设计原则、状态流转与证明边界。相关配套仓库为推理侧 [self-speculation](https://github.com/xchang1121/self-speculation)。

---

## 1. 设计目标与五项解耦原则

传统投机执行容易陷入“预测耦合执行、启发式控制调度”的复杂度膨胀：当多路预测并发抢占 CPU、依据经验得分淘汰分支或因局部撤回直接中止物理进程时，既增加维护成本，又放大采纳等待开销（`W`）和方差。

本系统将职责收敛为三层分离：

1. **投机源只负责生产计算提案**：`Drafter`、`Self-Speculation`（D1/D3）、`PatternAware` 与 `Actor Preview` 与真实 `Actor` 一样，向统一执行缓存提交标准化计算请求。
2. **缓存负责计算生命周期与合法复用**：缓存根据动作键、父检查点、输入依赖与证明状态管理在途计算、已完成成果与容量淘汰，不向消费者暴露“是否来自投机”的策略特权。
3. **证据负责交付资格，消费者负责按需等待与采纳**：任何候选只有通过输入一致性与副作用封闭证明后才可交付，消费端按既有资源归属借用并核验成果。

在此模型下，系统围绕五项解耦属性构建：

| 解耦维度 | 实现机制 | 对应模块 |
|---|---|---|
| 来源无关 | `Actor` 与所有投机源通过统一的 `LocalExecutionSession` / `CandidateStore` 提交、共享在途计算并回收条目 | [`src/runtime-engine.ts`](../src/runtime-engine.ts) |
| 预测无关 | 投机源撤回或替换预测只解除预测句柄绑定，不直接终止进入缓存或已被其他依赖引用的物理执行 | [`src/runtime-engine.ts`](../src/runtime-engine.ts) |
| 回合无关 | 以工作区对象版本与输入摘要界定有效边界，只要文件依赖和状态未受影响，跨 turn 成果继续复用 | [`src/linux-process-backend.ts`](../src/linux-process-backend.ts)、[`src/resource-version.ts`](../src/resource-version.ts) |
| 消费者无关 | `Actor`、兄弟投机链与嵌套子计算均可消费任意合法生产者沉淀的结果与在途输入视图 | [`src/linux-process-world.ts`](../src/linux-process-world.ts)、[`src/subcompute.ts`](../src/subcompute.ts) |
| 粒度无关 | 支持整条 Bash/文件工具复用、子进程树级复用、Python 源码编译适配与独立子计算节点复用 | [`src/process-reuse.ts`](../src/process-reuse.ts)、[`src/python-compilation.ts`](../src/python-compilation.ts) |

---

## 2. 核心架构链路

```text
  Actor       Drafter     Self-Speculation     PatternAware     Actor Preview
    │            │                │                  │                │
    └────────────┴────────────────┴──────────────────┴────────────────┘
                                  │
                     标准化动作请求 (ActionKey)
                                  │
                    ┌─────────────▼─────────────┐
                    │   LocalExecutionSession   │
                    │                           │
                    │  · 合并等价在途计算          │
                    │  · 维护父检查点与句柄引用     │
                    │  · 容量上限驱动 LRU 淘汰      │
                    └─────────────┬─────────────┘
                                  │
                    ┌─────────────▼─────────────┐
                    │   WorkspaceSandboxService │
                    │                           │
                    │  ThinkFS (auto)           │
                    │    -> overlayfs           │
                    │    -> in_memory           │
                    │  LayeredMap CoW 快照      │
                    └─────────────┬─────────────┘
                                  │
                    ┌─────────────▼─────────────┐
                    │  Linux Execution Domain   │
                    │                           │
                    │  · cgroup v2 权重隔离      │
                    │  · eBPF 读集/写集/futex    │
                    │  · sandlock + held-exec   │
                    │  · .git/index stat 过滤   │
                    └───────────────────────────┘
```

### 2.1 在途共享与容量生命周期

- `LocalExecutionSession` 在相同 `ActionKey` 与父检查点上下文内自动合并在途请求，避免多路投机或重复预测反复触发相同子进程树。
- 对当前工作区 epoch 内已确认的非外部干扰确定性失败，通过 `failedKeys` 去重，避免重复消耗并发槽位；同时通过 `capacityWaiters` 与 `abortCapacityWait` 防止背景准入等待反过来阻塞 `Actor` 前台请求。
- 当并发达到上限时，仅优先回收无引用且已降级为 `partialOnly` 或 `unadoptable` 的无效槽位，保留正常在途计算直到自然完成或被容量/依赖失效淘汰。

### 2.2 硬件无关的 OS 优先级继承

系统不使用应用层“抢占启发式阈值”强制中断后台进程，而是利用 Linux 执行域（[`src/linux-execution-domain.c`](../src/linux-execution-domain.c)）中的 `cgroup v2` 权重机制（`PI_DOMAIN_PRIORITY`）：

- 后台投机默认运行在低 `cpu.weight` / `io.weight` 隔离域中，避免大量并行编译或测试争抢宿主机资源；
- 当真实 `Actor` 工具运行或等待前景执行域排空时，前景维持常规高权重，实现硬件与仓库规模无关的自然优先级退让。

---

## 3. ThinkFS 沙箱驱动与关键基础设施优化

在大仓库（如 Go、Rust、大型 Python/JS 项目）下，常规 `overlayfs` 启动复制开销及逐次目录扫描会明显推高固定延迟，并压低投机领先量。系统实现了以 **ThinkFS FUSE + `fs-verity` identity-blocks** 为核心的级联沙箱体系：

### 3.1 驱动解析与自动回退顺序

[`WorkspaceSandboxService`](../src/workspace-sandbox.ts) 根据 `filesystem.sandboxDriver`（支持 `auto`、`thinkfs`、`overlayfs`、`in_memory`）解析执行驱动：

1. **`thinkfs`**：探测本地 `thinkfs` 二进制（`PI_SPEC_THINKFS` 或 `~/.local/bin/thinkfs`）、`fusermount3` 及具备 FUSE + `fs-verity` 能力的存储目录（如配置的 `PI_SPEC_THINKFS_STORE_DIR`、临时目录及回退根目录 `/mnt/verity/tmp`），通过后启用。
2. **`overlayfs`**：若缺少 `thinkfs` 或宿主机文件系统未开启 `fs-verity`（如普通 `ext4` 未挂载 verity 镜像），自动无感回退至受执行域控制的 `fuse-overlayfs` 方案。
3. **`in_memory`**：在非 Linux 平台或 FUSE 不可用环境下进一步回退到内存工作区与快照验证方案。

### 3.2 ThinkFS 的三项核心加速机制

1. **Identity-Blocks 与 `--from` 版本化基线复用（[`src/thinkfs-fuse.ts`](../src/thinkfs-fuse.ts)）**：
   - 会话与基线同步时创建可复用的版本化基线分支（`base-<seq>`），后续每次投机分支挂载直接通过 `branch create <branchName> --from <baselineBranch>@0 --worktree fuse` 派生，按内容寻址身份块共享未改动子树，避免为每次分支重拷贝整仓目录。
   - 当投机请求被取消时，取消信号直达 `execThinkfsText` 与 `waitForThinkfsMount`，中止尚在建立的挂载并在后台安全回收孤立分支与 `sharedView` 读取视图，不阻塞同一 store 的序列化锁。
2. **`LayeredMap` CoW 结构快照（[`src/primitives.ts`](../src/primitives.ts)、[`src/workspace-sandbox.ts`](../src/workspace-sandbox.ts)）**：
   - 将叠加层和 ThinkFS 结构快照捕获中的全量 `new Map(entries)` 克隆替换为写时复制分层映射 `LayeredMap.fork()`，按局部增量生成与合并（默认超过 `LAYERED_MAP_MAX_DEPTH` 后压缩），在大型仓库频繁捕获读写依赖时避免 O(N) 内存复制。
3. **`.git/index` 与 `relatime` 精确证明过滤（[`src/git-index.ts`](../src/git-index.ts)、[`src/linux-process-backend.ts`](../src/linux-process-backend.ts)）**：
   - 解析 `.git/index` 条目摘要，区分“仅刷新 stat 元数据字段、未改动 blob/mode/path”的重写与真实索引内容变化，避免只读 `git` 操作引起整代工作区缓存误失效。
   - 在 `nonAtimeDigest` 严格匹配全部非 `atime` 字段的前提下，允许纯 `relatime` 引起的 `atimeNs` 前进归类为 `clock` 污染而非损坏的 `actor_metadata_changed`，消除测试与实跑中的误杀回退。

---

## 4. 证据完整性与安全性底线

所有性能优化均维持以下不变量不变：

- **同一 run 内保守记账**：使用 `task-timing.ts` 对区间归并与最终交付归属计量，`H`（`hiddenComputeMs`）只统计经过验证并被实际采纳或复用省下的计算；`W`（`adoptionWaitMs`）单独计量，投机命中数或预测领先时间不折算为 `H`。
- **完整副作用边界**：网络/外部 socket 访问、跨兄弟读写冲突（`ReadSibling`）、管道/tty `stdin` 读取、不完整 eBPF 轨迹记录及同一输入下输出非确定性命令，均自动退出跨命令复用或整命令回退至原生 `Actor` 执行，保证工作区副作用、退出码与输出字节与原生执行语义完全一致。
- **query 去重边界**：`execution-observer.ts` 仅在同一 PID 且未发生 `chdir`、写文件及元数据变更 syscall 之间对无错误、非通知拦截的只读 `stat`/`readlink` 查询帧去重，不改变任何写入或失效语义。

---

## 5. 本地验证门禁

- **推理控制面测试**（`self-speculation`）：`pytest -q tests`（覆盖控制器并发、包络边界、多源 D3 注册与清理）。
- **动作运行时与 Linux eBPF 测试**（`pi-speculative-action`）：`npm run check`、`npm run bench:check` 与 `npm test -- --maxWorkers=1 --no-file-parallelism`（覆盖 `thinkfs`、`overlayfs`、eBPF 溯源与执行域）。
- **基准与计时工具**：模型评测入口与单次运行指标归因规则详见 [`bench/README.md`](../bench/README.md) 与 [`src/task-timing.ts`](../src/task-timing.ts)。
