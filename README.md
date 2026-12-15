# Pi 透明计算缓存、ThinkFS 与投机复用

`pi-speculative-action` 为 Pi Agent 提供一套**预测、缓存与执行解耦的透明计算缓存基础设施**：无论计算由 `Actor` 原生发起，还是由 `Drafter`、`Self-Speculation`（D1/D3）、`PatternAware` 与 `Actor Preview` 提前提交，所有等价计算均在统一缓存中共享、验证与复用。

详细架构推导、证明边界与机制细节见 [透明计算缓存与 ThinkFS 架构文档](docs/transparent-cache-architecture.md)。

相关配套仓库：
- 推理侧 D1/D3 投机分叉与校验控制面：[self-speculation](https://github.com/xchang1121/self-speculation)
- 可选外部 `specd` 发布包：[capsule_public `v0.2.2-spec-beta`](https://gitcode.com/aideveloper/capsule_public/releases/v0.2.2-spec-beta)（[配置与复用边界](docs/specd-backend.md)）

---

## 核心设计理念

### 1. 透明计算缓存（Transparent Computation Cache）

传统的投机执行往往把预测器策略与沙箱调度耦合在一起，预测改写或撤回即触发物理取消与重建，难以在大仓库多并发下稳定取得净收益。本仓库采用“**预测仅填充缓存，缓存独立管理生命周期，证据裁决交付资格**”的设计：

- **来源无关与等价共享**：[`LocalExecutionSession`](src/runtime-engine.ts) 根据标准化动作键（`ActionKey`）与父检查点合并多路并发在途计算；预测撤回仅解除对应句柄订阅，不会终止仍有价值或已被其他链路引用的物理计算。
- **预测无关的子计算复用**：即使整条外层工具预测未命中（或长命令提前中止），执行过程中已独立封存的子进程树（编译单元、单测、检索、Python 字节码、只读命令）和文件读集仍留在共享池中直接服务真实 `Actor` 或兄弟分支。
- **零启发式拥塞隔离**：通过 Linux `cgroup v2` 权重（`PI_DOMAIN_PRIORITY`，[`src/linux-execution-domain.c`](src/linux-execution-domain.c)）自然隔离后台投机与前台 `Actor` 的 CPU/I/O 争抢，避免基于经验阈值的人为抢占规则。

```text
Actor / Drafter / Self-Speculation / PatternAware / Actor Preview
                         │
            请求标准化计算 (LocalExecutionSession)
                         │
        ┌────────────────▼────────────────┐
        │   Transparent Execution Cache   │
        │  在途共享 · LRU淘汰 · 证据校验     │
        └────────────────┬────────────────┘
                         │
   ThinkFS (FUSE + identity-blocks, auto) -> overlayfs -> in_memory
                         │
   Linux Execution Domain (cgroup v2 + eBPF provenance + sandlock + held-exec)
```

### 2. ThinkFS FUSE + Identity-Blocks 沙箱驱动

在大规模代码仓库上，`overlayfs` 的分支准备与全仓目录快照会放大固定开销。[`src/thinkfs-fuse.ts`](src/thinkfs-fuse.ts) 与 [`src/workspace-sandbox.ts`](src/workspace-sandbox.ts) 实现了分级沙箱驱动与自动回退（`--sandbox-driver auto` 按 `thinkfs -> overlayfs -> in_memory` 顺序探测选择）：

- **`identity-blocks` 与版本化基准复用**：当宿主机存在 `thinkfs` 二进制、`fusermount3` 及支持 `fs-verity` 的存储路径（支持 `PI_SPEC_THINKFS_STORE_DIR` 与 `/mnt/verity/tmp` 回退）时，每个分支通过 `--from <baselineBranch>@0` 派生，按目录摘要共享未变更子树；挂载取消时安全中止并在后台回收分支。
- **`LayeredMap` CoW 结构捕获**：[`LayeredMap`](src/primitives.ts) 在叠加层与 ThinkFS 结构捕获中使用写时复制差分映射，避免大仓库高频捕获时的 O(N) 映射复制开销。
- **精准输入稳定性**：[`src/git-index.ts`](src/git-index.ts) 区分 `.git/index` 中“仅 stat 刷新”与真实索引变动；[`src/linux-process-backend.ts`](src/linux-process-backend.ts) 对纯 `relatime` 引起的 `atimeNs` 前进按 `nonAtimeDigest` 严格核验后放行，消除无谓失效与回退。

---

## 快速开始与运行模式

需要 Node.js `>= 22.19.0`。在仓库根目录运行 `npm ci` 安装依赖并触发构建（`npm run prepare`）。

### 1. 默认模式：原生透明计算缓存 + ThinkFS / eBPF（推荐）

Linux 宿主机（需 cgroup v2、内核 BTF、eBPF tracing/kprobe 与 `bpf_loop`）通过以下命令构建并安装本地执行域与观察器组件：

```sh
npm run setup:linux
sudo ~/.local/bin/pi-speculative-domain --user "$(id -u)" env PATH="$PATH" "$(command -v pi)" -e /path/to/pi-speculative-action
```

- **启用 ThinkFS FUSE + `fs-verity`**：将 `thinkfs` 可执行文件放到 `PATH`（或 `~/.local/bin/thinkfs` / `PI_SPEC_THINKFS`），确保 `PI_SPEC_THINKFS_STORE_DIR`（默认探测临时目录与 `/mnt/verity/tmp`）所在文件系统启用 `verity`；扩展配置 `"filesystem": { "sandboxDriver": "auto" }`（默认测试/基准均支持 `--sandbox-driver auto`）即可自动使用 ThinkFS，缺失条件时回退至 `overlayfs` 或 `in_memory`。
- **Pi 扩展常用命令与配置**：
  - `/speculative-action on` | `off`：开启或关闭投机预测；即使预测关闭，有效透明缓存与子计算复用仍可在安全边界内工作。
  - `/speculative-action status`：查看执行后端、重放模式、工作区驱动、命中率与复用统计。
  - 配置文件位于 `<agent-dir>/speculative-action.json`（全局）或 `.pi/speculative-action.json`（项目级），完整配置字段见 [`src/config-schema.ts`](src/config-schema.ts)。
  - 自定义底层原生编译选项可保存在 JSON 后执行 `npm run setup:linux -- --config /path/to/config.json`。[安装与诊断脚本](src/setup-linux-process-backend.mjs)

| 常用环境变量 | 用途 |
| --- | --- |
| `PI_SPEC_THINKFS` | 显式指定 `thinkfs` 二进制路径 |
| `PI_SPEC_THINKFS_STORE_DIR` | 显式指定具备 `fs-verity` 能力的 ThinkFS store 根目录（默认包含 `/mnt/verity/tmp` 回退） |
| `PI_SPEC_BACKEND=native \| specd` | 显式切换原生透明计算缓存后端（默认）或外部 `specd` daemon |
| `PI_SPEC_HELD_EXEC_OBSERVER` | 显式指定具备观测权限的 `held-exec` 观察器路径 |

### 2. 可选外部后端模式：`specd`（Opt-In）

当环境变量设置 `PI_SPEC_BACKEND=specd` 或 `PI_SPEC_SPECD`，或配置中显式指定 `executionBackend: "specd"` 时，扩展通过 Unix socket（`thinkspec.v2`）连接外部 `specd` 守护进程。安装与排查详见 [`docs/specd-backend.md`](docs/specd-backend.md)：

```sh
PI_SPEC_BACKEND=specd npm run setup:specd
```

### 3. 接入自定义工具、外部程序与 Windows 文件租约

- **自定义工具与嵌入式 Host**：通过 `@earendil-works/pi-speculative-action` 导出（[`src/index.ts`](src/index.ts)）的 `createSpeculativeActionHost`、`defineSpeculativeStep` 和 `defineSpeculativeTool` 接入；示例见 [`examples/speculative-tool.ts`](examples/speculative-tool.ts) 与 [`examples/config-parsing.ts`](examples/config-parsing.ts)。公开会话契约经 `./core` 导出（[`src/execution-session.ts`](src/execution-session.ts)）。
- **外部子进程接入**：调用 `await subcomputeEnvironment()` 取得 `PI_SUBCOMPUTE_SOCKET` 与 `PI_SUBCOMPUTE_CONTEXT` 传给子进程，通过 Unix socket 或 Windows named pipe 交换 JSON；客户端示例见 [`test/subcompute-client.mjs`](test/subcompute-client.mjs) 与 [`test/subcompute-client.py`](test/subcompute-client.py)。关闭 Python 字节码适配可设 `subcomputation.pythonImports: false`。
- **Windows 文件资源复用**：对象租约助手使用 Python 3，可通过 `filesystem.windowsObjectLeaseCommand` 指定解释器（默认 `["python"]`）。[Windows 文件测试](test/filesystem-lease.test.ts)

---

## 验证与基准

```sh
npm run check
npm run bench:check
npm test -- --maxWorkers=1 --no-file-parallelism
```

- 基准脚本与 SWE-bench 离线/在线评测用法见 [bench/README.md](bench/README.md)。
- 历史变更见 [CHANGELOG.md](CHANGELOG.md)。
