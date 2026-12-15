# Pi 透明计算缓存、ThinkFS 与投机复用

`pi-speculative-action` 为 Pi Agent 提供**预测、缓存与执行解耦的透明计算缓存基础设施**：无论计算由 `Actor` 原生发起，还是由 `Drafter`、`Self-Speculation`（D1/D3）、`PatternAware` 与 `Actor Preview` 提前提交，等价计算均在统一缓存中共享、验证与复用。

- 配套推理侧控制面与 D1/D3 校验库：[self-speculation](https://github.com/xchang1121/self-speculation)
- 架构推导与机制细节：[透明计算缓存与 ThinkFS 架构文档](docs/transparent-cache-architecture.md) · [外部 `specd` 后端说明](docs/specd-backend.md)

## 架构设计

1. **透明计算缓存与预测无关复用**：[`LocalExecutionSession`](src/runtime-engine.ts) 以标准化 `ActionKey` 与父检查点合并多源在途计算；预测撤回仅解除句柄订阅，不影响仍有价值的物理执行。外层工具未命中或长命令提前中止时，已独立封存的子进程树与文件读集仍留在共享池中服务后续 `Actor` 或兄弟分支。
2. **ThinkFS `identity-blocks` 与 `LayeredMap` CoW 驱动**：[`src/thinkfs-fuse.ts`](src/thinkfs-fuse.ts) 与 [`src/workspace-sandbox.ts`](src/workspace-sandbox.ts) 按 `thinkfs -> overlayfs -> in_memory` 自动级联降级；启用 ThinkFS 时通过 `--from <baselineBranch>@0` 按目录摘要复用未变更子树并安全中止已取消挂载，结合 [`LayeredMap`](src/primitives.ts) 消除高频结构捕获时的 O(N) 映射复制。
3. **零启发式拥塞隔离与输入稳定性校验**：通过 Linux `cgroup v2` 权重（`PI_DOMAIN_PRIORITY`，[`src/linux-execution-domain.c`](src/linux-execution-domain.c)）天然隔离后台投机与前台 `Actor` 争抢，取代经验抢占阈值；[`src/git-index.ts`](src/git-index.ts) 区分 `.git/index` 纯 `stat` 刷新与实质变动，[`src/linux-process-backend.ts`](src/linux-process-backend.ts) 按 `nonAtimeDigest` 严格核验后放行纯 `relatime` 引起的 `atimeNs` 前进。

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

## 快速开始与使用

环境要求：Node.js `>= 22.19.0`。在仓库根目录运行 `npm ci` 完成依赖安装与构建。

### 1. 原生后端：透明计算缓存 + ThinkFS / eBPF（默认）

Linux 宿主机需具备 `cgroup v2`、内核 BTF、eBPF tracing/kprobe 与 `bpf_loop`。安装本地执行域与观察器并启动 Pi：

```sh
npm run setup:linux
sudo ~/.local/bin/pi-speculative-domain --user "$(id -u)" env PATH="$PATH" "$(command -v pi)" -e /path/to/pi-speculative-action
```

- **启用 ThinkFS（推荐）**：确保 `thinkfs` 与 `fusermount3` 在 `PATH`（或设置 `PI_SPEC_THINKFS`），并在 `PI_SPEC_THINKFS_STORE_DIR`（默认自动探测临时目录与 `/mnt/verity/tmp`）挂载开启 `verity` 的文件系统；保持默认 `"sandboxDriver": "auto"`（或 `--sandbox-driver auto`）即可优先启用 ThinkFS，不满足条件时自动回退。
- **Pi 扩展交互与配置**：`/speculative-action on | off` 切换预测开关（关闭时透明缓存与子计算复用仍生效）；`/speculative-action status` 查看驱动、命中率与复用统计。配置文件支持 `<agent-dir>/speculative-action.json` 与 `.pi/speculative-action.json`（字段见 [`src/config-schema.ts`](src/config-schema.ts)）；原生构建选项见 [`src/setup-linux-process-backend.mjs`](src/setup-linux-process-backend.mjs)。

| 环境变量 | 说明 |
| --- | --- |
| `PI_SPEC_THINKFS` | 指定 `thinkfs` 二进制路径 |
| `PI_SPEC_THINKFS_STORE_DIR` | 指定具备 `fs-verity` 能力的 ThinkFS store 根目录（默认含 `/mnt/verity/tmp`） |
| `PI_SPEC_BACKEND=native \| specd` | 切换默认原生后端与可选外部 `specd` daemon（[`docs/specd-backend.md`](docs/specd-backend.md)） |
| `PI_SPEC_HELD_EXEC_OBSERVER` | 指定具备观测权限的 `held-exec` 观察器路径 |

### 2. SDK 嵌入与基准评测

- **嵌入式接入与自定义工具**：通过 [`src/index.ts`](src/index.ts) 导出的 `createSpeculativeActionHost`、`defineSpeculativeStep`、`defineSpeculativeTool` 接入（示例见 [`examples/speculative-tool.ts`](examples/speculative-tool.ts)）；外部子进程通过 `subcomputeEnvironment()` 经 Unix socket / Windows named pipe 接入（见 [`test/subcompute-client.mjs`](test/subcompute-client.mjs)、[`test/subcompute-client.py`](test/subcompute-client.py)）。
- **验证与基准**：SWE-bench 在线/离线回放评测见 [bench/README.md](bench/README.md)，变更记录见 [CHANGELOG.md](CHANGELOG.md)。

```sh
npm run check
npm run bench:check
npm test -- --maxWorkers=1 --no-file-parallelism
```
