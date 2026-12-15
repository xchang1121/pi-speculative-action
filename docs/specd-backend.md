# `specd` 执行后端指南（可选后端、复用边界与排障）

> [!NOTE]
> 默认运行模式下，`pi-speculative-action` 直接使用内置的**原生透明计算缓存 + ThinkFS / OverlayFS / eBPF** 执行后端（详见 [README](../README.md) 与 [透明计算缓存与 ThinkFS 架构文档](./transparent-cache-architecture.md)）。当显式设置 `PI_SPEC_BACKEND=specd`、`PI_SPEC_SPECD` 或配置 `executionBackend: "specd"` 时，才会切换到本文所述的外部 `specd` 守护进程后端。

本文档说明显式启用 `specd` 执行后端时的推荐配置、三层 Bash 复用与缓存边界、离线/镜像部署方式，以及 Linux / WSL2 环境的排障方法。

---

## 1. 快速启用与状态检查

### 两种启动方式
- **零配置自动引导（免 sudo）**：直接运行 `pi -e /path/to/pi-speculative-action`。Linux `x86_64` / `aarch64` 首次运行会自动拉取官方静态发布包（默认 `v0.2.2-spec-beta`）、校验 SHA-256、生成最优托管 `specd.toml` 并托管拉起 `specd`。
- **一键满血激活（推荐，启用 eBPF 读集 + Bash 缓存 + 子计算复用 + 跨会话缓存）**：
  ```sh
  npm run setup:specd
  npm run setup:specd -- --check
  ```
  仅首次需要一次 `sudo setcap cap_bpf,cap_perfmon+ep <observe>`，无需在宿主机安装 Rust、`gcc`、`clang`、`bpftool`、`libfuse-dev` 或 `bubblewrap`（官方发布包均已静态内置）。

### Pi 内斜杠命令
- `/speculative-action on` / `off`：开启或关闭投机预测（即使预测关闭，Actor 的 Bash 缓存与子计算复用在 `specd` 就绪时仍自动生效）。
- `/speculative-action status`：查看 `specd` 版本、cgroup 调度模式、`replay=on/off`、命中率与子计算复用耗时；若尚未授权观察器，会直接给出可复制的 `sudo setcap` 命令。
- `/speculative-action setup`：检查并补齐托管发布包与 `specd.toml`。
- `/speculative-action restart`：发布当前改动、平滑重启托管 `specd` 并重连（多工作区共用同一 daemon，重启会中断其他工作区连接）。

---

## 2. 推荐的 `speculative-action.json` 策略配置

放置在 `<agent-dir>/speculative-action.json`（全局）或 `<workspace>/.pi/speculative-action.json`（项目级）：

```json
{
  "enabled": true,
  "reuseEnabled": true,
  "drafterEnabled": true,
  "patternAware": {
    "enabled": true
  },
  "draftModel": "<provider>/<fast-model-id>"
}
```

- 不设置 `draftModel` 时，Drafter 默认沿用当前 Actor 模型；建议指定响应更快的小/中模型以获得更高预测提前量。
- 仅想使用零模型成本的本地预测 + Bash 缓存 + 子计算复用，可将 `"drafterEnabled": false`、保持 `"patternAware": { "enabled": true }`。

---

## 3. 托管 `specd.toml` 与 Bash 三层复用边界

未显式指定 `PI_SPEC_SPECD_CONFIG` 且包内无自带配置时，扩展会在 `${XDG_DATA_HOME:-~/.local/share}/pi-spec-specd/specd.toml` 自动维护以下经过消融验证的最优配置：

```toml
# Managed by pi-speculative-action (override with PI_SPEC_SPECD_CONFIG)
[adoption]
merge = true

[shortcuts]
actor_bash_cache = true

[experimental.reuse]
enabled = true
replay = true
auto_builtins = true
persist = true
persist_min_ms = 20
```

如需自定义，可删去首行 `# Managed by pi-speculative-action` 注释，或通过 `PI_SPEC_SPECD_CONFIG=/path/to/specd.toml` 指定独立配置文件（升级不会覆盖自定义配置或 `data/` 目录）。

### 三层 Bash 复用机制

| 复用层级 | 适用范围 | 触发条件 |
|---|---|---|
| **1. 整条 Bash 投机命中** | **任意 Bash 命令**（读写均可） | 投机先执行完或运行中等待合并；工作区未变时走 `OutputOnly` / `POINTER` 零拷贝切换，工作区有无关变动时通过 eBPF 读集验证并按需 `MERGE` 合入 |
| **2. 整条 Bash Actor 历史缓存**（`actor_bash_cache`） | **任意 Bash 命令**（无需前置投机） | 整条命令文本、`cwd`、`env` 相同，有完整读集且未访问网络；只读直接返回，写入型在满足安全条件时从不可变快照原位恢复产物 |
| **3. 子进程级复用**（`auto_builtins` + `persist`） | **跨不同外层命令（如增删 `\| tail`、`&& echo`、subshell）及改部分源码后复用内部未受影响子进程** | 命中内置或自定义声明规则，通过 eBPF 子树读集校验；`persist = true` 下重启 `specd` 或新开会话仍可复用，离线改文件仅精确失效受影响子进程 |

### 默认开启的 20 类内置子进程（`auto_builtins = true`）
- **C/C++ 编译、链接与归档**：`gcc`/`g++`/`clang`/`clang++`/`cc`/`c++`（`-c` 声明式产物重放，支持 GNU Make jobserver FD；非 `-c` 链接步按观测写入重放）、`ar`/`llvm-ar`/`ranlib`
- **Rust / Go**：`rustc`、`go test`、`go vet`
- **Python / Node**：`python`/`python3`（`-m pytest`、`-m unittest` 与普通脚本）、`pytest`、`node`（`pytest` 支持 `.pytest_cache` 首次幂等复用并跳过相同缓存重写，遇到 `--lf`/`--ff`/`--sw`/`--cache-*` 自动退让）
- **静态检查、打包与搜索**：`ruff`、`mypy`、`flake8`、`eslint`、`tsc`、`esbuild`、`swc`、`biome`、`vitest`、`jest`、`rg`、`fd`、`jq`
- **只读 Git 查询**：`git status`、`git diff`、`git log`、`git show`、`git grep`、`git ls-files`、`git rev-parse`（不拦截任何写入型 git 子命令）
- **输入与输出归一化**：
  - 统一过滤 `SHLVL`、`_`、`OLDPWD`、`MAKEFLAGS`、`MFLAGS`、`MAKELEVEL` 等 shell 噪声环境变量；
  - 跨管道输出等价归一化（先跑 `cmd` 再跑 `cmd | tail` 可直接复用，保留 `/dev/null` 与 `2>&1` 区分，下游 `EPIPE` 截断自动放弃录制）；
  - 普通只读文件重定向（`< file`）及文件型 heredoc 通过 `pread` 无偏移副作用地计算 SHA-256 纳入身份；管道输入安全退让不消耗字节。

### 按需启用：通用叶子子进程复用（`generic_leaves`）
- 对**不在 20 类内置清单中、且会反复独立执行的重型自定义项目二进制**（如项目编译出的大型 C++/Rust 独立测试程序 `./my_heavy_bench`），可在自定义 `specd.toml` 中开启：
  ```toml
  [experimental.reuse]
  enabled = true
  replay = true
  auto_builtins = true
  generic_leaves = true
  generic_min_ms = 10
  persist = true
  ```
- 默认关闭原因：实测在短进程密集、高 Miss 脚本中会带来约 5%–12% 的 Miss 追踪税，因此保留为项目按需开关（也支持环境变量 `SPECD_REUSE_GENERIC=1`）。

### 不会复用的边界（正确性底线）
- 在允许联网的会话中实际访问了网络或本地 socket 的子进程；
- 同条 Bash 命令中读取了前序兄弟进程刚写入文件的子进程（`ReadSibling`）；
- 读取了管道/tty/socket `stdin`、或输出重定向到普通文件（`> log`）的子进程；
- 同一输入下多次运行结果不一致的非确定性命令（自动标记 `Unstable`）。

---

## 4. 离线与内网镜像部署

1. **内网 HTTP 镜像**：将 `thinkprocess-speculation-<ver>-linux-<arch>.tar.gz` 与同名 `.tar.gz.sha256` 放到内网目录，配置：
   ```sh
   export PI_SPEC_SPECD_RELEASE_URL=https://mirror.internal/specd/v0.2.2-spec-beta
   npm run setup:specd
   ```
2. **完全离线环境**：提前将发布包解压到某目录（或 `~/.local/share/pi-spec-specd`），然后设置：
   ```sh
   export PI_SPEC_SPECD_AUTODOWNLOAD=0
   export PI_SPEC_SPECD_PACKAGE=/opt/specd-0.2.2-beta
   ```
3. **沙箱断网模式**：默认允许命令联网（并在观察到网络访问时自动跳过复用）；如需严格断网，可设置 `PI_SPEC_SPECD_NETWORK=0`。

---

## 5. 环境要求与常见排障

| 现象 | 原因与排查方法 |
|---|---|
| `status` 显示 `replay=off` 或提示 `Read-set observer inactive` | `observe` 尚未授予 `CAP_BPF`/`CAP_PERFMON`，或当前内核/文件系统不支持 eBPF/fs-verity。执行 `npm run setup:specd`（或按提示执行 `sudo setcap cap_bpf,cap_perfmon+ep <observe>`），然后运行 `/speculative-action restart`。 |
| 升级后 `replay` 突然变为 `off` | 替换 `observe` 二进制会清除原有 Linux file capabilities，需重新执行一次 `npm run setup:specd`（或 `sudo setcap`）并重启 daemon。 |
| `specd` 报告无法使用 FUSE 工作树（回退 native 树，无读集） | 检查 `/dev/fuse` 权限及 `fusermount3`，并确保 `${XDG_DATA_HOME:-~/.local/share}/pi-spec-specd/data` 位于支持 **fs-verity** 的 Linux 本地文件系统（如 ext4/btrfs/f2fs，切勿放在宿主机共享挂载目录如 `/mnt/c` 或 macOS 共享挂载上）。 |
| WSL2 环境下启用 fs-verity / FUSE | 需内核开启 `CONFIG_FUSE_FS`、`CONFIG_FS_VERITY`、`CONFIG_DEBUG_INFO_BTF`；若根文件系统未开 `verity` 特性，可在支持 `verity` 的 ext4 环回盘上设置 `XDG_DATA_HOME`。 |
| `priority=nice` 而非 `priority=cgroup` | 当前会话未提供可委托的 user systemd scope（或设置了 `PI_SPEC_SPECD_SYSTEMD=0`）。可运行 `systemd-run --user --scope -p Delegate=yes -- true` 验证，不可用时自动平滑回退 `nice`，不影响功能正确性。 |
| 查看详细耗时与命中诊断 | 检查 `<agent-dir>/speculative-action/thinkfs/<cwd哈希>.events.jsonl`，其中 `exec_end` 记录单次 `forkUs`/`execUs`/`sealUs`/`diffUs`/`serve`，`task.specd` 汇总 `served`、`reused`、`reusedMs`、`priority` 与 `replay`。 |
