# Pi 投机执行与子计算复用

## 开箱即用快速开始

需要 Node.js 22.19 或更新版本。从源码使用时，先在仓库根目录运行一次 `npm ci`，安装时会自动构建扩展。Linux x86_64 和 aarch64 使用官方静态发布包，无需编译工具链。

### 零配置自动下载模式

```sh
pi -e /path/to/pi-speculative-action
```

首次启动时，如果没有可连接的服务或本地可执行文件，扩展会自动下载 [v0.2.2-spec-beta](https://gitcode.com/aideveloper/capsule_public/releases/v0.2.2-spec-beta)，校验内置 SHA-256 和包内清单，生成 `specd.toml` 并托管启动。整个过程无需 sudo。尚未授权观察器时，依赖完整读集的复用会受限。

### 一键满血激活

在仓库根目录运行以下命令，启用 eBPF 读集、Bash 缓存、20 类子计算复用和跨会话缓存。

```sh
npm run setup:specd
```

脚本检查 `/dev/fuse` 和 `systemd-run`，安装或验证发布包，检查配置，再启动或重启托管服务并确认 socket 可用。首次为观察器授权只需一次 `sudo setcap`。如果跳过或授权失败，脚本会打印可稍后执行的命令。实际读集和重放能力还取决于内核与文件系统，可在 Pi 内查看 `replay=on`。重装后新观察器文件需要重新授权。

- `npm run setup:specd -- --check` 只读检查，不安装、不提权、不启动服务。
- `npm run setup:specd -- --no-observer` 跳过 sudo。`--no-restart` 只安装和检查，`--force` 重新下载。可用 `--version`、`--url`、`--dir` 指定版本、下载目录 URL 和专用安装目录。
- `/speculative-action on` 开启预测。`/speculative-action status` 查看连接、优先级、重放模式和复用统计。
- `/speculative-action setup` 检查并补齐发布包和配置，按需提示授权命令。授权或修改配置后，运行 `/speculative-action restart` 发布当前改动、重启托管服务并重连。多个工作区共用服务，重启会中断其他连接。

默认安装位置为 `${XDG_DATA_HOME:-$HOME/.local/share}/pi-spec-specd`。托管的 `specd.toml` 启用 `merge`、`actor_bash_cache` 和 `experimental.reuse` 下的 `enabled`、`replay`、`auto_builtins`、`persist`，持久化阈值为 20 毫秒。遇到旧版 specd 时会探测其支持的配置。要自行维护文件，去掉首行的 `# Managed by pi-speculative-action` 标记，或直接指定 `PI_SPEC_SPECD_CONFIG`。升级保留 `data/` 和自定义配置。

| 环境变量 | 用途 |
| --- | --- |
| `PI_SPEC_SPECD_AUTODOWNLOAD=0` | 禁止缺包时自动下载，仍可使用本地包或已运行的服务 |
| `PI_SPEC_SPECD_RELEASE_URL` | 指向可信镜像的版本目录。自定义地址需提供同名 `.tar.gz.sha256` 文件 |
| `PI_SPEC_SPECD_CONFIG` | 指定已有的 TOML 文件，优先于包内配置和托管配置 |
| `PI_SPEC_SPECD_MANAGED_CONFIG=0` | 关闭托管配置的生成和加载 |
| `PI_SPEC_SPECD_PACKAGE` | 指定包含 `bin/specd` 的目录，适用于 `--dir` 安装 |
| `PI_SPEC_SPECD_NETWORK=0` | 禁止命令访问网络与本地服务（默认允许网络；触碰网络的命令会自动跳过子计算复用） |

PatternAware、Drafter 和 Self-Speculation 提前发出工具调用，Actor 和这些调用可以互相复用经过验证的计算成果。全局配置放在 `<agent-dir>/speculative-action.json`，项目配置放在 `.pi/speculative-action.json`。[配置定义](src/config-schema.ts) · [specd 后端配置、复用边界与排障指南](docs/specd-backend.md)

## 扩展的执行后端 specd

扩展通过 Unix socket 使用 `thinkspec.v2`。预测走 Speculate，Actor 的 Bash 和文件工具走 Execute，由 specd 验证并采纳命中结果。会话中的改动在任务结束时通过 Flush 发布，退出时再发布并脱离会话。命令默认允许网络（设置 `PI_SPEC_SPECD_NETWORK=0` 可禁用），只读挂载工具链。服务不可用时，Pi 直接在工作区执行工具，暂停投机，10 秒后下次调用重试。连接中断时不会自动重跑结果未知的命令。

1. 优先连接 `PI_SPEC_SPECD` 指定的 socket，其次为 `$XDG_RUNTIME_DIR/specd.sock` 或 `/tmp/specd-<uid>/specd.sock`。
2. 都未监听时，设置 `PI_SPEC_SPECD_AUTOSTART=0` 可禁止自动启动。否则依次查找 `PI_SPEC_SPECD_BINARY`、`$PI_SPEC_SPECD_PACKAGE/bin/specd`、包内的 `vendor/specd/<platform>-<arch>/bin/specd` 和 `specd-pkg/bin/specd`、托管目录的 `bin/specd`、`~/.local/bin/specd`。显式指定二进制或包路径时不会自动下载。
3. 自动启动的 daemon 在默认 socket 监听，数据目录为 `${XDG_DATA_HOME:-$HOME/.local/share}/pi-spec-specd/data`，可供多个工作区共用。Linux 上优先使用 `systemd-run --user --scope -p Delegate=yes`，可通过 `PI_SPEC_SPECD_SYSTEMD=0` 关闭。
4. 支持官方 `share/specx/manifest.json` 和 `libexec/specx/observer/observe`，也支持独立包的 `libexec/specd-observer/observe` 和 `share/specd/default-reuse.toml`。环境变量 `PI_SPEC_SPECD_OBSERVER` 和 `PI_SPEC_SPECD_CONFIG` 优先。已运行的 daemon 沿用自己的配置。

发行包根目录的 `manifest.json` 示例结构为 `{"version":"1.0.0","target":{"os":"linux","arch":"arm64"},"sha256":{"bin/specd":"<64 位十六进制摘要>"}}`。启动前检查平台、架构和列出的文件摘要。单个摘要字符串只校验主程序。也支持没有清单的独立可执行文件。

`PI_SPEC_SPECD_ON_DIVERGED` 决定重连时如何处理尚未发布的改动，默认 `publish` 合并无冲突的改动，`refuse` 拒绝打开，`discard` 丢弃未发布的改动。诊断记录在 `<agent-dir>/speculative-action/thinkfs/<cwd 哈希>.events.jsonl`，其中 `task.specd` 记录服务次数、Actor 和投机各自的子进程复用次数及毫秒数。`exec_end` 记录单次运行和服务各阶段耗时（微秒）。

## 接入自己的工具或后端

加载本包扩展后，用 `pi -e /absolute/path/to/speculative-tool.ts` 加载[可运行的工具示例](examples/speculative-tool.ts)。示例的两个工具共享报表计算，写文件的工具在分支提交时发布结果。覆盖同名基础工具时，先注册覆盖工具，再加载本扩展。

直接嵌入时，可向 `createSpeculativeActionHost` 传入 `config`、`trustedSteps` 或自己的 `executionSession`。公开会话类型经包的 `/core` 导出。[Host API](src/index.ts) · [会话签名](src/execution-session.ts) · [工具 API](src/speculative-tool.ts)

## 接入外部程序

在 Host 管理的工具调用中取得 `await subcomputeEnvironment()`，把 `PI_SUBCOMPUTE_SOCKET` 和 `PI_SUBCOMPUTE_CONTEXT` 传给子进程。通过 Unix socket 或 Windows named pipe 逐行交换 JSON。一个令牌有效期间可以在同一连接上连续计算多个步骤。

- **客户端计算**。先发送 `compute`，提交命名空间、键和已知输入。`hit` 直接返回结果。`miss` 返回步骤令牌与快照元数据，需要内容时带上 `includeInputContent: true`。发现更多输入时，发送 `observe` 并等待 `observed` 后读取。用同一令牌 `publish` 结果。可运行的客户端见 [JavaScript](test/subcompute-client.mjs) 和 [Python](test/subcompute-client.py)。
- **宿主计算**。注册受信步骤后，用 `compute` 提交 `inputDigest`。收到 `input` 时发送原始字节，解码 `hit` 或 `published` 后发送 `consumed`，等待 `ready`。默认存储按工作区隔离。配置解析示例展示了何时可以跨工作区共享。[受信步骤示例](examples/config-parsing.ts)

Linux 上可用 `subcomputation.pythonImports: false` 关闭 Python 源码编译适配。自定义 uv 或 pyenv 安装可通过 `UV_PYTHON_INSTALL_DIR` 或 `PYENV_ROOT` 指定。

## 嵌入式 Host 的 Linux 进程复用

在 Linux 原生文件系统上构建。执行域需要 cgroup v2、内核 BTF、eBPF tracing/kprobe 与 `bpf_loop`。安装程序会检查构建依赖。

```sh
npm run setup:linux
sudo ~/.local/bin/pi-speculative-domain --user "$(id -u)" env PATH="$PATH" "$(command -v pi)"
```

子进程观测另需合格的 `PI_SPEC_HELD_EXEC_OBSERVER`。编译参数在 `config.nativeBuild`；修改后将底层配置保存为 JSON，执行 `npm run setup:linux -- --config /path/to/config.json` 再重启执行域。[安装与诊断脚本](src/setup-linux-process-backend.mjs)

## 嵌入式 Host 的 Windows 文件资源复用

对象租约助手使用 Python 3。可通过 `filesystem.windowsObjectLeaseCommand` 选择解释器，例如 `["py", "-3"]`。助手不可用时普通文件工具仍可执行。[Windows 文件测试](test/filesystem-lease.test.ts)

## 验证

```sh
npm run check
npm run bench:check
npm test -- --maxWorkers=1 --no-file-parallelism
```

[运行基准与读取报告](bench/README.md) · [历史变更](CHANGELOG.md)
