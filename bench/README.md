# 运行与读取基准

## 本地验证

```sh
npm run build
npm test
```

在合格的 Linux 执行域中可运行 `npm run bench:exec-boundary` 与 `npm run bench:overlay-probe`。从 Windows 触发 WSL 原生 Linux 校验见 [`scripts/wsl-verify.sh`](../scripts/wsl-verify.sh)。

## 模型任务与协同评测

```sh
npm run bench:ablation -- --instance axios__axios-5316 --prepare-only
npm run bench:ablation -- --instance axios__axios-5316 --prepared-run /path/to/prepared-run --label prepared
```

先通过 `--prepare-only` 准备任务环境与依赖，再将上层目录传给 `--prepared-run`。可通过 `--models-file`、`--actor provider/id`、`--drafter provider/id` 与 `--api-key-stdin` 指定模型端点（完整参数见 [`run.ts`](run.ts)）：

- `--sandbox-driver auto | thinkfs | overlayfs | in_memory`：切换或按顺序自动级联沙箱驱动（`auto` 优先使用 `thinkfs` + `fs-verity`）。
- `--pattern-aware --pattern-state <目录>`：启用模式预测或加载已学状态。
- `--self-speculation --self-speculation-endpoint <URL> --self-speculation-transport sidecar`：协同启用 D1/D3 推理侧自投机。

## 结果查看与计量口径

每次运行输出 `.result.json` 与 `.events.jsonl`，中断恢复可用 `node --import tsx bench/run-journal.ts <日志路径>` 查看已记录调用与等待时间（[日志恢复](run-journal.ts)）。所有收益均在单次运行内统计（不跨独立运行作墙钟差对比）：工具掩盖比 `H / T = ΣhiddenComputeMs / ΣtoolComputeMs`，端到端掩盖比 `H / E2E`，采纳等待 `W`（`adoptionWaitMs`）与净收益 `H - W`（及 `H / W`）单列输出，区间归因逻辑见 [`src/task-timing.ts`](../src/task-timing.ts)。
