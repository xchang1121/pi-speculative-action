# 运行与读取基准

## 本地验证

```sh
npm run build
npm test
```

在合格的 Linux 执行域中可运行 `npm run bench:exec-boundary` 与 `npm run bench:overlay-probe`。从 Windows 验证原生 Linux checkout 的入口及环境参数见 [WSL 脚本](../scripts/wsl-verify.sh)。

## 模型任务与离线回放

```sh
npm run bench:ablation -- --instance axios__axios-5316 --prepare-only
npm run bench:ablation -- --instance axios__axios-5316 --prepared-run /path/to/prepared-run --label prepared
```

先在准备好的 checkout 安装任务依赖，再把其上一级目录传给 `--prepared-run`。模型请求会产生 API 费用。默认 DeepSeek 使用 `DEEPSEEK_API_KEY`。自建端点可传 `--models-file`、`--actor provider/id`、`--drafter provider/id`，通过 `--api-key-stdin` 提供同一供应方的密钥。[选项](run.ts)

常用标志：
- `--sandbox-driver auto | thinkfs | overlayfs | in_memory`：切换或自动级联选择工作区沙箱驱动（`auto` 优先启用 `thinkfs` + `fs-verity`，不可用时自动回退）。
- `--pattern-aware --pattern-state <目录>`：启用模式预测或加载已学状态。
- `--self-speculation --self-speculation-endpoint <URL> --self-speculation-transport sidecar`：协同启用 D1/D3 推理侧投机。

## 查看结果

每次模型运行都会写入 `.result.json` 与 `.events.jsonl`。中断后可用 `node --import tsx bench/run-journal.ts <日志路径>` 查看已写入的调用、参数和等待下界。补丁候选的任务测试结果需由对应项目的评测程序验证。

同一条轨迹的收益严格在单次运行内计量：掩盖比例为 `H / T = ΣhiddenComputeMs / ΣtoolComputeMs`，端到端掩盖为 `H / E2E`，采纳等待 `W`（`adoptionWaitMs`）与净收益 `H - W`（及 `H / W`）独立单列展示，不跨越两次独立运行做墙钟差对比。计算区间、汇总与报告字段见 [计时实现](../src/task-timing.ts) 和 [日志恢复](run-journal.ts)。
