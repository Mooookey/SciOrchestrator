# SciOrchestrator

修订时间　2026-12-05 23:11（北京时间）

科研自动化框架的源码仓库。通用 Harness 通过 SSH 管理动态单卡主机，支持显式显存预算下的同卡多 run、实验级独占和共享队列。入口、配置与旧批次续办见 [Harness 调度与运行](tools/harness/README.md)。实验源码、训练数据和本机凭证由各自的入口管理。

| 目录 | 内容 |
|---|---|
| `cur_exp_guidance/harness/` | 开工清单、角色、派发 Prompt、交接与服务契约 |
| `tools/harness/` | 通用调度 CLI、SQLite、Linux `job_runner.py`、历史批次接口及测试 |
| `tools/research-transfer/` | 本机上传与核验 worker、云端源队列及测试 |
| `tools/codex-notify/` | Windows Codex 对话逐条转发到飞书与开关脚本 |
| `.codex/` | 角色和 Hook 配置 |
| `legacy/cloud/` | 两台旧 runner 的独立源码快照 |

## 分发

以后在本仓库修改并提交，再分发同一个提交。修改角色提示词用 [prompts](cur_exp_guidance/harness/prompts) 和 [.codex/agents](.codex/agents)。新批次通过 `binding.json` 的 `plan_ref` 和 `plan_sha256` 指向科学方案。详见 [开工清单](cur_exp_guidance/harness/REQUIREMENTS.md)。

```powershell
python -B distribute.py research --to F:/Research
python -B distribute.py research --to F:/Research --check
```

云端节点使用稳定根目录 `/root/autodl-tmp/SciOrchestrator`。有仓库副本时运行：

```bash
python3 -B distribute.py cloud --to /root/autodl-tmp/SciOrchestrator
```

仅有 research MCP 时，用 `distribute.py cloud-bundle` 生成提交限定的包，通过具名路由把包送入同版分发脚本的 `install-cloud --to /root/autodl-tmp/SciOrchestrator`。Windows 与云端分发都写入 `.sci-orchestrator-revision`，可在相同命令上加 `--check` 校验。批次绑定填云端 `tools/harness/runner.py` 的路径及实际 SHA-256。源码检出、数据、旧实验工作树和运行目录与工具部署分别管理。

控制端可以直接运行源码仓库内的 CLI，默认从上级 Research 根查批次。其他检出位置用 `SCIORCHESTRATOR_RESEARCH_ROOT` 指明 Research 根。Codex 从工作区启动 Hook，项目配置变化后在 `/hooks` 核验信任。

Windows 上可在批次开工时开启 [飞书通知](tools/codex-notify/README.md)，转发选定 Codex 对话的中途简报和最终回复。

## 历史恢复

逐节点的旧工具归档位于云端 `/root/autodl-tmp/SciOrchestrator/legacy/`，附 SHA-256。历史工作树分支仍可从 HER-GF Git 读取。历史批次绑定记录的是当时实际路径，恢复时可使用该节点的旧 runner 快照和源提交。
