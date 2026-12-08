# HER-GF 批次开工清单

修订日期　2026-12-08（北京时间）

可选飞书通知。在 Windows 上从本批调度对话运行 `./tools/codex-notify/start.ps1`，配置和关闭见[飞书通知说明](../../tools/codex-notify/README.md)。

新批次目录在 Research 工作区的 `docs/agent/cloud/project/HER-GF/experiments/<北京时间批次>`。可参照同级历史批次 `20261128-204303` 内的 `binding.json` 和 `config.json` 准备输入。

- `binding.json` 填 `batch`、`plan_ref`、`plan_sha256`、`config`、`matrix`、`baseline`、`source_remote`、`scene`、`scene_root`、`seed`、`input`、`evaluation`、`quark_root` 和两个 `nodes`。文件路径可相对批次目录。 `input` 至少含相机和点云 SHA-256。方案摘要覆盖入口目录内的 Markdown。
- 执行矩阵用 `{"families":[{"id":"EXP01","folder":"EXP01_shared_autograd","plan":"EXP01_shared_autograd/README.md#派生实验","items":["A1"],"allowance":2,"depends_on":[]}]}`。`plan` 相对科学 Plan 入口目录。待指令族用空 `items` 和零额度。依赖指必须先覆盖的获准实验族。
- 每台节点需填 `id`（SSH host alias）、`route`、`console_instance`、`repository`、`root`、`runner`、`runner_sha256`、`python`、`outbox`、`transfer_state`、`transfer_instance`、`transfer_config`、`enabled: true` 和字节预算 `expected_bytes`、`package_bytes`、`reserve_bytes`。用批次独立的 `root`。将 [runner.py](../../tools/harness/runner.py) 通过 research MCP 部署到两台绑定的脚本路径，填该文件的 SHA-256。复用已工作的 Linux Python 和源码环境。GPU 资源由 runner 实测。
- 在夸克 `<quark_root>/<batch>` 预建批次目录。在本机 ResearchTransfer 为两台各建 `archive_mode: "drive"` 配置和独立运行目录。可在 `init` 时传 `--archive-mode drive`。配置的 `ssh_host`、`console_instance`、源队列和 outbox 与批次绑定对应。以有部署权限的连接准备源队列工具，再启动 `worker --peer-config <第二台配置>`。沿用专用受限密钥时，其 forced command 也要指到新版 `ssh_entry.py` 和本批来源队列。凭证入口及恢复见[归档指南](services/回传与归档.md)。
- 两台的统一工具根为 `/root/autodl-tmp/SciOrchestrator`。绑定使用 `tools/harness/runner.py` 和 `tools/research-transfer/transfer.py`，用实际 runner 文件计算 SHA-256。统一根下的 `.sci-orchestrator-revision` 对应源码仓库提交。
- 用 `preflight` 检查 `{"binding": <binding.json 内容>}`。修复网盘检查后可带 `"retry":true` 重试。首开 `open` 自动检查。节点预算包含一次运行新增输出、封包、源端读回暂存和余量。在跑时仍按实测空间领单。

