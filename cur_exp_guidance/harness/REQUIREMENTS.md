# HER-GF 批次开工清单

## 通用 Harness 新批次

2026-12-11（北京时间）。新版使用 `tools/harness/orchestrator.py --workspace <工作区>` 和云端 `tools/harness/job_runner.py`。冻结执行包、科学原案和矩阵摘要，用原阅读索引生成器逐族校验阅读单。`open` 的可选比较清单记录授权项和输入依赖。登记候选在 `status` 可见，具备经审查的源码和已发布证据后用 `prepare` 冻结可执行作业。旧批次通过导入的历史账本续办。 [通用 Harness 命令](../../tools/harness/README.md)

- 先用 `node` 登记 GPU 节点、Python、runner 和实际显存预算，用 `queue` 建立共享队列。双 PRO6000 的项目队列绑定 node3、node4，单台从 `max_runs=8`、`vram_mib=95000` 开始。实测为并发 OOM 时逐次在受影响节点缩到 7、6、5、4。正在运行的租约沿原配置继续。科学计时同时记录同机并发负载和窗口。
- 有 `artifacts` 的作业领取前同时配置节点 `outbox`、`transfer_state`、`transfer_instance`、本机 `transfer_config`。两来源走独立 `drive` 队列，由一个实际 Windows 用户会话的 worker 协调。逐来源验证受限密钥的 `capabilities`，逐批核对两来源看到的夸克目录身份。本聊天的 Notify 用实际进度消息检查投递。 [归档与恢复](services/回传与归档.md)
- 首个正式作业领取后暂停共享队列，保持原租约的启动、事件接续、独立分析和归档能力。训练在原运行环境生成原生 Resume。独立有效结算和 `archive-wait` 整包读回后记录目录、包名、字节数、SHA-256 和回执；共享父件使用 `retain_source` 并发布带来源租约的输入引用。

## 旧版批次开工清单

修订时间　2026-12-09 15:04（北京时间）

可选飞书通知。在 Windows 上从本批调度对话运行 `./tools/codex-notify/start.ps1`，配置和关闭见[飞书通知说明](../../tools/codex-notify/README.md)。

新批次的状态、生成索引和运行交接保存在 `docs/agent/cloud/project/HER-GF/experiments/<北京时间批次>`。科学方案独立放在指定的外部 `plans` 目录，例如 `F:/Research/plans/HER-GF/<方案>/README.md`。该方案入口同层的 Markdown 作为一个冻结版本。历史阅读单可参照 `20261128-204303` 内的 `guidance/harness`。

- `binding.json` 填 `batch`、`plan_ref`、`plan_sha256`、`config`、`matrix`、`baseline`、`source_remote`、`scene`、`scene_root`、`seed`、`input`、`evaluation`、`quark_root` 和两个 `nodes`。`plan_ref` 指向外部方案入口，可写绝对路径或相对批次目录的路径。`input` 至少含相机和点云 SHA-256。
- 按下方示例填 `matrix.json`。待指令族用空 `items` 和零额度。依赖填写必须先覆盖的获准实验族。
- 首批可绑定 1–10 台节点。每台需填 `id`（SSH host alias）、`route`、`console_instance`、`repository`、`root`、`runner`、`runner_sha256`、`python`、`outbox`、`transfer_state`、`transfer_instance`、`transfer_config`、`enabled: true` 和字节预算 `expected_bytes`、`package_bytes`、`reserve_bytes`。用批次独立的 `root`。将 [runner.py](../../tools/harness/runner.py) 通过 research MCP 部署到各节点绑定的脚本路径，填该文件的 SHA-256。复用已工作的 Linux Python 和源码环境。GPU 资源由 runner 实测。
- 在夸克 `<quark_root>/<batch>` 预建批次目录。在本机 ResearchTransfer 为每个来源各建 `archive_mode: "drive"` 配置和独立运行目录。可在 `init` 时传 `--archive-mode drive`。配置的 `ssh_host`、`console_instance`、源队列和 outbox 与批次绑定对应。以有部署权限的连接准备源队列工具，再启动 `worker --peer-config <来源配置>（可重复）`。沿用专用受限密钥时，其 forced command 也要指到新版 `ssh_entry.py` 和本批来源队列。凭证入口及恢复见[归档指南](services/回传与归档.md)。
- 云端节点的统一工具根为 `/root/autodl-tmp/SciOrchestrator`。绑定使用 `tools/harness/runner.py` 和 `tools/research-transfer/transfer.py`，用实际 runner 文件计算 SHA-256。统一根下的 `.sci-orchestrator-revision` 对应源码仓库提交。
- 先用 `render-index` 预览已填好的[索引模板](INDEX.md)，核对方案章节、授权项、依赖及各角色的必读材料。再用 `preflight` 检查 `{"binding": <binding.json 内容>}`。修复网盘检查后可带 `"retry":true` 重试。首开 `open` 自动检查并生成批次 `INDEX.md`。节点预算包含一次运行新增输出、封包、源端读回暂存和余量。在跑时仍按实测空间领单。

## 三批共用节点与参考

三份绑定使用相同的 `group`。`batches` 按参考来源批、其余两批的顺序填写时间戳。`reference`、`reference_family`、`reference_node` 固定 B0 的比较名、族和来源节点。先开来源批，再逐一开其余两批。各批使用独立 runner `root`，在各节点配置中启用 `shared_gpu_lock`。`science_plan_ref` 与 `science_plan_sha256` 可固定对应的科学原案，`matrix_sha256` 固定执行矩阵。三批使用同一组多来源 Transfer 配置。

`item_requirements` 从比较 ID 指向所需证据名。派发时可在 `prepare.requires` 补充该行所需的实际证据。计时证据名应登记在 `group.same_node_artifacts`，领取时检查目标节点。候选池等冻结输入清单登记在 `group.frozen_manifests`。各族继续使用本族的 `reference` 和 `depends_on`。证据缺失只影响依赖它的比较。 [三批调度与证据发布](services/调度与状态.md#三批共享调度)

## 填写阅读索引

下例用一个获准族展示必填结构。将示例文件、章节和符号换成实际材料。文档路径相对科学方案入口目录，可以用 `#章节` 精确定位；省略章节表示读全文。源码路径相对模型 Git 仓库，填写实际符号。`scope` 可注明必读小节、例外规则或阅读目的。

```json
{
  "reading": {
    "root": {"always": [{"doc": "README.md#授权"}]},
    "archive": {"always": [{"doc": "README.md#归档要求"}]}
  },
  "families": [
    {
      "id": "EXP01",
      "folder": "EXP01_shared_autograd",
      "plan": "EXP01/README.md#派生实验",
      "items": ["A1"],
      "allowance": 2,
      "depends_on": [],
      "reading": {
        "code": {"always": [
          {"doc": "EXP01/算法规格说明书.md"},
          {"source": "hergf/model/state.py", "symbol": "PointStore"}
        ]},
        "review": {"always": [
          {"doc": "EXP01/概要设计说明书.md#接口契约", "scope": "核对实际触发路径和兼容边界"}
        ]},
        "execute": {
          "always": [{"doc": "EXP01/README.md#测量口径"}],
          "next": [{"doc": "EXP01/README.md#下一轮候选"}],
          "explore": [{"doc": "EXP01/README.md#派生实验"}]
        },
        "analysis": {"always": [
          {"doc": "EXP01/README.md#有效证据", "scope": "核对参考、分母和选模条件"}
        ]}
      }
    }
  ]
}
```

每个获准族的四个角色都须填写非空 `always`。可追加 `dispatch`、`next`、`resume`、`explore` 阶段材料。主调度和归档的框架必读内容由 Harness 提供，矩阵可在顶层 `reading` 中追加本批材料。开批前按下例计算摘要并预览；批次索引由 `open` 生成。

```powershell
$cli = 'F:/Research/tools/harness/harness.py'
$batch = '<北京时间批次>'
$plan = '<外部 plans 中的方案 README.md 路径>'
$binding = "<批次目录>/binding.json"
python -B $cli --input $plan plan-digest
# 将上一步输出写入 binding.json 的 plan_sha256。
python -B $cli --batch $batch --input $binding render-index
python -B $cli --batch $batch --input $binding open
```

