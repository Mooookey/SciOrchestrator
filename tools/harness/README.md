# Harness 调度与运行

修订时间　2026-12-11（北京时间）

`orchestrator.py` 是通用 CLI。每次操作读取所选工作区的 SQLite，节点和队列修改即时生效。Linux 主机部署 `job_runner.py`，执行环境和项目路径由每次比较指定。现有实验的历史接口见 [旧批次续办](#旧批次续办)。

## 工作区、节点和队列

```powershell
$cli = 'F:/Research/tools/harness/orchestrator.py'
$workspace = 'F:/Research/HarnessRuntime'
python -B $cli --workspace $workspace init
python -B $cli --workspace $workspace probe
```

CLI 通过 `--input <JSON 文件>` 或 `--input -` 接收对象。也可设置 `SCIORCHESTRATOR_WORKSPACE`，省略 `--workspace`。Research 的现有 Hook 从该环境变量或工作区根的 `.sci-orchestrator-workspace` 读取路径，再按已登记会话恢复比较或 lease。

| 操作 | 输入与行为 |
|---|---|
| `node` | `action=list/get/register/update/drain/resume/retire`。单节点操作传 `id`，注册和更新传 `config`。 |
| `probe` | 可传 `candidates` 主机列表。返回可达性、当前 GPU 信息、采样时间、源盘余量、在途租约和独占预约。 |
| `queue` | `action=list/get/create/update/pause/resume/delete`。队列名用 `id`，创建时填写 `mode`，可用 `shared` 或 `exclusive`。 |
| 移动和拆分 | `queue` 的 `move/remove/split` 接受 `batches` 和 `comparisons`，后者每项包含 `batch` 和 `comparison`。拆分同时填写新队列的 `mode`。 |
| 合并 | `queue` 的 `merge` 把 `sources` 中的队列合入目标 `id`，移走成员后删除源队列。清掉仍存在的预约后再合并或删队列。 |
| `open` | 命令行指定 `--batch`，输入可设默认 `queue`。单项队列通过 `queue move` 设置。 |
| `power` | 填 `node`、`target=cpu/off`，首次调用还需 `folder` 指向已建网盘目录。按返回阶段与 `retry` 续办该节点。 |

节点的 `runtime`、`python`、`runner` 为 Linux 绝对路径。默认使用对应 SSH alias，可选 `route` 接入已配置的 MCP 路由。可领单的主机需填写 `max_runs` 与 `vram_mib`。Agent 根据实际任务和观测配置两者；配置收紧时已领取的任务继续。

使用夸克归档的节点还需配置 `outbox`、`transfer_state`、`transfer_instance` 和本机 `transfer_config`。AutoDL 电源另需 `console_instance`。现有 ResearchTransfer 可以通过重复 `--peer-config` 装入来源，凭证仍由 Transfer 的本机配置引用。

## 批次比较清单

`open` 可以额外接收 `allowed_nodes` 和 `catalog`。前者列出本批可预约、领取的已登记节点。后者冻结每族额度和首次比较、公共参考、初始状态及逐项所需证据。两项均可独立使用。重复提交相同清单可以恢复开批流程。

```json
{
  "queue": "shared",
  "allowed_nodes": ["gpu-a", "gpu-b"],
  "catalog": {
    "families": [{"id": "F1", "allowance": 2, "items": ["A1"]}],
    "entries": [
      {"id": "B0", "family": "F1", "kind": "reference", "state": "ready", "requires": []},
      {"id": "A1", "family": "F1", "kind": "initial", "state": "waiting_dependencies", "requires": ["model", "timing"]}
    ]
  }
}
```

- `status --batch` 返回原始族清单及每条比较的当前状态。未准备项显示 `waiting_implementation`、`waiting_authorization`、`waiting_dependencies` 或 `ready`，已冻结作业显示 `prepared`。每项的 `missing` 列出缺失证据，`evidence_nodes` 列出已发布同机证据的节点交集。实施和授权交接后，以 `catalog-state {identifier,state}` 更新尚未准备的项。
- `publish-input {token,path,sha256,lease?,node?}` 在本批发布证据。使用已结算产物时填写其原 `lease`，控制器检查有效结算、归档回执及源件留存，并保护该引用直至使用批关闭。跨批共同输入向各使用批分别发布。两节点文件路径与内容均相同的输入可用同一份可移植绑定。实测计时等同机证据用同一 token 在各节点分别发布，带上准确的 `node`。
- `prepare {identifier,job,node?}` 只冻结就绪项。传入 `node` 可固定执行节点，`status.prepared_nodes` 保存实际绑定。有同机依赖时指定目标节点。控制器把已登记路径、内容摘要和原租约合入 `job.inputs`，runner 启动时逐文件核验。批次节点范围和单项绑定在预约、领取时生效。暂停共享队列可以阻止后续领取，原租约继续使用 `start`、`watch` 和归档接口。

## 运行接口

1. `prepare {identifier,job}` 冻结比较。 `job.steps` 是有序步骤，各项填写唯一 `name`、`argv`，可填相对输出目录的 `outputs`。参数支持 `{output}`、`{source}` 和 `{lease}`。可填 `env`，或者用 `repository` 与完整 `commit` 为每个 attempt 建独立 checkout。 `inputs` 填绝对 `path`、`sha256` 及可选的源 `lease`。用 `output_bytes`、`package_bytes` 表达源盘预算；`artifacts` 指定相对输出目录的入包文件。
2. `assign {role:"execute",session,comparison}` 登记该比较。 `claim {identifier,session,version,peak_mib,node}` 领取，也可用有序 `candidates` 替代 `node`。独占 run 可先 `reserve {node,identifier}` 等待主机排空，传 `cancel:true` 撤销。
3. `start {lease,session,version}` 按原 lease 幂等启动。 `watch {lease,seconds?}` 读取后续事件， `reconcile {lease}` 核对终态和断线状态。 `cancel {lease,session,version}` 用于确定尚未启动的 lease。未结算的步骤失败可用原节点及 `claim` 的 `retry` 继续原 lease，已完成步骤会跳过。新实验参数通过新比较登记。
4. `assign {role:"analysis",session,lease}` 登记独立分析， `settle {lease,session,version,verdict,evidence}` 记录结论。 `context {session}` 恢复该会话登记范围。 `status --batch <ID>` 查看比较、attempt 和资源占用。
5. 对已完结并有入包文件的 run 调用 `submit-archive {lease}`，用 `archive-wait {lease,seconds?}` 接收按速率更新的进度与核验回执。独立结算、回执和引用均满足后调用 `release {lease}`。需要继续使用源件时在 `job` 中填 `retain_source:true`，取得核验回执即可完成该次归档。 `close` 根据本批账本结束批次；共享节点可继续运行其他批次。

## 旧批次续办

- 用 `export {path,legacy_root,cloud:true,cutover:true}` 创建完整旧账本快照。最终导出前暂停旧版领取，等待已启动计算自然结束，暂缓旧账本和 Transfer 写入。远端产物保存在原处，快照保留路径、来源队列、包 ID、摘要和回执。 `allow_offline:true` 可保存可取得的内容，快照会逐来源登记不可达项。
- 用 `import --dry-run` 在独立工作区核对摘要及批次，正式导入传 `{path,runner_path,runtime,python}`。导入不改原目录。同一快照重复导入会返回已导入，目标目录已有其他状态时会报告冲突。按主机配置容量，再给开放批次分配队列。原始账本保留用于回退。
- 通用批次和旧账本以原批次 ID 关联。 `legacy {action,payload}` 查询原账本或办理导入的 `watch`、`reconcile`、`assign`、`settle`、`submit-archive`、`archive-wait`、`release`。旧补评用 `retry-evaluation` 独占原节点。新比较使用通用 `prepare` 提交实际项目命令。
- 通用工作区也可用 `export {path}` 快照整个本地控制状态，导入到另一个工作区路径。节点或仓库迁移后通过已记录的配置与产物引用重新核对远端可达性。
