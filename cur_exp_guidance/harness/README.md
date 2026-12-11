# HER-GF 科研自动化入口

修订时间　2026-12-09（北京时间）

采用通用 Harness 的批次请见 [调度与运行](../../tools/harness/README.md)。以下为原 HER-GF 批次的执行与回查接口。

主 Sol High 组织 1–10 台单机单卡。开放批次共用 GPU 资源池，许可、配额、结算和证据按批保存在 SQLite。增删节点、自动选点与迁移见[调度与状态](services/调度与状态.md#共享-gpu-资源池)。

## 启动

1. 阅读[开工清单](REQUIREMENTS.md)。科学方案放在独立的外部 `plans` 目录。按[索引模板](INDEX.md)将方案章节、授权、依赖和各角色必读内容填进本批 `matrix.json`，再准备 `binding.json`、`config.json` 及夸克批次目录。用 `render-index` 预览填好的索引。
2. 用 [harness.py](../../tools/harness/harness.py) 执行 `open --input <binding.json>`。开批校验通过后，批次根目录生成 `INDEX.md`。用 `bind-root` 登记当前会话。实际输入通过文件或 stdin 提交，CLI 调用方式见[状态服务](services/调度与状态.md)。
3. 每族先实现、由独立 Sol 首审。需要退回时，由原 Astra 集中修订一次并提交新 SHA 和验证结果，随后结束审查交付。节点操作使用 `prepare → claim → start → watch`，正式运行固定完整 SHA，并核对参考、实际配置、容量和租约。执行与分析按族复用会话。六个子代理槽按[调度分工](agents/调度.md)使用。
4. `finished` 交独立分析和同一名归档角色。计算期间可异步上传，计时时尽量错开。资源池 GPU 工作排空后，通过 `power` 统一切到无卡，完成剩余传输、核验与回收，确认关机后 `close`。 [网盘与关机](services/回传与归档.md)

通用批次可按需使用 `controller` 批量派发已登记审查且准备完毕的比较。主调度从 `analysis_pending` 分配独立分析槽位，族会话继续负责配置、证据和探索。 [批量派发与集中监听](../../tools/harness/README.md#批量派发与集中监听)

## 可配置位置

| 配置 | 入口 |
|---|---|
| 科学方案与版本 | 新批次的 `binding.json` 中的 `plan_ref`、`plan_sha256`。用 `python -B F:/Research/tools/harness/harness.py --input <方案README> plan-digest` 计算摘要。 |
| 计划范围和训练输入 | `binding.json` 的 `matrix` 与 `config`。矩阵控制族、授权、依赖和配额，训练配置控制实际输入、评价、输出。 |
| 角色 Prompt | [驱动模板](prompts/实验驱动.md)、[共用实现与审查提示](prompts/实现与审查.md)、[探索提示](prompts/探索.md)及各[角色指南](agents)。模型声明在 [.codex/agents](../../.codex/agents)，六槽配置在 [.codex/config.toml](../../.codex/config.toml)。 |
| 主机与凭证 | 首批 SSH alias、AutoDL 实例名、路由和路径填在批次绑定，后续可用 `add-node` 扩容。网盘根与 `panel_password_file` 填在本机 ResearchTransfer 配置，由工具解锁对应实例。 |

`context {role,exp,stage,lease?,commit?,comparison?,prior_lease?,task?}` 生成可直接派发的正文。阶段使用 `dispatch`、`next`、`resume` 或 `explore`。取得实际会话 ID 后登记同一任务范围；`context {session}` 和 [Hook](../../.codex/hooks.json) 按登记范围重取材料。新 checkout 首次加载时在客户端核对配置和信任状态。

## 交接

`handoffs/<family>/implementation/<sha>.md` 记录实现。 `review/<sha>.md` 记录实际审查。`execution/<run>-aNN/{start,finished}.md` 记录命令、阶段及产物。`analysis/<run>-aNN.md` 记录结算、下一步和证据，`archive/<run>-aNN.md` 记录包和去向。状态库保存各类指针。跨实验族的整合与固化由后续任务处理。
