# 实验阅读矩阵与原规则替换索引

下表是 2026-11-28 批次的阅读矩阵。新批次用自身的执行矩阵和科学方案，入口见 [README](README.md)。

修订时间　2026-11-28 17:25（北京时间，UTC+8）

先在下表找到实验族，再从执行单的「派发阅读单」取各角色需要的前序说明书、公共小节、实际源码和交接。主 Agent 发许可时填入本批实际状态与 MCP 路由。运行中采用[全局规范](SPEC.md)。已有参考实现可以直接使用；涉及另一族的接口时，只对确实需要它的变体增加依赖。

| 实验执行单 | 授权范围 | 就绪条件与起点 | 首个源码入口（固定 SHA） |
|---|---|---|---|
| [EXP01 位置与属性网络的精确共享前后向](experiments/EXP01_shared_autograd/执行单.md) | 常规 | 已有布局映射可直接使用；A6 依赖本族 dense/shared 两条已实现路径。 | [hergf/model/state.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/model/state.py) |
| [EXP02 精确键、专家桶与增量拓扑布局](experiments/EXP02_key_layout/执行单.md) | 常规 | K1 直接消费现有拓扑事件；K2、K3 在本族增量映射上推进。 | [hergf/model/state.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/model/state.py) |
| [EXP03 观测证据复用首步探测梯度](experiments/EXP03_observation_reuse/执行单.md) | 常规 | R1 可直接用通用位置梯度；无需等待 EXP11。 | [hergf/training/control/observe.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/training/control/observe.py) |
| [EXP04 冻结场景驻留与同时间状态复用](experiments/EXP04_state_residency/执行单.md) | 常规 | R1 直接用冻结帧；R4 可在本族展开唯一键表示，接口可参考 EXP05。 | [hergf/training/control/observe.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/training/control/observe.py) |
| [EXP05 时间基、网络特征与 HexPlane 空间因子缓存](experiments/EXP05_feature_basis_cache/执行单.md) | 常规 | 可从固定基 F1 独立起步；F4 的展开/驻留需要明确所有者，允许本族最小适配。 | [hergf/model/fields.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/model/fields.py) |
| [EXP06 Hash 与 HexPlane 网格寻址缓存](experiments/EXP06_grid_address_cache/执行单.md) | HexPlane；Hash 等指令 | 现有 HexPlane 可独立实现四档；Hash 原生寻址另候指令。 | [hergf/vendor/hexplane.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/vendor/hexplane.py) |
| [EXP07 图像与状态预取及传输流水](experiments/EXP07_transfer_pipeline/执行单.md) | 常规 | 可使用既有观测索引与图像 LRU；单机 CPU/磁盘线程预算影响同时回传。 | [hergf/data/dynerf.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/data/dynerf.py) |
| [EXP08 批量加权岭求解与嵌套分解复用](experiments/EXP08_batched_solver/执行单.md) | 常规 | 候选与迁移已有入口；共享分解须具有相同实际加权矩阵。 | [hergf/training/control/ls.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/training/control/ls.py) |
| [EXP09 控制统计、选点与 FRI 的 GPU 数据通路](experiments/EXP09_control_gpu/执行单.md) | 常规 | 可由当前 Evidence 起步；无需等待 EXP03 保存首步梯度。 | [hergf/training/control/observe.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/training/control/observe.py) |
| [EXP10 探测提议融合与完整目标回溯执行器](experiments/EXP10_probe_executor/执行单.md) | 常规 | P2 可独立启动；P3 完整比较需要同快照首步 seed，使用匹配接口并记录版本。 | [hergf/training/control/probe.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/training/control/probe.py) |
| [EXP11 完整位置导数的专用光栅反向与 Anchor 紧凑梯度](experiments/EXP11_raster_backward/执行单.md) | 等待指令 | 等待用户授权原生反向及专用构建；当前仅登记设计。 | [hergf/model/raster.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/model/raster.py) |
| [EXP12 通用光栅投影、分桶、排序、合成与反向执行优化](experiments/EXP12_raster_pipeline/执行单.md) | 等待指令 | 等待原生扩展指令及可复现构建；RP1 可从参考后端起步。 | [hergf/model/raster.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/model/raster.py) |
| [EXP13 冻结非 Anchor 预处理与有序列表复用](experiments/EXP13_frozen_background/执行单.md) | 等待指令 | 等待用户授权原生改动；FB1 需分离冻结背景预处理，FB3 需稳定排序与合并入口。 | [hergf/training/control/probe.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/training/control/probe.py) |
| [EXP14 网络算子、逐点读出、属性激活与写回融合](experiments/EXP14_field_fusion/执行单.md) | 常规 | FF1 可在现有网络上完成；FF3 需当前后端支持融合与四头分组。 | [hergf/model/fields.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/model/fields.py) |
| [EXP15 RowAdam 融合与逐行状态生命周期](experiments/EXP15_row_adam/执行单.md) | 常规 | RA1 可直接替换现有 RowAdam；RA3 可复用本族行搬运或既有拓扑身份。 | [hergf/training/optim.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/training/optim.py) |
| [EXP16 L1/SSIM 同义融合与图像损失后端](experiments/EXP16_loss_fusion/执行单.md) | 常规 | 直接使用既有光栅 RGB；GT 缓存容量独立计入实际峰值。 | [hergf/training/losses.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/training/losses.py) |
| [EXP17 训练/部署混合精度与 FP32 边界](experiments/EXP17_precision/执行单.md) | 常规 | 先查实际后端 dtype 和 scale；MP2 需 BF16 支持，MP3 需确有合格 FP32 矩阵乘。 | [hergf/model/fields.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/model/fields.py) |
| [EXP18 torch.compile、CUDA Graph 与固定容量执行](experiments/EXP18_compiled_execution/执行单.md) | CE1/2；CE3 等指令 | CE1 可从张量段起步，CE2 需形状/地址稳定的局部子图；CE3 等待用户指令。 | [hergf/model/state.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/model/state.py) |
| [EXP19 同时间多视角主训练与分段反向](experiments/EXP19_multiview_training/执行单.md) | 常规 | 逐视角 VJP 可用现有光栅；M1/M2 必须使用同一分组和初始化。 | [hergf/training/trainer.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/training/trainer.py) |
| [EXP20 部署执行计划与精确时间缓存](experiments/EXP20_deployment/执行单.md) | 常规 | D1 从既有选定模型独立起步；D2/D3 需版本化缓存；D4 需预先给定的时间表。 | [hergf/__main__.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/__main__.py) |
| [EXP21 低干扰观测、异步检查点与独立运行吞吐](experiments/EXP21_run_io/执行单.md) | 常规 | 已有写盘守卫、最佳引用与既有断点格式；批次调度吞吐由正式队列观测。 | [hergf/training/trainer.py](https://github.com/Mooookey/HER-GF/blob/f87f6daf05268377b2b9f57c7aaac6eff4c3abfe/hergf/training/trainer.py) |

## 历史来源如何阅读

| 来源 | 使用的小节及本轮替换 |
|---|---|
| [原总目录](../HERGF_Acceleration_Experiments_20261126/README.md) | 开头、§1/3/4/8 的 22 族、H 类及 EXP22 改用上表范围；§2 的材料职责、§5 的位置路由约束仍适用。§6 的固定组、跨族依赖顺序与 STACK 由就绪队列替换。§7 的研究叙述不触发本阶段总分析。 |
| [前序来源](../HERGF_Acceleration_Experiments_20261126/_sources/README.md) | 三份说明书给出模型定义与状态语义。[历史方向材料](../HERGF_Acceleration_Experiments_20261126/_sources/261126模型加速.md) 用于查原意；当族内说明书引用前序设计，执行者按本族阅读单取对应章节。 |
| [公共接口与状态契约](../HERGF_Acceleration_Experiments_20261126/_shared/公共接口与状态契约.md) | 保留 §1–9 的单卡模型、行身份、版本、快照、观测/光栅/求解、优化器和内存生命周期。开头数量按上表，§4 跳过多卡快照复制与 rank0，§10 取轻量适配与单卡所有权，移出多卡 API。 |
| [实验执行协议](../HERGF_Acceleration_Experiments_20261126/_shared/实验执行协议.md) | 开头数量及 §1 身份由 SPEC 的固定场景、固定 seed 和批次依赖引用替换，移出 EXP22 互联与逐 run 环境清单。§2 单族参考与变体仍适用，移出 EXP22 分类、STACK 及去项。§3 全矩阵、EXP04 × EXP22 和跨族交互由逐族计划项替换。§4 取实际预算分母，移出最终 STACK 要求。§5 按需选计数、保留 H2D/D2H；§6–8 取时间、质量、实现核对。§9 取独立证据交付，跳过最终固化。 |
| [组合集成指南](../HERGF_Acceleration_Experiments_20261126/_shared/组合集成指南.md) | §1 移出 control_workers；§2 工作包充当模块导航，去掉 EXP22 和 D 包统一训练与部署。§3–5 仅按族取代码调用、状态边界和内存预算；§6 取实际交叉约束，移出缓存跨卡和额外联合测量义务。§7 仅供 EXP20 或选定模型导出评测参考。§8 仅取单卡独立 run 的批次吞吐，移出一个控制事务跨卡；§9 的 control_multigpu 及最终 profile 收敛退出本轮。 |
| [来源与覆盖映射](../HERGF_Acceleration_Experiments_20261126/_shared/来源与覆盖映射.md) | §1–2 用于追踪方向，§2 的 **S22 属于 EXP11 的 Anchor 稀疏梯度**。EXP22 的立项实际在 §3，§4 的替代路径、§5 的多卡 collective 参考 R8 一并移出活动范围。 |
| [EXP22 历史目录](../HERGF_Acceleration_Experiments_20261126/EXP22_control_multigpu/README.md) | 整族五份文档退出，包括单卡协调参考 G1。保留历史链接，不产生执行单、源码分支、配额或可领取任务。 |

## 族内散落条目

下表处理混在可用单卡设计中的句子，阅读单引用相应整节时也按此取舍。逐族实施建议末尾的全局固化、默认 profile 或跨族组合统一回到 SPEC 的阶段终点；同族命名变体仍按执行单覆盖。

| 位置 | 本轮取舍 |
|---|---|
| [EXP03 概要设计说明书](../HERGF_Acceleration_Experiments_20261126/EXP03_observation_reuse/概要设计说明书.md)（原文第 31 行） | 首步 seed 用全观测目标聚合，略去跨卡归约。 |
| [EXP08 概要设计说明书](../HERGF_Acceleration_Experiments_20261126/EXP08_batched_solver/概要设计说明书.md)（32 行）、[EXP08 实施建议](../HERGF_Acceleration_Experiments_20261126/EXP08_batched_solver/实施建议.md)（19 行） | 同点五级和批量求解继续执行，移出跨设备点集分片。 |
| [EXP09 概要设计说明书](../HERGF_Acceleration_Experiments_20261126/EXP09_control_gpu/概要设计说明书.md)（37 行） | 保留流式矩，跳过多卡分片统计。 |
| [EXP10 概要设计说明书](../HERGF_Acceleration_Experiments_20261126/EXP10_probe_executor/概要设计说明书.md)（28 行）、[EXP10 实施建议](../HERGF_Acceleration_Experiments_20261126/EXP10_probe_executor/实施建议.md)（21 行） | 保留完整回溯目标和次序，跳过分卡执行及通信。 |
| [EXP11 概要设计说明书](../HERGF_Acceleration_Experiments_20261126/EXP11_raster_backward/概要设计说明书.md)（30 行） | 留下专用梯度设计，移出跨卡归约；全族等待授权。 |
| [EXP19 概要设计说明书](../HERGF_Acceleration_Experiments_20261126/EXP19_multiview_training/概要设计说明书.md)（30 行） | 逐视角反向在单卡完成，移出 EXP22/DDP 扩展说明。 |
| [EXP21 README](../HERGF_Acceleration_Experiments_20261126/EXP21_run_io/README.md)（7 行）、[EXP21 概要设计说明书](../HERGF_Acceleration_Experiments_20261126/EXP21_run_io/概要设计说明书.md)（31 行） | 保留独立 run 的批次吞吐，移出 EXP22 的归因和协调草稿。 |
| [EXP06 实施建议](../HERGF_Acceleration_Experiments_20261126/EXP06_grid_address_cache/实施建议.md)（7 行）、[EXP14 实施建议](../HERGF_Acceleration_Experiments_20261126/EXP14_field_fusion/实施建议.md)（11 行）、[EXP04 实施建议](../HERGF_Acceleration_Experiments_20261126/EXP04_state_residency/实施建议.md) | EXP06/14 记录实际查询规模，EXP04 记录驻留与传输；联合运行与跨族开关交叉不进入就绪队列。 |

EXP07 的 CPU 线程与预取预算、EXP12 对空间分片的范围说明、EXP21 在正式批次中观察多个独立 run 都有各自用途。
