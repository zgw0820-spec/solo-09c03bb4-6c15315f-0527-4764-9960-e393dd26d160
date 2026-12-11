# Kafka magic=2 日志段工作台（Log Segment Workbench）

一个用于安全检查与压实 Kafka magic v2（`RecordBatch` / `DefaultRecord`）
日志段（`.log`）的工具。坏批次会中断 Kafka 恢复、直接压实又会破坏未读
位点与在途事务；本工作台把“分析 → 规划 → 安全导出”做成显式、可审计的
流程，并提供网页界面与命令行。

## 能力范围与约束

- 仅支持 **magic = 2**；单批 **≤ 8 MiB**；压缩仅支持 **无压缩 / gzip**。
- 所有记录必须带 **非空键**（空键/`null` 键按致命错误拒绝）。
- 解析是防御式的：遇到损坏批次即停止，并给出**批号、偏移、字节位置和
  机器可读原因**；进程保持存活、已挂载状态不被修改。
- 提供确定性样本：交错事务/墓碑合法样本，坏魔数、CRC32C 失配、越界、
  位移倒挂、坏控制批、断尾、gzip 损坏等样本，以及电源故障换主用的
  **半写尾批**、**跨纪元分叉**与**追平 .log** 恢复样本。

## 副本恢复（断电换主）

工作台对单个分区执行“先规划、后原子替换”的恢复，原文件在任何校验失败时
保持不变：

1. **只裁半写尾批**：仅当段尾不足 61 字节（批头未写全），或段尾存在一个
   结构合法的批头、但声明的载荷未收齐时，才截掉该尾段。坏魔数、CRC 失配、
   位移倒挂、坏记录、坏控制批、gzip 损坏、越界且批头不合法等，一律按
   批号 / 偏移 / 原因拒绝，挂载状态不变。
2. **按新主纪元截分叉**（可选）：提供递增的 leaderEpoch 起始偏移表
   （`[[start_offset, leader_epoch], ...]`）。批内偏移归属“起始偏移不大于
   它的末项”；遇到首个 `partitionLeaderEpoch` 与表不符的批，就从该批基
   偏移截断。
3. **接可选追平 `.log`**（可选）：追平批若与已保留批**同偏移且同字节**则
   跳过；其余新批必须偏移严格递增、以原编码解析合法、且符合纪元表。
   任何内容冲突、偏移回退或纪元不符都报批号、偏移和原因并拒绝。
4. **生效后**重新解析段文件，因而事务分组与每个生产者的最大 epoch 按存活
   数据重算；若截掉了完整批，所有高于“截断基偏移”的消费组位点回退到该
   基偏移（响应中给出 `rolled_back_groups`）。
5. 恢复写入先落到同目录 `*.tmp` 并 `fsync`，再 `os.replace` 原子换入；
   重启会清理遗留临时件。

界面中的“副本恢复”面板可逐行编辑纪元表、上传或一键载入追平样本，并先用
“预览恢复”查看截断位置与批号而不改动文件。

## 只读快照

- 对分区建快照会固定：原始 `.log` 段字节、已解析批次清单（偏移区间、头部
  字段、可见性状态、告警）、事务视图、已提交键值视图、消费组位点与纪元表。
- **恢复、改位点、压实、卸载都不会改动快照**；快照可只读浏览，也可按
  Range 下载原段。
- 删除快照后，已开始的下载仍会把文件传完（打开的文件描述符独立于目录项），
  随后旧段文件即被清理。

## 重启持久化

挂载、消费组位点、纪元表、快照与作业元数据持久化在 `data/state.json`；重启
后重新挂载 `data/mounts/*.log` 并恢复快照列表，同时清理所有 `*.tmp` 残留。

## 事务可见性规则

同一生产者（producer id）：

- 仅当同 epoch 的事务收到 `COMMIT` 控制标记时，其数据才进入已提交视图。
- 更高 epoch 出现后，旧 epoch 的已提交数据标记为 `SUPERSEDED`（不可见），
  迟到的旧 epoch 批次另产生非致命告警 `LOW_PRODUCER_EPOCH`。
- `ABORT` 的事务数据标记为 `ABORTED`，不可见。
- 没有控制标记的在途事务标记为 `PENDING`，不可见。
- 普通（非事务）数据始终按已提交处理；墓碑在键值视图中保留展示。

## 安全压实规则

压实上界 = min（最早消费组待读位移，所有跨界或未决事务的首偏移）。

- 仅处理**完全位于上界之前**的批次；上界及之后为尾批，原样保留。
- 上界之前删除作废事务（ABORTED / SUPERSEDED / PENDING 的数据）。
- 同键只保留**最高偏移的已提交非墓碑**记录；更晚的墓碑会把该键整体删除。
- 空事务（无存活数据）连同其 `COMMIT` 标记一起删除。
- **未删减批与尾批逐字节复制**；删减批重新封装修复后的批次，保留原基偏移
  与头部字段（producer id/epoch/sequence、时间戳、leader epoch 等），
  仅重算 length、lastOffsetDelta、maxTimestamp 与 CRC32C。
- 导出文件可再次导入，解析无致命错误且偏移严格递增。

## 内存与下载保证

- 段文件以 `mmap` 零拷贝持有；批次只保留文件位置（3 个整数），头部字段
  按需读取，恢复阶段逐条流式校验、不缓存记录。
- 32 MiB 段（约 10 万个小批次）解析 + 压实的 `tracemalloc` 峰值增量
  **小于 16 MiB**（见 `tests/test_workbench.py::MemoryTests`）。
- 压实作业导出为独立文件；**修改消费组位点或卸载分区都不会中断正在进行
  的下载**。下载支持 HTTP Range（断点续传），按 1 MiB 分块流式传输。

## 快速开始（Docker Compose）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8080
```

数据（样本、上传、挂载、导出作业）持久化在命名卷 `workbench-data`。
运行时只依赖 Python 3.11 标准库，无需联网安装第三方包。
可选安装 `requirements-accelerated.txt` 中的 `google-crc32c` 以加速 CRC。

## 本地运行（无 Docker）

```bash
pip install -r requirements.txt            # 实际为空依赖
PYTHONPATH=. python -m app.server \
  --host 0.0.0.0 --port 8080 \
  --data-dir ./data --sample-dir ./data/samples
```

## 命令行

```bash
# 生成全部样本
PYTHONPATH=. python -m app.samples_cli --output-dir ./data/samples

# 检查一个段（打印致命错误、批次状态、已提交键值）
PYTHONPATH=. python -m app.cli inspect path/to/segment.log

# 按最早待读位移 16 安全压实
PYTHONPATH=. python -m app.cli compact segment.log compacted.log \
  --unread-offset 16
```

## HTTP API 摘要

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/health` | 存活探针 |
| GET | `/api/samples` | 样本清单 |
| POST | `/api/samples/{name}/mount` | 挂载样本分区 |
| POST | `/api/uploads` | 上传 `.log`（multipart 或原始字节）并挂载 |
| GET | `/api/mounts` / `/api/mounts/{id}` | 挂载列表 / 详情 |
| GET | `/api/mounts/{id}/batches` | 批次视图（含状态与告警） |
| GET | `/api/mounts/{id}/kv` | 已提交键值视图 |
| GET | `/api/mounts/{id}/transactions` | 事务视图 |
| GET | `/api/mounts/{id}/plan?group=default` | 压实计划预览 |
| PUT | `/api/mounts/{id}/groups/{group}` | 设置待读位移 `{"offset":N}` |
| POST | `/api/mounts/{id}/compact` | 创建压实导出作业 |
| GET | `/api/jobs` / `/api/jobs/{id}` | 作业列表 / 详情 |
| GET | `/api/jobs/{id}/download` | 下载压实 `.log`（支持 Range） |
| DELETE | `/api/mounts/{id}` | 卸载分区（不影响进行中的下载） |
| POST | `/api/mounts/{id}/recover/plan` | 恢复预览（`leader_epochs` / `catchup`） |
| POST | `/api/mounts/{id}/recover` | 执行恢复（原子替换原段） |
| PUT | `/api/mounts/{id}/leader-epochs` | 保存可选纪元表提示 |
| POST | `/api/mounts/{id}/snapshots` | 创建只读快照 |
| GET | `/api/snapshots` | 快照列表（含冻结摘要） |
| GET | `/api/snapshots/{id}` | 快照只读详情（批次/事务/已提交 KV） |
| GET | `/api/snapshots/{id}/download` | 下载快照原段（支持 Range） |
| DELETE | `/api/snapshots/{id}` | 删除快照（进行中的下载不受影响） |
| GET | `/api/samples/{name}/download` | 下载样本 `.log`（含追平样本） |

恢复请求体示例：

```json
{
  "leader_epochs": [[0, 0], [6, 1]],
  "catchup": "<追平 .log 的 base64>"
}
```

`leader_epochs` / `catchup` 均可省略；省略 `leader_epochs` 时使用挂载上保存的
提示表。`recover/plan` 只返回截断/采用/冲突信息，绝不写文件。

## 代码结构

```
app/
  crc32c.py      纯 Python CRC32C（可选 google-crc32c 加速）
  codec.py       magic v2 批/记录编解码、零拷贝 Batch、gzip
  segment.py     防御式段解析、校验、事务分析
  recovery.py    半写尾裁切、纪元截断、追平合并、原子恢复计划
  compaction.py  压实上界、动作规划、流式安全导出
  samples.py     合法、损坏与恢复样本生成器
  store.py       挂载/消费组/快照/作业注册表与重启持久化
  server.py      标准库 HTTP API + 静态网页
  cli.py         命令行 inspect / compact
  web/index.html 单页工作台界面（含恢复与只读快照）
tests/           unittest 端到端测试
scripts/         容器入口
```

## 测试

```bash
python3 -I -m unittest discover -s tests -v
```

覆盖：varint/CRC 向量、编解码往返、全部损坏样本原因、事务可见性与低 epoch
告警、压实上界/删除/去重/空事务/逐字复制、重导入一致性、HTTP 上传与 Range
下载、卸载不中断下载、半写尾批裁切、纪元分叉截断与位点回退、追平去重与冲突
拒绝、快照冻结与删除后传完再清理、重启保留挂载/位点/快照并清临时件、
32 MiB 内存增幅上限。
