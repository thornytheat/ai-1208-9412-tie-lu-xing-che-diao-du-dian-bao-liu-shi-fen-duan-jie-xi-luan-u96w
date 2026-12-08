# 架构设计 — rail_dispatch_wire

## 1. 系统边界与数据流

`rail_dispatch_wire` 将铁路局行车调度电报字节流拆解为严格无环（DAG）的八个业务子包，通过顶层 `RailDispatchEngine`（`src/rail_dispatch_wire/dispatcher.py`）编排运行：

```
Raw Bytes -> telegraph_rx (有界队列/反压)
          -> replay_journal (断点/重送分界仲裁、半包前缀账本、精确一次)
          -> encoding_repair (增量 UTF-8/BOM 状态机与偏移映射)
          -> segment_lexer (跨切分 ZCZC/段头/转义斜杠/NNNN 词法器)
          -> order_wire_fsm (电报协议状态机与半包异常发射)
          -> track_validator (早预览缓冲与全包校验提交仲裁)
          -> bureau_log (SQLite WAL 运行图版本、乐观锁、幂等与股道占用表)
          -> garbled_spool (乱码半包、过期规则、股道冲突隔离检疫与续流锚点)
wire_fuzzer (1字节/随机切分/整包等价验证、tracemalloc 压测、乱码对抗)
```

## 2. 模块依赖层级（DAG）

- **Layer 0**：`telegraph_rx`、`encoding_repair`、`bureau_log`（零跨子包依赖）
- **Layer 1**：`segment_lexer`（仅依赖 `encoding_repair.contracts`）、`replay_journal`（仅依赖 `bureau_log.service`）
- **Layer 2**：`order_wire_fsm`（依赖 `segment_lexer.contracts`、`bureau_log.contracts`）
- **Layer 3**：`track_validator`（依赖 `order_wire_fsm.contracts`、`bureau_log.contracts`、`bureau_log.service`）
- **Layer 4**：`garbled_spool`（依赖 `encoding_repair.contracts`、`order_wire_fsm.contracts`、`track_validator.contracts`、`bureau_log.service`）
- **Layer 5**：`wire_fuzzer`（经公开门面驱动全链路验证与基准测试）

## 3. 关键工程机制

### 3.0 断线重连与服务重启的精确一次语义（replay_journal）
- **双偏移模型**：`durable_offset` 永远停在*帧边界*——即最后一个结果（提交或检疫）已落库的帧的结束位置；开放半包的字节不计入安全边界，而以 `half_frame_prefix` 单独持久化（含其帧起始绝对偏移、序号与诞生时的规则版本）。
- **重送分界仲裁**：`ReplayCoordinator.classify` 依据重送块的绝对 `stream_offset` 与安全点，将字节切为 `REPLAY_DUPLICATE` / `REPLAY_HALF_FRAME`（已确认前缀，抑制）与 `NEW_BYTES`（仅这部分进入有界队列与解析管线），部分重叠块在断点处精确切分。
- **重启半包补齐**：重锚（re-anchor）时以*静音模式*回放持久化半包前缀，重建 decoder/lexer/FSM 的在途状态但不发射任何事件、不写台账；重送后缀由此与原命令拼接，首条封锁令不丢、不重复。
- **精确一次台账**：`dispatch_orders` 以 `(bureau_id, cmd_no)` 唯一约束 + 载荷哈希实现命令簿幂等；`quarantine_audit` 以稳定 `dedup_key`（字节级或命令级）唯一索引，重放同一逻辑事件返回既有行，检疫台账不重复。
- **规则版本钉住**：开放帧持久化其 `RULE:` 版本；运行图切换后，旧版在途半包即便补齐 `NNNN` 仍按旧版触发 `ERR_STALE_RULEBOOK_VERSION` 隔离，不会被当作新版命令补交。
- **有界内存**：协调器每条线仅维护一个有界状态条目（无逐块历史）；纯重放块不产生 SQL 写入（checkpoint 签名未变即跳过），峰值内存不随重连/重送次数上涨。

### 3.1 任意字节切分不变性
- `encoding_repair` 实现字节级 UTF-8 状态机，逐字节维护挂起多字节序列及首字节下界/上界（区分过长编码、UTF-16 代理项与超界引导字节），确保跨包拆分的中文站名（如 `北京南站`）与前导 BOM 在 1 字节、随机切分与整包输入下产出完全一致的字符流、字节偏移和修复列表。
- `segment_lexer` 对 `\r\n` 跨块切分采用挂起回车状态（`_pending_cr`），并在单行缓冲完整后统一处理 `ZCZC`、`NNNN`、段头前缀与 `\/`/`\\` 转义，避免词法边界受分包位置影响。

### 3.2 半包隔离与续流同步
- 当电报帧尚未收到 `NNNN` 即出现新 `ZCZC`、流提前结束或单帧乱码比例超限时，`order_wire_fsm` 立即发射 `FrameFault` 并将旧半包移交 `garbled_spool` 落库审计，同时将状态机重置以无损解析后续有效 `ZCZC` 报文。
- `track_validator` 对未闭合帧的元数据预览仅做 `HOLD_PREVIEW` 缓冲，禁止在 `NNNN` 终结符到达前提交任何股道封锁命令。

### 3.3 跨模块运行图版本传播与一致性
- `bureau_log` 在 SQLite WAL 事务内维护铁路局 `rulebook_version` 与乐观锁 `revision`。
- 切换运行图版本或执行紧急召回时，`RailDispatchEngine.switch_timetable` 先通过 `bureau_log` 原子递增修订号并按需标记旧版本命令为 `RECALLED`，随后同步刷新同局所有活动通道的 `order_wire_fsm` 规则版本，驱动 `track_validator` 驱逐旧版本在途预览，并由 `garbled_spool` 将驱逐预览写入检疫审计表。

### 3.4 有界内存与反压
- `telegraph_rx` 对单通道排队字节数（`max_queue_bytes`）和单块上限（`max_chunk_bytes`）进行硬拦截，超限返回 `ERR_RX_BACKPRESSURE` 并记录背压事件。
- `segment_lexer` 限制单行（`max_line_bytes`）和单帧（`max_frame_bytes`）最大字节数，溢出时丢弃超长缓冲并切入续流状态。
