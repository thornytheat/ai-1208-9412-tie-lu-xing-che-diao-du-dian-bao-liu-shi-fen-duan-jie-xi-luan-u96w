# 协议与接口规格 — rail_dispatch_wire

## 1. 行车调度电报帧格式

每条完整电报帧由 `ZCZC <seq>` 起始、`NNNN` 结束，支持 `\r\n`（CRLF）与 `\n`（LF）混排及流首 UTF-8 BOM（`\xef\xbb\xbf`）：

```text
ZCZC 0001
CMD: BJ-2026-1001
RULE: TT-2026Q4-V1
LINE: 京沪高铁\/北京南站-廊坊站
TRACK: BJN/G04
WINDOW: 2026-11-18 01:00..2026-11-18 02:30
TEXT: 封锁北京南站G04股道\/接触网检修\\确认停电
行车值班员复核完成
NNNN
```

### 字段约束
- `ZCZC <seq>`：正整数电报帧序号；非数字或 `<=0` 触发 `ERR_INVALID_SEQ_HEADER`。
- `CMD:`：命令编号，匹配 `^[A-Z0-9][A-Z0-9_-]{2,31}$`。同一铁路局内相同 `CMD:` 且规范载荷哈希一致视为幂等重放，载荷不一致触发 `ERR_CMD_PAYLOAD_CONFLICT`。
- `RULE:`：必须与 `bureau_log` 中该铁路局当前激活的 `rulebook_version` 一致，否则触发 `ERR_STALE_RULEBOOK_VERSION`。
- `LINE:`：线路及站段名称，支持 `\/` 转义斜杠与中文站名。
- `TRACK:`：格式 `<STATION>/<TRACK_ID>`，其中 `<STATION>` 须命中当前运行图规则允许的站段前缀列表。
- `WINDOW:`：格式 `YYYY-MM-DD HH:MM..YYYY-MM-DD HH:MM`，要求结束时间晚于开始时间，且时长位于 `[min_window_minutes, max_window_minutes]` 区间内；同一铁路局同股道时间重叠触发 `ERR_TRACK_CONFLICT`。
- `TEXT:`：可选多行正文，支持 `\/`（`/`）与 `\\`（`\`）转义；正文开始后禁止再出现元数据段头。

## 2. 错误码目录

| 阶段 | 错误码 | 含义 |
| --- | --- | --- |
| 接入队列 | `ERR_RX_BACKPRESSURE` | 通道待处理字节达到 `max_queue_bytes` 上限 |
| 接入队列 | `ERR_CHUNK_TOO_LARGE` | 单次推入字节块超过 `max_chunk_bytes` |
| 状态机 | `ERR_MISSING_TERMINATOR` | 未收到 `NNNN` 即出现下一 `ZCZC` 帧头 |
| 状态机 | `ERR_TRUNCATED_FRAME` | 流在 `NNNN` 到达前结束 |
| 状态机 | `ERR_INCOMPLETE_SECTIONS` | 缺少必填段（`CMD`/`RULE`/`LINE`/`TRACK`/`WINDOW`） |
| 状态机 | `ERR_GARBLED_ENCODING` | 关键控制字段含损坏字节或整帧修复比例超限 |
| 状态机/校验 | `ERR_STALE_RULEBOOK_VERSION` | 报文规则版本落后于铁路局当前激活运行图版本 |
| 校验/存储 | `ERR_EARLY_EMIT_BLOCKED` | 拒绝在 `NNNN` 闭合前提前提交半包命令 |
| 校验/存储 | `ERR_INVALID_TRACK_CODE` | 股道编码格式非法或站段不在管辖前缀内 |
| 校验/存储 | `ERR_INVALID_WINDOW` | 封锁时间窗格式错误、起止倒挂或时长超界 |
| 校验/存储 | `ERR_TRACK_CONFLICT` | 与同局同股道活动封锁时段重叠 |
| 存储 | `ERR_REVISION_CONFLICT` | 乐观锁修订号与当前数据库修订号不匹配 |
| 存储 | `ERR_CMD_PAYLOAD_CONFLICT` | 命令号重复但命令载荷与已提交记录冲突 |

## 3. HTTP API 规范

- `GET /healthz` -> `200 OK`，返回 `status`、`journal_mode`（`wal`）、`active_wires`、`validator_stats`、`spool_summary`。
- `GET /routes` -> `200 OK`，返回已注册路由元数据列表。
- `POST /api/v1/wires` -> `201 Created`，请求体 `{"wire_id", "bureau_id", "max_queue_bytes?", "max_chunk_bytes?"}`。若该 wire 在 SQLite 中已存在断点，则响应附带 `resumed_from_checkpoint=true` 与 `checkpoint`，并自动重锚。
- `POST /api/v1/wires/<id>/resume` -> `200 OK`，请求体 `{"bureau_id"}`，显式重连并依据持久化断点重锚 decoder/lexer/FSM（静音重建在途半包）。
- `POST /api/v1/wires/<id>/chunks` -> `200 OK`，请求体支持 `chunk_b64` / `chunk_hex` / `text`、可选 `is_eof` 与可选绝对 `stream_offset`（缺省取已消费偏移）。响应含 `replay_boundary`（`NEW_BYTES`/`REPLAY_DUPLICATE`/`REPLAY_HALF_FRAME` 及重放/新字节计数）、`idempotent_replays`、本批次新提交订单、挂起预览、检疫记录与 `checkpoint`。已确认的重放字节不重新解析，命令簿与检疫台账保持精确一次。
- `GET /api/v1/wires/<id>/orders` -> `200 OK`，返回通道已提交命令单、待闭合预览、隔离检疫列表、`replay` 断点遥测（安全边界/在途半包字节/钉住规则版本）与各层遥测。
- `POST /api/v1/timetables` -> `201 Created`（首次注册）或 `200 OK`（带 `expected_revision` 原子切换版本与可选 `recall_active_orders`）；修订号冲突返回 `409 Conflict`。
