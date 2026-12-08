> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# rail_dispatch_wire — 铁路行车调度电报流式分段解析与乱码半包隔离续流

`rail_dispatch_wire` 是面向铁路局行车调度命令电报（`ZCZC <seq> ... NNNN` 分段电报帧）的纯 Python 3.11 标准库流式解析与隔离续流引擎。系统在任意字节切分、CRLF/LF 混排、UTF-8 多字节站段中文名跨包截断以及线路干扰乱码半包场景下，将损坏报文精准隔离至检疫池并自动对齐下一 `ZCZC` 帧头继续输出股道封锁与列车运行命令单。引擎同时提供断线重连与服务重启的**精确一次（exactly-once）**保证：按绝对字节偏移仲裁重送片段与断点分界，持久化在途半包前缀以补齐原命令，并使命令簿与检疫台账在任意次重放下计数一致、峰值内存不随重送次数上涨。

## 模块分层

- `telegraph_rx`：多铁路局调度电报流接入队列，强制有界字节容量与反压拒绝计数。
- `replay_journal`：基于 SQLite WAL 的断点账本与重送分界仲裁，持久化安全帧边界、在途半包前缀与诞生规则版本，静音重锚并保证精确一次与有界内存。
- `encoding_repair`：增量 UTF-8 / BOM 状态机解码器，处理跨块中文站名、非法字节序列隔离与字节/码位精确偏移映射。
- `segment_lexer`：增量电报词法分析器，跨任意字节切分识别 `ZCZC`、`CMD:`、`RULE:`、`LINE:`、`TRACK:`、`WINDOW:`、`TEXT:`、转义斜杠（`\/`、`\\`）与 `NNNN`。
- `order_wire_fsm`：调度电报协议状态机，校验序号、段顺序、帧完整性、乱码比例与当前运行图规则版本。
- `track_validator`：早预览与全包缓冲仲裁器，校核股道封锁起止时间窗、站段编码合法性及冲突股道占用。
- `garbled_spool`：乱码半包、缺失终结符、非法股道、过期规则与冲突命令的隔离检疫池及 `ZCZC` 续流锚点扫描。
- `bureau_log`：SQLite WAL 持久化存储，维护铁路局运行图规则版本、乐观锁修订号、幂等命令提交、股道占用表与紧急召回回滚审计。
- `wire_fuzzer`：1 字节 / 随机切分 / 整包等价性验证器、吞吐 + P95 延迟 + `tracemalloc` 峰值内存压测与乱码半包对抗测试器。

## 快速运行

```bash
# 运行全部单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 端到端演示（含乱码半包隔离、股道冲突拒绝、运行图版本切换）
PYTHONPATH=src python3 -m rail_dispatch_wire.cli demo

# 吞吐、P95 延迟与峰值内存基准测试
PYTHONPATH=src python3 -m rail_dispatch_wire.cli bench --items 1500 --chunk-size 256

# 乱码半包对抗与任意切分等价性验证
PYTHONPATH=src python3 -m rail_dispatch_wire.cli fuzz --rounds 8 --seed 2026

# 启动 HTTP API 服务（默认 0.0.0.0:8000）
PYTHONPATH=src python3 -m rail_dispatch_wire.cli serve --host 0.0.0.0 --port 8000
```

## Docker 部署

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18311/healthz
curl -fsS http://127.0.0.1:18311/routes
```

## HTTP 接口

- `GET /healthz`：服务与 SQLite WAL 状态检查
- `GET /routes`：路由目录
- `POST /api/v1/wires`：注册铁路局调度电报流通道（已存在断点时自动重锚）
- `GET /api/v1/wires`：查看已注册通道与实时队列指标
- `POST /api/v1/wires/<id>/resume`：断线重连，依据持久化断点静音重建在途半包
- `POST /api/v1/wires/<id>/chunks`：推入原始字节块（支持 `chunk_b64` / `chunk_hex` / `text`、`is_eof` 与绝对 `stream_offset`，自动抑制重放字节）
- `GET /api/v1/wires/<id>/orders`：查询已提交命令单、待完成预览、隔离检疫记录、重放断点及解析遥测
- `POST /api/v1/timetables`：注册或基于乐观锁切换铁路局运行图规则版本与紧急召回
- `GET /api/v1/timetables?bureau_id=<id>`：查询运行图版本及回滚审计记录
