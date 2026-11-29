# 运单扫描维护 · 对账报表长读事务与 WAL 截断

Flask + SQLite（WAL）演示/运维小工具：值班员维护运单扫描记录，同时观察“打开的报表用长读事务占住 WAL，导致 `PRAGMA wal_checkpoint(TRUNCATE)` 受阻”的完整过程。

## 功能

- **维护页 `/`**
  - 实时显示 `journal_mode`、WAL 文件大小、主库大小、扫描记录数、占用 WAL 的报表数。
  - “立即尝试截断”按钮执行 `PRAGMA wal_checkpoint(TRUNCATE)`，原样展示 SQLite 返回的 `(busy, log, checkpointed)`、WAL 前/后字节数与耗时。
  - “RESTART 检查点”按钮执行 `PRAGMA wal_checkpoint(RESTART)`：WAL 文件大小可以不变，后续提交会复用文件、从第 1 帧写起。
  - **本次运行写入记录**：最近 20 笔生效的补录/更正，每行显示扫描编号、修订版本、该次提交写入的 WAL 帧数与提交时间。旧的读到检查点前的记录仍保留可查。
  - 打开/解除/关闭报表，查看当前所有报表状态。
  - 补录扫描（独立写连接）与更正扫描（版本 +1，写入审计表）；列表下方可直接点行载入更正表单。
- **报表页 `/reports/<token>`**
  - 打开时建立一条长读事务并记录快照；分页报表按运单扫描时间排序（最新/最早可选）。
  - 每次翻页展示“第 x / y 页”，页内行序与内容以打开报表时为准。
  - “解除报表对 WAL 的占用”按钮：正常解除后读事务回滚、连接关闭，随即尝试截断并显示结果；可勾选“模拟解除途中失败”，失败后报表、快照与当前页不变，WAL 仍被占用，可重试。
  - “关闭报表”丢弃快照；重新打开报表即可看到期间已提交的补录/更正。
- **API**（均可直接用 curl 驱动，见下）：
  - `GET /api/health`、`GET /api/state`（含 `writes` 写入记录）
  - `POST /api/checkpoint`（`{"mode":"TRUNCATE"|"RESTART"}`，默认 `TRUNCATE`）
  - `POST /api/scans`、`POST /api/scans/<id>`（响应里的 `write` 即该笔提交的台账条目）
  - `POST /api/reports`、`GET /api/reports`、`GET /api/reports/<token>`
  - `GET /api/reports/<token>/pages/<n>`、`POST /api/reports/<token>/next|prev`
  - `POST /api/reports/<token>/release`（`{"simulate_failure": true, "delay_ms": 300}`）、`POST /api/reports/<token>/close`

## 设计要点

- **WAL 占用是真实的长读事务**：报表持有的 SQLite 连接执行 `BEGIN` 后保持不提交；在 WAL 模式下这个读事务会阻止 `wal_checkpoint(TRUNCATE)`，SQLite 返回 `busy=1`。
- **快照一致性有两层**：报表打开时把有序结果集读入内存作为兜底快照；报表未解除时每页都通过那条读事务查询（`served_from=wal-read-transaction`），解除后同一快照从内存分页（`served_from=memory-snapshot`），因此解除前后行序和内容完全一致。
- **`wal_autocheckpoint=0`**：关闭自动检查点，WAL 的增长和截断结果才可复现。因此刚打开报表、WAL 还是 0 字节时不会受阻；补录/更正产生新帧后，报表下一页读取会钉住这些帧，随后的截断即返回 busy。
- **截断使用 300ms busy_timeout**：受阻时值班员约 0.3 秒内看到 `busy=1`，而不是卡住数秒。
- **写入串行化**：所有写操作与检查点走同一把线程锁；外部进程持写锁时补录返回 503 提示稍后重试，不影响已打开报表。
- **每笔提交的 WAL 帧数**（`app/walstats.py`）：
  - 在 `BEGIN IMMEDIATE` 前与 `COMMIT` 后各读一次 WAL 文件头与帧表（32 字节头里的 generation salt + 每帧头的 salt/页数），两者之差就是这一笔提交写入的帧数。整个过程只读 WAL 文件，**不执行任何检查点**，不会改变被观察的 WAL 状态。
  - 读/写/检查点共用同一把锁，因此即使补录、更正和检查点交错，帧数也严格对应各自的提交。
  - `TRUNCATE` 后 WAL 归零，下一笔从第 1 帧计；`RESTART` 后文件大小可能完全不变，但 generation salt 会变，下一笔仍按其自身写入的帧数（从第 1 帧起）计，而不是按“整个文件”计。
  - 只记录成功提交；失败请求、内容未变化的更正（返回 `changed: false`）不进列表。
  - 帧表不可读时该笔标为“未测得”，扫描/更正本身照常提交生效，列表其余记录不受影响。
  - 台账在进程内存中，只代表“本次运行”；服务重启后从空台账开始（重启本身也会开始新的 WAL 代）。
- **报表注册表在进程内存**：所以容器以单 worker + 多线程（gunicorn gthread）运行；空闲超时（默认 30 分钟）自动关闭并释放 WAL，最多同时打开 8 份报表。

## 用 Docker Compose 启动

```bash
docker compose up --build -d
# 打开 http://localhost:8000/
```

数据持久化在命名卷 `waybill-data`，首次启动自动建表并写入 23 条演示扫描记录。

常用环境变量（compose 已透传，可在 `.env` 中覆盖）：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `APP_PORT` | `8000` | 宿主机端口 |
| `WAYBILL_DB_PATH` | `/app/data/waybills.db` | 数据库路径 |
| `REPORT_TTL_SECONDS` | `1800` | 报表空闲自动关闭时间，`0` 表示不超时 |
| `MAX_OPEN_REPORTS` | `8` | 同时打开的报表上限 |
| `DEFAULT_PAGE_SIZE` | `5` | 默认每页行数（1-50） |
| `SWEEP_INTERVAL_SECONDS` | `5` | 超时清理线程间隔，`0` 关闭 |
| `SEED_DEMO_DATA` | `true` | 空库时写入演示数据 |

停止 / 清空数据：

```bash
docker compose down          # 保留数据卷
docker compose down -v       # 连同数据卷一起删除
```

## 本地开发 / 测试

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt
pytest -q
# 不进容器直接跑：
WAYBILL_DB_PATH=$PWD/data/waybills.db gunicorn --workers 1 --worker-class gthread --threads 8 wsgi:app
```

## curl 复现一遍

```bash
B=http://localhost:8000
TOK=$(curl -s -X POST $B/api/reports -H 'Content-Type: application/json' \
  -d '{"order":"newest","page_size":5}' | jq -r .token)

curl -s -X POST $B/api/scans -H 'Content-Type: application/json' \
  -d '{"waybill_no":"YD20261201001","scan_type":"揽收","location":"上海虹桥分拨中心","scanned_at":"2026-12-01 08:00:00","note":"值班补录"}'

curl -s -X POST $B/api/checkpoint | jq '.checkpoint'          # busy=1
curl -s $B/api/reports/$TOK/pages/2 | jq '.page.rows[].id'    # 仍是快照
curl -s -X POST $B/api/reports/$TOK/release -H 'Content-Type: application/json' \
  -d '{"simulate_failure":true,"delay_ms":300}' | jq '{ok,reason}'
curl -s -X POST $B/api/reports/$TOK/release -H 'Content-Type: application/json' \
  -d '{}' | jq '.checkpoint'                                  # busy=0, after_bytes=0
curl -s $B/api/reports/$TOK/pages/3 | jq '.page.rows[].id'    # 快照行序不变
curl -s -X POST $B/api/reports/$TOK/close | jq '.report.status'
```

## 演示：连续写入 + WAL 文件重用

在维护页 `/` 的“本次运行写入记录”表格里逐笔核对；下面是不依赖浏览器的同一套操作：

```bash
B=http://localhost:8000
add() { curl -s -X POST $B/api/scans -H 'Content-Type: application/json' \
  -d "{\"waybill_no\":\"$1\",\"scan_type\":\"揽收\",\"location\":\"演示网点\",\"scanned_at\":\"$2\",\"note\":\"演示\"}" \
  | jq '{scan: .scan.id, frames: .write.frames, measured: .write.measured, generation: .write.wal_generation}'; }

add YD20261201901 '2026-12-01 09:00:00'
add YD20261201902 '2026-12-01 09:01:00'

# RESTART：文件大小不变，但下一次提交换新 salt、从第 1 帧计
curl -s -X POST $B/api/checkpoint -H 'Content-Type: application/json' \
  -d '{"mode":"RESTART"}' | jq '.checkpoint | {busy, before_bytes, after_bytes}'
add YD20261201903 '2026-12-01 09:02:00'   # frames 与第一笔相当，而不是“整个文件”

# TRUNCATE：文件归零，旧读数仍在列表里可查
curl -s -X POST $B/api/checkpoint -H 'Content-Type: application/json' \
  -d '{"mode":"TRUNCATE"}' | jq '.checkpoint | {busy, before_bytes, after_bytes}'
add YD20261201904 '2026-12-01 09:03:00'

# 失败请求与内容未变化的更正不进列表
curl -s -X POST $B/api/scans/8 -H 'Content-Type: application/json' -d '{}'   # 400

curl -s $B/api/state | jq '.writes[] | {seq, scan_id, revision, frames, measured}'
```
