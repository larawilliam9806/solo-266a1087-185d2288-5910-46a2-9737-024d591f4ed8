# 扫码批次 UDP 隧道联调台

扫码端把样例批次经 UDP 隧道送到分拣中心。这是一个**本地联调页**：两条模拟隧道、
真实的本机 UDP 收发、可调载荷上限、可暂扣探包/数据回执，用来演练切线与补发。

## 快速启动

```bash
# 方式一：Docker Compose
docker compose up --build
# 打开 http://127.0.0.1:8000

# 方式二：本地 Python
python3 -m pip install -r requirements.txt
python3 app.py
```

> 单容器、单 worker 即可：仿真状态和 UDP socket 都在进程内，gunicorn 用
> `--workers 1 --threads 8`，隧道事件循环跑在独立后台线程里。

## 页面能做什么

- **两条隧道**（主 / 备）：各有一条滑块调整载荷上限，`应用上限` 立即生效。
- **启动样例批次**：默认 24 条记录，可改 1–120 条。
- **切线**：把当前线路切到另一条隧道，会**重新探测包长**。
- **暂扣**：`暂扣探包` / `暂扣数据回执` 待命，勾中后下一条对应包被扣下，在
  「暂扣区」点 `放行`。
- **显示**：发送端「当前确认包长」、进度、**本批实收数据回执数**、探包轨迹；
  中心「实收记录」列表、**本批实收数据包数**与待合并回执数。
- **事件日志**：暂扣/放行/丢弃/迟到回执等都能看到。

## 行为规则（也就是测试覆盖的约束）

| 规则 | 实现位置 |
| --- | --- |
| 每条隧道至少装得下一条记录 | `sim.MIN_LIMIT = 数据头 + 一条记录线长`，UI 下限即此值 |
| 超限的数据包静默丢弃 | `Simulation._transmit` 先比 `len(payload) > tunnel.limit`，直接丢并计数 |
| 探包按待测长度填充后发送，回执即真实通过长度 | `protocol.Probe.encode`、`ProbeAck.accepted_length` |
| 大包超时后按**已确认可通过**的包长重新分包 | `_measure` 二分探测 → `chunk(pending, limit)` |
| 只补发尚未确认的记录 | 每轮从 `batch_records - confirmed_ids` 重新取待发集合 |
| 补发改变分包，中心也只登记每条记录一次 | 中心按 `(batch_id, record_id)` 去重，重复只计数 |
| 同批次同隧道的记录号合并成一份回执 | `_on_data` → `_merge_ack_ids`，按 `(batch_id, tunnel)` 分组 |
| 回执自组内首条记录起 120ms 内交给隧道 | `_arm_ack_timer` 以首条记录时间排 `ACK_MERGE_WINDOW` 定时 |
| 回执交给隧道时符合当时的载荷上限 | `_flush_ack_group` 按当时的 `tunnel.limit` 拆分，超限自动分多份 |
| 合并期间调低上限，等待中的记录号仍全部有回执 | 拆分时逐份装到上限为止，列表里的记录号一个不落 |
| 切线后仍从原隧道回执 | 分组按到达隧道记录，flush 始终走该隧道的中心端点 |
| 新批次或重置清掉未交给隧道的旧回执 | `start_batch` / `_do_reset` 调 `_clear_pending_acks` |
| 重传的记录也回执 | 重复记录的 id 同样并入待回执分组 |
| 暂扣只拦下该隧道的下一份成包回执 | `_transmit` 扣下一份即解除待命，同批其余回执照常发出 |
| 发送端以实际收到的 UDP 回执更新进度 | `_handle_data_ack` 按回执更新 `confirmed_ids` 并计数 |
| 每次切线都重新探测包长 | `_do_switch` 取消当前任务并从 `_measure` 重跑 |
| 上一轮迟到的探包回执不能改当前包长 | 回执按 `probe_id` 与当前等待轮次匹配，其余计入 `stale_probe_acks` 并忽略 |

探测从一个保证可用的下限（`MIN_LIMIT`）开始，再向上二分，找到最大能收到回执的
长度作为本轮确认包长；发送时每个数据包都保证 `packet_size <= confirmed_limit`。

## 协议速览

见 `protocol.py` 顶部注释。单播 UDP，一条报文一个包：

- `0x01` 探包：magic + kind + probe id，尾部补零到待测长度；
- `0x02` 探包回执：probe id + 实际通过长度；
- `0x03` 数据包：batch id + nonce（轮次/包序）+ 记录数 + 记录（id + 载荷 + NUL）；
- `0x04` 数据回执：batch id + 已确认记录 id 列表（中心按批+隧道合并 120ms
  内的记录号，交给隧道时按当时上限拆成一份或多份）。

## 代码结构

```
app.py              Flask 路由与页面入口
sim.py              仿真核心：发射/接收、探测、分包、补发、暂扣、状态快照
tunnel.py           asyncio 事件循环线程 + UDP 端点封装
protocol.py         报文编解码与尺寸计算
templates/index.html 联调页
static/app.js       轮询 /api/state 并渲染、按钮交互
static/style.css    深色控制台样式
tests/test_simulation.py  行为测试（真实 UDP）
```

## HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/state` | 完整状态快照（页面每 250ms 轮询） |
| GET | `/api/config` | 上下限、批大小范围 |
| POST | `/api/batch` | `{"size": 24}` 启动样例批次 |
| POST | `/api/tunnel/limit` | `{"tunnel":"primary","limit":160}` |
| POST | `/api/tunnel/active` | `{"tunnel":"backup"}` 切线 |
| POST | `/api/hold` | `{"tunnel":"primary","kind":"probe"\|"data_ack"}` 待命暂扣 |
| POST | `/api/hold/cancel` | 取消暂扣待命 |
| POST | `/api/release` | `{"id": 3}` 放行一个暂扣包；空 body 放行全部 |
| POST | `/api/reset` | 清空批次、中心记录、暂扣与统计（保留隧道上限） |

## 测试

```bash
python3 -m unittest discover -s tests -v
```

测试使用真实的本机 UDP 套接字，覆盖：基本批次、60B 极小上限、切线重探、
暂扣回执触发补发且不重复登记、暂扣探包迟到回执被忽略、超限静默丢弃后重发、
补发只带未确认记录、分包不丢记录、160B 主隧道下 24 条全部确认且合并回执数
不超过实收数据包数的一半、合并期间调低上限仍全量出回执、切线后回执仍走原
隧道、新批次/重置清掉未交付的旧回执，以及协议编解码。
