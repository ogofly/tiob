# 性能摸底基线（非竞争性 benchmark）

记录时间：2027-01-01；机器：Apple Silicon (arm64) macOS 15.7；Blood 0.0.29；单线程内核 + 单线程运行时。
复现：`scripts/bench.sh`（`python3 tests/bench/smoke_bench.py --bin ./tio`）。

| 项目 | 实测 |
|---|---|
| 顺序 connect+disconnect | ~6,400 conn/s（300 次 0.05s） |
| 100 线程并发 connect+disconnect | ~6,600 conn/s（0.02s） |
| QoS 1 发布→订阅吞吐（100B payload，窗口 20，单发布者单订阅者） | ~88,000 msg/s（2000 条 0.02s） |
| 压测后 broker RSS | ~2.1 MB |

## P6 规模与稳定性（2027-01-01，同一机器，优化后）

复现：`python3 tests/soak/scale_soak.py --bin ./tio --conns 10000 --fanout 10 --soak-seconds 60`（门禁 smoke：`scripts/verify-scale.sh`）。

| 项目 | 优化前 | 优化后 |
|---|---|---|
| 1000 顺序 connect+CONNACK | ~1.81s (~554 conn/s) | ~0.08–0.16s (~6.2k–11.8k conn/s) |
| 10000 顺序 connect+CONNACK | ~349s (~29 conn/s，客户端 keepalive 先超时) | **0.88s (~11,367 conn/s)** |
| 10000 订阅（顺序 SUBACK） | — | 0.50s |
| 10k 订阅扇出 10 条 QoS0（100,000 次投递） | — | 2.01s（~49,839 msg/s） |
| 10k 连接时 broker RSS / FD | — | 64.0 MB / 10009 fd（基线 9） |
| 10k 断开清理后 FD / RSS | — | FD 回到 9；RSS 回落到 61.5 MB |
| 60s soak（40 线程 QoS1 自投递 + unsubscribe/resubscribe + clean=0 重连 + retained 更新） | 60 线程 60s：RSS 2.2→77 MB（keepalive 定时器堆每报文增长） | **489,137 ops（~8,151 ops/s），RSS 61.5→61.6 MB（+0.1 MB），FD peak 50、final 9**；结束后 RSS 回落至 ~9.5 MB |

结构性修复：运行时 handle→sock 索引 + dirty handle 驱动 sweep、poll 兴趣仅在变化时更新、closing 集合独立跟踪；内核活跃工作队列 FIFO 公平推进、keepalive 定时器每会话最多一项（惰性重排 + 堆超大时重建）。单线程架构未变；10k 连接/100k 扇出在单线程下已满足目标，本轮不引入多线程 recv/send。

未做：24h 长稳（仅 60s soak 门禁 + 多次 1k/10k 运行）；未做跨公网/有损网络规模压测。

说明与限制：

- 全部在本机 loopback 上，Python 客户端本身可能成为瓶颈（尤其 QoS 1 吞吐数字偏保守或受缓冲影响）；不是与 Mosquitto/EMQX 的对比测试。
- 只做了单机短时摸底，没有 1k/10k 连接压测与 24h 长稳。
- 数据用于后续回归对比基线，不作为容量承诺。
