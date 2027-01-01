# 性能摸底基线（非竞争性 benchmark）

记录时间：2027-01-01；机器：Apple Silicon (arm64) macOS 15.7；Blood 0.0.29；单线程内核 + 单线程运行时。
复现：`scripts/bench.sh`（`python3 tests/bench/smoke_bench.py --bin ./tio`）。

| 项目 | 实测 |
|---|---|
| 顺序 connect+disconnect | ~6,400 conn/s（300 次 0.05s） |
| 100 线程并发 connect+disconnect | ~6,600 conn/s（0.02s） |
| QoS 1 发布→订阅吞吐（100B payload，窗口 20，单发布者单订阅者） | ~88,000 msg/s（2000 条 0.02s） |
| 压测后 broker RSS | ~2.1 MB |

说明与限制：

- 全部在本机 loopback 上，Python 客户端本身可能成为瓶颈（尤其 QoS 1 吞吐数字偏保守或受缓冲影响）；不是与 Mosquitto/EMQX 的对比测试。
- 只做了单机短时摸底，没有 1k/10k 连接压测与 24h 长稳。
- 数据用于后续回归对比基线，不作为容量承诺。
