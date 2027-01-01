# 验证与门禁总览（P2 完成时）

一键入口：`scripts/verify-all.sh`（默认 `FUZZ_SECONDS=60`，可用环境变量覆盖）。

| 层 | 脚本 / 目录 | 结果 |
|---|---|---|
| 核心纯性 + 单测 + lint | `scripts/verify-core.sh`、`scripts/check-core.sh` | 104 个单测全过（P3 新增 3 个状态/帧单测），lint 0，核心无 `needs`/IO/时钟/随机 |
| P3 持久化与崩溃恢复 | `scripts/verify-persistence.sh`、`tests/persistence/persistence_broker.py` | 9 项全过：重启恢复 retained/订阅；inflight/离线队列/入站+出站 QoS2 kill -9 恢复；PUBACK 后立即 kill -9 零丢失；journal 尾垃圾截断+损坏 snapshot 启动失败；跨重启过期；SIGTERM snapshot+清 journal+退出 0；撕裂尾截断后新记录持久；4 轮 kill -9 风暴已确认零丢失；在线 1 MiB 压缩后 kill -9 数据完整 |
| 实时 e2e | `scripts/e2e.sh` | 17 项（mosquitto 客户端 + 原始 socket：keepalive、超限包、分片、畸形、QoS2 握手） |
| Mosquitto 差分 | `tests/diff/diff_broker.py` | 88 用例，0 非预期差异；allowlist 仅 2 条协议版本差异（MQTT5 / MQTT 3.1） |
| 黑盒验收（阶段门禁） | `tests/{limits,qos1,qos2,sessions,fairness}/*.py` | 7 + 7 + 8 + 9 + 3 项全过 |
| 变异 fuzz（网络） | `tests/fuzz/fuzz_broker.py --seconds 60` | 通过：存活、健康检查、RSS 有界 |
| OASIS 3.1.1 条款清单 | `tests/conformance/statements.json` | 141 个唯一 `[MQTT-x.y.z-n]`（含规范排版笔误 2 条并备注）：已测 120，未测 21（客户端专属/不可观测 12、WebSocket 未实现 4、条件未触发 3、元要求 2） |
| 净室一致性套件 | `tests/conformance/run.py`、`scripts/verify-conformance.sh` | 107 测试全过（约 21s），覆盖 120 条款；失败输出条款号 + 收发 hex + 重跑命令；JSON 报告 |
| Mosquitto 校准 | `run.py --mosquitto`（`deviations.json`） | 105 过 / 2 skip（Mosquitto 差异：未知协议级别回 MQTT5 CONNACK；顶替时不发旧遗嘱，tio 按 3.1.1 规范发布） |
| 植入故障抽查 | `scripts/mutant-check.sh` | 8/8 变异体被对应测试杀死（CONNECT 保留位、空 client id+clean=0、非法过滤器、QoS1 重连重传、QoS2 重复投递、retained 清除、`$` 规则、协议版本 CONNACK 码） |
| 外部基线 | `tests/upstream/run_paho_testing.py` | Eclipse paho.mqtt.testing `client_test.py`（3.1.1，commit `fdab9d2b`）10 项：9 过，1 项预期失败 `test_subscribe_failure`（需要 ACL 拒绝订阅，未实现；无 ACL 配置的 Mosquitto 同样失败） |
| 异构客户端 | `tests/clients/hetero_clients.py` | mosquitto CLI、MQTTX CLI（`-V 3.1.1`）、paho-mqtt 2.2.0（uv venv）：QoS 1/2、retained 全过 |
| 混沌（Toxiproxy 2.13） | `tests/chaos/chaos_broker.py` | 4 项全过：1 字节切片 + 延迟 raw QoS2 握手；1 字节上行切片跑完整 e2e 17 项；4KB/s 限速慢消费者不拖慢快订阅者且停滞消费者被 outbox 上限截断关闭（收 478/3000 后 EOF、RSS 有界）；QoS1 PUBACK 前 `reset_peer` 后重连 `session_present=1` 并 `DUP=1` 同 pid 重传 |
| 资源泄漏门禁 | `tests/leak/leak_check.py` | 3 轮 × 150 客户端 + 探测连接：FD 回到基线（8）、RSS 稳定（1840 KB）、broker 健康 |
| Linux 实机（Docker） | `tests/linux/verify-linux-docker.sh` | Ubuntu 24.04 aarch64 容器（Blood 0.0.30 自动下载）：`blood check`、101 单测、`blood build`、e2e 17 项全过 |
| 性能摸底 | `tests/bench/smoke_bench.py`，见 `docs/perf-baseline.md` | ~6.4k conn/s（顺序）、~6.6k conn/s（100 并发）、~88k msg/s QoS1（100B，窗口20）、RSS ~2.1MB |

## 与“完整生产化”的差距（仍在后置范围）

- 无持久化（journal/快照，重启丢失 retained/会话/离线队列）、无认证/ACL/TLS（TLS 方案为前置代理）、无配置热加载、无 `$SYS`/Prometheus 指标、无集群/桥接、无 WebSocket、仅 MQTT 3.1.1（不支持 MQTT 5.0/3.1）。
- paho.mqtt.testing 的 `test_subscribe_failure` 预期失败（无 ACL）。
- 未做 24h 长稳、1k/10k 连接压测与有代表性的跨公网性能对比。
- retained 待补发快照按匹配过滤器份数占用引用且不额外计入 `stored_bytes`（重叠大量过滤器 + 大量 retained 时内存放大）。
