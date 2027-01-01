# 验证与门禁总览（P0–P7）

一键入口：`scripts/verify-all.sh`（默认 `FUZZ_SECONDS=60`，可用环境变量覆盖）。

| 层 | 脚本 / 目录 | 结果 |
|---|---|---|
| 核心纯性 + 单测 + lint | `scripts/verify-core.sh`、`scripts/check-core.sh` | 136 个单测全过（P3 +3、P4 +7、P5a +6、P6 +2、P5b +2、P7 模型检查 +9、P7 加固 +6），lint 0，核心无 `needs`/IO/时钟/随机 |
| P7 模型检查 | `model_tests.blood` | 9 项：不变量自检、2 组小上限 depth=5 穷举（3876 状态）、6 组 220 步确定性随机游走、QoS/retained/will/会话/背压/持久化定向模型；7 类植入故障全部杀死，未发现内核 bug |
| P7 随机差分 fuzz | `tests/diff/diff_fuzz.py`、`scripts/verify-difffuzz.sh` | flow/mutate/connect 三种模式对照 Mosquitto 2.1.2；归一化仅非规范顺序；已登记 1 类 connect 校验顺序差异；修复早拒绝后零未解释差异 |
| P7 健壮性 | `scripts/verify-hardening.sh`、`tests/hardening/hardening_broker.py` | 4 项：早拒绝畸形固定头（fresh 非 CONNECT/type 0/固定长度 RL 错立即关闭、正确长度残缺等待、遗嘱照常）、半开 CONNECT 超时释放槽位/已连接不受影响、metrics HTTP 空闲超时回收 FD、600k PBKDF2 20 并发错误登录时健康 PING 延迟 <500ms 且全部拒绝 |
| P7 持久化故障注入 | `scripts/verify-faults.sh`、`tests/faults/fs_faults.py` | Linux Docker + LD_PRELOAD 3 项全过：journal write EIO / fsync ENOSPC 不发 PUBACK、非零退出、重启健康；SIGTERM snapshot rename ENOSPC 非零退出、journal 不截断、已确认状态恢复 |
| P7 持久化崩溃 soak | `scripts/verify-soak-persistent.sh`、`tests/soak/persistent_soak.py` | 3 发布者 + 持久订阅者 + 6 轮 SIGKILL/重启：5078 条 PUBACK 消息 100% 最终送达（14 条合法重复），持久会话/订阅跨崩溃保留 |
| P6 规模与稳定性 | `scripts/verify-scale.sh`、`tests/soak/scale_soak.py` | smoke 1000 连接 + 10 扇出 + 30s soak 全过；10k 全量实测：10000 顺序连接 0.88s（~11.4k conn/s），订阅 0.50s，10×10k QoS0 扇出 100k 投递 2.01s（~50k msg/s），清理后 FD 回基线 9；60s 40 线程 soak 489k ops、RSS 61.5→61.6MB 稳定、FD final 9；优化前 10k 连接 349s、soak RSS 2.2→77MB |
| P3 持久化与崩溃恢复 | `scripts/verify-persistence.sh`、`tests/persistence/persistence_broker.py` | 9 项全过：重启恢复 retained/订阅；inflight/离线队列/入站+出站 QoS2 kill -9 恢复；PUBACK 后立即 kill -9 零丢失；journal 尾垃圾截断+损坏 snapshot 启动失败；跨重启过期；SIGTERM snapshot+清 journal+退出 0；撕裂尾截断后新记录持久；4 轮 kill -9 风暴已确认零丢失；在线 1 MiB 压缩后 kill -9 数据完整 |
| P5b 可观测性 | `scripts/verify-obs.sh`、`tests/obs/obs_broker.py` | 3 项全过：logfmt 结构化日志 connect/disconnect（clean/eof/keepalive/takeover）原因；auth_fail/acl_deny 事件（publish/subscribe/will）、级别过滤（warn/error）、密码零泄漏；Prometheus `/metrics` 精确增量（连接/订阅/retained 条数与字节/收发出站/离线会话/重连计数）、404、慢 HTTP 分片不阻塞 MQTT 与另一 scrape、非法/占用 metrics 地址启动失败 |
| P5a 配置/监听/收尾 | `scripts/verify-ops.sh`、`tests/ops/ops_broker.py` | 4 项全过：配置文件 listen/limits + 环境变量覆盖（PORT/TIO_LISTEN/TIO_MAX_SESSIONS）、`0.0.0.0` 监听、非法配置/坏 TIO_LISTEN/占用端口启动失败、stalled 消费者 closing 超时后强制关闭并释放会话槽位（publisher 健康、stalled 观察关闭）、内存模式 SIGTERM 退出 0 且停止监听 |
| P4 认证与 ACL | `scripts/verify-auth.sh`、`tests/auth/auth_acl_broker.py` | 8 项全过：PBKDF2-SHA256 哈希认证（含非 UTF-8/内嵌 NUL 二进制密码）、缺失/错误凭据 CONNACK 4/5 后关闭、失败认证不扰动现有连接与会话、匿名开关/非法 env/开放默认、ACL 订阅覆盖矩阵（`sensors/#` 覆盖字面 `sensors`、`bob/+` 不覆盖 `bob/#` 等）+ 混合 SUBACK、publish 拒绝关闭且不投递不改 retained + 用户隔离、遗嘱 ACL 拒绝 0x05 / 允许触发、非法 users/ACL 文件启动失败、clean=0 会话归属跨持久化重启 + 拒绝劫持不扰动在线原主 |
| 实时 e2e | `scripts/e2e.sh` | 17 项（mosquitto 客户端 + 原始 socket：keepalive、超限包、分片、畸形、QoS2 握手） |
| Mosquitto 差分 | `tests/diff/diff_broker.py` | 88 用例，0 非预期差异；allowlist 仅 2 条协议版本差异（MQTT5 / MQTT 3.1） |
| 黑盒验收（阶段门禁） | `tests/{limits,qos1,qos2,sessions,fairness}/*.py` | 7 + 7 + 8 + 9 + 3 项全过 |
| 变异 fuzz（网络） | `tests/fuzz/fuzz_broker.py --seconds 60` | 通过：存活、健康检查、RSS 有界 |
| OASIS 3.1.1 条款清单 | `tests/conformance/statements.json` | 141 个唯一 `[MQTT-x.y.z-n]`（含规范排版笔误 2 条并备注）：已测 120，未测 21（客户端专属/不可观测 12、WebSocket 未实现 4、条件未触发 3、元要求 2） |
| 净室一致性套件 | `tests/conformance/run.py`、`scripts/verify-conformance.sh` | 107 测试全过（约 21s），覆盖 120 条款；失败输出条款号 + 收发 hex + 重跑命令；JSON 报告 |
| Mosquitto 校准 | `run.py --mosquitto`（`deviations.json`） | 105 过 / 2 skip（Mosquitto 差异：未知协议级别回 MQTT5 CONNACK；顶替时不发旧遗嘱，tio 按 3.1.1 规范发布） |
| 植入故障抽查 | `scripts/mutant-check.sh` | 8/8 变异体被对应测试杀死（CONNECT 保留位、空 client id+clean=0、非法过滤器、QoS1 重连重传、QoS2 重复投递、retained 清除、`$` 规则、协议版本 CONNACK 码） |
| 外部基线 | `tests/upstream/run_paho_testing.py` | Eclipse paho.mqtt.testing `client_test.py`（3.1.1，commit `fdab9d2b`）10 项：9 过，1 项预期失败 `test_subscribe_failure`（paho 原版期望 broker 对 `test/nosubscribe` 拒绝订阅；verify-upstream 默认以无 ACL 模式运行，ACL 能力已在 P4 实现，无 ACL 配置的 Mosquitto 同样失败） |
| 异构客户端 | `tests/clients/hetero_clients.py` | mosquitto CLI、MQTTX CLI（`-V 3.1.1`）、paho-mqtt 2.2.0（uv venv）：QoS 1/2、retained 全过 |
| 混沌（Toxiproxy 2.13） | `tests/chaos/chaos_broker.py` | 4 项全过：1 字节切片 + 延迟 raw QoS2 握手；1 字节上行切片跑完整 e2e 17 项；4KB/s 限速慢消费者不拖慢快订阅者且停滞消费者被 outbox 上限截断关闭（收 478/3000 后 EOF、RSS 有界）；QoS1 PUBACK 前 `reset_peer` 后重连 `session_present=1` 并 `DUP=1` 同 pid 重传 |
| 资源泄漏门禁 | `tests/leak/leak_check.py` | 3 轮 × 150 客户端 + 探测连接：FD 回到基线（8）、RSS 稳定（1840 KB）、broker 健康 |
| Linux 实机（Docker） | `tests/linux/verify-linux-docker.sh` | Ubuntu 24.04 aarch64 容器（Blood 0.0.30 自动下载）：`blood check`、136 单测（含 P3 持久化/帧、P4 认证/ACL、P5a 配置/监听/超时、P6 dirty/keepalive、P5b 日志/指标、P7 模型/加固）、`blood build`、e2e 17 项全过（P7 复验） |
| 性能摸底 | `tests/bench/smoke_bench.py`，见 `docs/perf-baseline.md` | ~6.4k conn/s（顺序）、~6.6k conn/s（100 并发）、~88k msg/s QoS1（100B，窗口20）、RSS ~2.1MB |

## 与“完整生产化”的差距（仍在后置范围）

- 持久化/认证/ACL/配置与监听/结构化日志/Prometheus 指标/模型检查/随机差分/故障注入/健壮性加固已实现（P3–P7）；无 TLS（前置代理）、无运行时配置热加载、无 `$SYS` 主题、无集群/桥接、无 WebSocket、仅 MQTT 3.1.1（不支持 MQTT 5.0/3.1）。
- paho.mqtt.testing 的 `test_subscribe_failure` 预期失败（测试用固定 ACL 文件未配置/只跑默认模式；P4 ACL 功能本身已具备，可在测试里挂 ACL 文件，但当前 verify-upstream 仍按无 ACL 运行）。
- 未做 24h 长稳与跨公网有损环境性能对比（已做 10k 连接/100k 扇出/60s soak 单机实测，见 `docs/perf-baseline.md`）。
- retained 待补发快照按匹配过滤器份数占用引用且不额外计入 `stored_bytes`（重叠大量过滤器 + 大量 retained 时内存放大）。
