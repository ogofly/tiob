# MQTT 3.1.1 Broker 计划（核心优先）

> 范围：先把 MQTT 3.1.1 broker 核心做扎实——协议正确、状态机纯且可测、结构能长大。
> 认证 / ACL / TLS / 持久化 / 运维 / 压测等外延后置（P3+）。
> 借 `ichor`（Blood 写的 MQTT 5.0 broker）的架构与验证方法，不用它的 MQTT 5 代码和测试。
> 工具链：Blood 0.0.29，包名 `tio`。
> 交付定位：可信内网/本机可用的 broker 库 + 示例二进制；未做认证/ACL/持久化前不宣称"生产可用"。

## 核心目标

- 3.1.1 协议正确：CONNECT/CONNACK、PUBLISH、PUBACK、PUBREC/PUBREL/PUBCOMP、SUBSCRIBE/SUBACK、UNSUBSCRIBE/UNSUBACK、PINGREQ/PINGRESP、DISCONNECT
- QoS 0/1/2 双向正确（QoS 2 原暂缓；因它迫使 SUBACK 降级、遗嘱/retained 截断、入站 QoS2 断开和 diff allowlist 等临时特例，反而让校验更难，现纳入实现）
- 会话：clean session、进程内持久会话、inflight 窗口与重传、离线队列、keepalive 1.5×、遗嘱、retained、client id 顶替
- 内核纯：协议内核不碰 socket/文件/时钟/随机，时间 `now` 注入，可确定性重放；运行时只做 poll + 收发
- 行为以 Mosquitto 2.1.2 为对照（差分测试），差异有清单
- 有界：包、发件箱、订阅、会话、排队消息、retained 都有上限并记账；慢客户端/恶意输入不拖垮全局

## 架构

```
packet.blood / topic.blood   报文编解码、主题规则（纯函数）
broker.blood                 协议内核：会话、订阅 trie、retained trie、消息 slab、QoS 状态机、定时器（纯数据）
server.blood                 运行时：poll、accept、recv/send、定时器唤醒；不写协议规则
main.blood                   示例入口
```

内核接口（形态，签名按 Blood 约束落地）：

- `Broker.new(limits, seed)`；`open(now) -> ConnId`（满则拒绝）
- `receive(conn, bytes, now)`：任意分片；处理所有完整报文
- `closed(conn, now)`：网络断开 → 触发遗嘱；clean=0 保留会话
- `tick(now)`：keepalive 超时、QoS 1 重传、会话清理
- `deadline() -> u64`：最近定时器时刻，运行时据此设 poll 超时
- 输出：每连接有界 outbox；运行时 `out_view(conn)` 取待发字节、`wrote(conn, n, now)` 告知已写；内核给 `dirty`/`closing` 标记；outbox 高水位时运行时暂停读该连接
- `limits`：单包大小、outbox、订阅数、排队消息数/字节、retained 数/字节、重传间隔、会话过期、最大连接数、每轮每连接读字节与工作预算
- `seed`：`SecureMap` 哈希密钥，由运行时注入，内核不取随机

设计要点：

- Blood 无隐藏引用计数 → 全部用 slab + 下标：消息 slab（引用计数，fanout 只存一份）、会话 slab、定时器堆
- client id / 主题层级等不可信 key 用 `SecureMap` 防碰撞
- 订阅用 trie（按层），retained 用 trie，通配符只访问能匹配的分支；空节点回收并计入记账
- 每轮每连接限额（读取字节数、trie 节点访问数、写消息数）；超了留到下一轮，retained 分批下发，避免单连接/大 retained 卡住一轮
- 发送顺序：同连接 FIFO；先订阅回执/确认再消息（按规范）；retained 补发在 SUBACK 之后

## 3.1.1 必测规则清单

1. CONNECT：协议名/版本不对回 `0x01`；保留位、will QoS/retain、password 无 username 等非法标志断开；空 client id + clean=1 自动生成、clean=0 回 `0x02`；重复 CONNECT 断开；首个报文非 CONNECT 断开
2. CONNACK：`session_present` 仅在 clean=0 且已有会话时为 1；失败 CONNACK 后关闭
3. keepalive：1.5× 无任何报文断开并触发遗嘱；keepalive=0 不超时
4. 遗嘱：异常断连/超时/协议错误/被顶替触发；正常 DISCONNECT 清除；will retain 入 retained 库；空 payload 合法
5. PUBLISH：发布主题非空、不含通配符；QoS 0 无 packet id 且 DUP=0；QoS 1/2 packet id 非 0
6. QoS 1：入站先提交再 PUBACK；出站 packet id 分配/回收、inflight 窗口、PUBACK、超时重传 DUP=1、重连重传；投递 QoS = min(发布, 订阅)
6b. QoS 2（原暂缓，现纳入）：入站 PUBLISH→PUBREC（同 pid 重复 PUBLISH 不重复投递），PUBREL→PUBCOMP 后转发（对齐 Mosquitto：收到 PUBREL 转发）；重复/未知 PUBREL 回 PUBCOMP；非法 flags 断开；出站 PUBLISH→PUBREC→PUBREL→PUBCOMP，超时重传（PUBLISH DUP=1 / PUBREL），重连恢复状态；与 QoS 1 共用窗口/pid；clean=0 保留未完成入站/出站 QoS 2 状态；SUBACK 原样授予请求 QoS（0/1/2）
7. retained：存发布 QoS（0/1/2），补发按 min(存 QoS, 授予 QoS)；空 payload 清除且仍转发给现有订阅者；实时投递 retain=0；新订阅 retain=1；重复订阅同 filter 重新补发；取消订阅后不再投递；`$` 主题规则
8. SUBSCRIBE/UNSUBSCRIBE：flags 校验；非法过滤器断开（同 Mosquitto）；至少一个 filter；重复订阅替换 QoS；多 filter 逐个回码；UNSUBSCRIBE 未订阅也回 UNSUBACK
9. 重叠订阅：每个匹配订阅各发一份（同 Mosquitto，3.1.1 允许）
10. 分片/粘包/空读：任意切分与合并的报文流结果一致；大包（>4 KiB）多轮读写正确；超限包断开
11. 畸形包：保留类型、错误 flags、剩余长度 >4 字节、越界长度、非法 UTF-8/NUL 主题、主题含通配符
12. 会话：clean=1 重连无会话；clean=0 保留订阅、QoS 1/2 出站 inflight 与等待队列、入站 QoS 2 未完成状态，`session_present=1`；离线排队 QoS 1/2（上限/溢出策略明确）；同 client id 新连接顶替旧连接；超出上限的 outbox/队列断开或丢弃策略明确
13. 顺序与去重：同连接同主题 FIFO；重连重传保持顺序；QoS 1 可能重复（至少一次）写文档

## 质量门禁（3.1.1 核心版）

原则：外部权威、纯黑盒、原始字节、可机器读；测试资产与实现隔离，不让实现方自己改卷子。

| 层 | 本轮（3.1.1 核心）怎么做 | 暂不做 / 说明 |
|---|---|---|
| 规范一致性 | ① 从 OASIS 3.1.1 规范整理 `MQTT-x.y.z-n` 语句清单与覆盖矩阵；② `tests/conformance/` 净室套件（Python 标准库 + 原始 socket，`@covers` 标条款，输出 JSON：条款号 + 实际收发 hex + 重跑命令）；③ 引入 paho.mqtt.testing `client_test.py`（3.1.1）+ Mosquitto `test/broker/` 中适用 3.1.1 的脚本做外部基线（薄包装启动 `./tio`，不适用项列 skip 原因）；④ `tests/upstream/` 固定 commit/哈希 | mqtt5-conformance 只测 MQTT 5.0，留到后置；Mosquitto 整套里 MQTT5/桥接/持久化/插件用例不跑 |
| 差分测试 | `tests/diff/`：同时启动 Mosquitto 2.1.2 与 `./tio`，同一原始字节流（合法包、错误 Remaining Length、非法 UTF-8/NUL、乱序 flags、边界值、QoS 0/1/2 全流程）发两边，比对回包、是否断开、转发结果；allowlist 只剩协议版本不支持（MQTT5/3.1）两条有据可查的差异 | 随机差分 fuzz 先做固定用例集，P2 有余力再加随机变异 |
| 异构客户端 | 必跑 `mosquitto_pub`/`mosquitto_sub`（3.1.1）；`mqttx` CLI（`-V 3.1.1`）补充；P2 至少再加一个非 mosquitto 客户端（paho-python 或 paho-go，本机有 uv/Go） | 不写自研客户端来自测 |
| 畸形包 / Fuzz | ① Blood 属性测试 `blood test --fuzz`（记录 seed 可复现）+ `core_tests.blood` 随机字节喂 `peek_frame/parse_packet/receive`：不 trap、不超限、输出始终是可解析的服务端报文；② `tests/fuzz/` Python 变异器（随机字节 + 合法包变异）轰炸 `./tio`，断言进程存活、内存/FD 有界、之后仍能正常服务；失败保留最小输入 | Blood 没有 libFuzzer/AFL 集成；mqtt_fuzz/AFLNet 以 MQTT 5 为主，先用自建变异器 |
| 混沌 / 时序 | Toxiproxy 2.13（已装：`/opt/homebrew/opt/toxiproxy/bin/toxiproxy-server` + `toxiproxy-cli`，HTTP API `127.0.0.1:8474`）+ `tests/chaos/` 脚本：① `slicer`（1 字节切片 + 延迟）跑全部 e2e；② `bandwidth` 限速/慢读制造慢消费者，验证 outbox 上限断开且不拖累别人；③ `timeout` / `reset_peer` 在 QoS1 PUBACK 前强制 RST，验证重连 DUP 重传（P1c 后）；④ keepalive 1.5× 边界用假时钟 | 崩溃恢复（SIGKILL 重启零丢失）在 P3 持久化后做 |
| 状态机属性 | 假时钟注入的随机操作序列除了“同 seed trace 一致”，还要断言不变量：顶替后旧会话消失且不误删新会话；正常 DISCONNECT 无遗嘱，异常断线/超时/顶替恰好一次；outbox/队列不超 limit；QoS0 输出可解析且与输入一致；QoS1 至少一次且重连带 DUP；随机字节不 trap | QoS2 精确一次、MQTT5 会话/遗嘱延迟等随对应功能后置 |
| 压测 / 资源门禁 | `scripts/leak-check.sh`：N 客户端连接+收发后全部断开，等 5s，断言 broker 仍可服务、FD 回到基线（macOS `lsof -p` / Linux `/proc/<pid>/fd`）、RSS 不持续上涨；吞吐/延迟摸底用 `mqttx bench` 或自写 raw loadgen（带序号连续校验），上千连接时再评估 emqtt-bench | 24h 长稳、多线程 race 检测后置；Blood sanitizer 对纯 Blood 代码覆盖有限（ichor 实测 `--ubsan` 只查 C），不依赖它 |
| 工程纪律 | ① 测试资产目录 `tests/`、`scripts/verify*.sh` 只读：`tests/upstream/` 记 commit/哈希，验收脚本哈希进 `tests/HASHES`，改动需显式审查；② 单一入口：`scripts/verify-core.sh`（check-core + check + test + lint）、`verify-m1.sh`、`verify-conformance.sh`、`verify-chaos.sh`、`verify-all.sh`；③ 失败只打印：条款号 + 测试名 + 实际收发 hex + 最小重跑命令 | 暂不上 CI 服务，本机脚本先统一入口 |

阶段门禁（对应下面的阶段）：

- **M0 已过**：内核拆分、确定性回放、纯性检查
- **M1 = P1a**：握手/保活/遗嘱/retained/QoS0/畸形包；随机字节 fuzz 60s 0 crash；Mosquitto 差分通过
- **M2 = P1b + P1c**：trie/slab/上限 + QoS1；差分 + 属性不变量通过
- **M3 = P1d + QoS 2**：持久会话/离线队列/顶替/会话过期 + QoS 2 双向与状态恢复；diff allowlist 仅剩版本差异（2 条）
- **M4 = P2**：3.1.1 净室套件 + 外部基线（paho 3.1.1 / Mosquitto 子集）+ 差分固化 + 1 字节 slicer + 慢消费者 + 泄漏门禁 + 至少一个非 mosquitto 客户端 + Linux 实机

## 阶段

### P0 内核拆分（不加功能）

- [x] 按上面接口把 `broker.blood` 拆成纯内核 + `server.blood` 运行时
- [x] 现有单测迁到内核接口（保持当前 3.1.1 行为不变；新增发件箱记账用例）
- [x] 内核纯性检查：`scripts/check-core.sh` 断言核心文件不出现 `needs`/`std.sys.*`/`std.time.*`/`std.os.*`/`std.rand.*`
- [x] 随机步进测试：`core_tests.blood` 随机客户端/随机分片/400 步 × 5 seeds，同输入两次运行逐字节一致
- [x] `scripts/e2e.sh` 全链路继续全绿（12 项）
- 出口：行为等价、内核无 IO、确定性可回放

### P1 协议补齐与数据结构

- [x] P1a QoS 0 细节：CONNECT/keepalive/遗嘱/retained/SUBSCRIBE 校验/畸形包/上限，全部补测试；与 Mosquitto 差分对比（验收：39 单测、e2e 17 项、diff 79 用例/4 条有校验器的已知差异、fuzz 60s 0 失败）
- [x] P1b 数据结构：消息 slab + 引用计数、会话 slab、订阅 trie、retained trie、定时器堆、SecureMap、内存记账与各项上限（验收：52 单测、limits 7 项、e2e 17、diff 79/4、fuzz 10s；retained 补发统一为只受 max_outbox 约束）
- [x] P1c QoS 1：入站正确按订阅 QoS 投递；出站 packet id/inflight/PUBACK/超时重传；retained/遗嘱 QoS 上限 1；QoS 2 入站断开（验收：61 单测、qos1 7 项、limits 7、e2e 17、diff 79/4、fuzz；重连重传随 P1d clean=0 会话）
- [x] P1d 会话：clean=0 进程内持久会话、重连重传（inflight 恢复）、离线 QoS 1 队列（上限+溢出策略）、顶替、会话过期策略、`session_present`（验收：75 单测、sessions 9 项、limits 7、qos1 7、e2e 17、diff 79/4、fuzz）
- [x] P1e QoS 2（原暂缓，现纳入，先于公平调度）：入站 PUBLISH→PUBREC（pid 去重）→PUBREL→PUBCOMP 后按 `min(发布, 授予)` 投递（时序对齐 Mosquitto）；重复 PUBLISH/PUBREL 幂等、未知/重复 PUBREL 回 PUBCOMP、非法 flags 断开；出站 PUBLISH→PUBREC→PUBREL→PUBCOMP 状态机、超时重传（PUBLISH DUP=1 / PUBREL）、重连恢复；与 QoS 1 共用窗口/pid/等待队列；SUBACK 原样授予 0/1/2；retained/遗嘱 QoS 2 不截断；clean=0 会话保留入站/出站 QoS 2 未完成状态；记账/上限覆盖 QoS 2 未确认逻辑字节；移除 diff allowlist 的 2 条 QoS2 项并新增 QoS2 差分用例（验收：89 单测、qos2 8 项、diff 88 用例/allowlist 仅 2 条协议版本、qos1 7、limits 7、sessions 9、e2e 17、fuzz）
- [x] P1f 公平调度：每连接每轮预算、outbox 高水位暂停读、retained 分批补发（验收：101 单测、fairness 3 项、qos2 8、qos1 7、limits 7、sessions 9、diff 88/2 allow、e2e 17、fuzz）
- 出口：3.1.1 QoS 0/1/2 与 Mosquitto 差分一致（仅版本差异 2 条）；断网重连/重复 PUBACK/PUBREC/PUBREL/大量 retained/退订重订等场景全过

### P2 加固与验证（对应质量门禁 M4）

- [x] 从 OASIS 3.1.1 规范整理规范语句清单（`MQTT-x.y.z-n`），建覆盖矩阵：`tests/conformance/statements.json` 141 条（含规范排版笔误 2 条并备注），已测 120 / 未测 21（原因分类记录）
- [x] 净室一致性测试（Python 标准库 + 原始 socket，`@covers` 标语句）：107 测试全过，覆盖 120 条款；失败输出条款号 + hex + 重跑命令；JSON 报告；对 Mosquitto 2.1.2 校准 105 过 / 2 条登记差异（`deviations.json`）
- [x] 抽查“植入故障必须让对应测试失败”（mutants）：`scripts/mutant-check.sh` 8/8 killed
- [x] 差分测试套件固化（同输入打 Mosquitto 2.1.2 与本 broker）：88 用例，allowlist 仅剩协议版本 2 条
- [x] 外部基线：paho.mqtt.testing `client_test.py`（3.1.1，固定 commit）9 过 / 1 预期失败 `test_subscribe_failure`（需 ACL，无 ACL 配置的 Mosquitto 同样失败）；Mosquitto `test/broker/` 原始脚本未直接适配，改用净室套件 + Mosquitto 校准 + 88 例差分覆盖
- [x] 异构客户端：mosquitto CLI + MQTTX CLI（`-V 3.1.1`）+ paho-mqtt 2.2.0（uv venv）全过
- [x] 畸形/随机字节/随机分片/半包测试；`tests/fuzz/` 网络变异器跑 60s 无 crash/OOM（verify-all 默认 60s）
- [x] `tests/chaos/`：Toxiproxy `slicer` 1 字节（raw 双向 + e2e 上行）全过、`bandwidth` 慢消费者隔离 + 停滞消费者被 outbox 上限截断、`reset_peer` 在 QoS1 PUBACK 前掐断后重连 `DUP=1` 同 pid 重传
- [x] 上限与内存测试：撞各个上限的行为可预期；记账不泄漏
- [x] `tests/leak/leak_check.py`：3 轮 × 150 客户端后 FD 回基线、RSS 稳定、broker 健康；`scripts/verify-*.sh` 单一入口
- [x] Linux（arm64）实机（Docker Ubuntu 24.04，Blood 0.0.30）：`blood check` + 101 单测 + `blood build` + e2e 17 项全过
- [x] 基础摸底：连接 ~6.4k/s 顺序、~6.6k/s 并发 100、QoS1 ~88k msg/s（100B/窗口20）、RSS ~2.1MB，记录于 `docs/perf-baseline.md`
- [x] README 同步支持矩阵/已知限制/与 Mosquitto 差异；`docs/verification.md` 汇总
- 出口：核心协议用例全绿、随机/变异测试无 crash/卡死、差分与限制有文档、验证脚本一键可跑（`scripts/verify-all.sh`）

### 后置（本轮不做，接口留好）

- **P3 持久化**：内核产出变更 journal + 快照 + "先落盘再 ack"（照 ichor 决策 004）；retained/会话/inflight 恢复
- **P4 认证 / ACL / TLS**：用户名密码（SCRAM-SHA-256 或 Argon2id 哈希存储）、ACL（拒绝重叠过滤器规则）、TLS 由代理终止
- **P5 运维**：配置文件、结构化日志、`$SYS` 指标、优雅退出、部署产物
- **P6 压测/长稳**：1k/10k 连接、24h 长稳、多线程 recv/send 评估
- **更后**：MQTT 5.0、WebSocket、桥接/集群、tio 应用层（thing/shadow/method/simple）

## 验证方式

- 本机工具（已加入 PATH）：`blood` 0.0.29、`mosquitto` 2.1.2（含 `mosquitto_pub/sub`）、`mqttx` 1.8.2、`toxiproxy-server`/`toxiproxy-cli` 2.13、`python3`、`go`、`cargo`、`uv`
- 每步跑 `blood check` / `blood test` / `blood lint` / `scripts/check-core.sh`；内核用假时钟做确定性测试
- `scripts/e2e.sh`：mosquitto 客户端真实 TCP 流程（3.1.1），每个阶段补场景；混沌切片通过代理再跑一遍
- 具体工具、门禁与网络变异器见上面「质量门禁（3.1.1 核心版）」

## 提交规范

- 每个阶段/里程碑在其门禁通过后立即做一次 git 提交（P1b、P1c、P1d、P1e QoS2、P1f、P2 各自一次），提交信息写清阶段和门禁结果（如 `P1b: data structures, limits, accounting (verify-p1b ok)`）
- 子 Agent 实现期间不提交；验收方复核通过后提交，并推送到 `github` 与 `origin` 两个 remote
- 提交前确认受保护测试资产与 `docs/spec/**` 未被实现方改动

## 风险与约束

- Blood pre-alpha（0.0.29）：锁定工具链；已知坑（忽略 `bool`/`Result` 不报错、并发 build 会互相干扰、二进制字节受 store 历史影响）写进开发注意事项
- 所有权：slab + 下标先做小原型（消息 slab + 订阅 trie）验证 Blood 下可行再铺开
- 仅 macOS arm64 实机验证过；Linux 在 P2 必须实测
- 单线程吞吐上限未知：P2 只摸底，不够再评估多线程收/发（状态仍单线程）
- 范围控制：MQTT 5、认证、ACL、持久化、TLS 不在本轮；QoS 2 已纳入 P1e（避免暂缓产生的协议特例与差分 allowlist）
