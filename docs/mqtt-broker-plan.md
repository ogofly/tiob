# MQTT 3.1.1 Broker 计划（核心优先）

> 范围：先把 MQTT 3.1.1 broker 核心做扎实——协议正确、状态机纯且可测、结构能长大。
> 认证 / ACL / 运维 / 压测等外延后置（P4+）；持久化 P3 进行中，认证与 ACL 契约已定。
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

### P3 持久化与崩溃恢复（完成）

黑盒契约（验收脚本 `tests/persistence/persistence_broker.py`，门禁 `scripts/verify-persistence.sh`）：

- `TIO_DATA_DIR=<dir>` 开启持久化（目录不存在则创建；未设置或为空保持纯内存模式，行为不变）；数据目录包含追加写的 `journal` 与可选的 `snapshot`（原子 rename）；数据目录不可写/损坏必须启动失败并打印原因，不得静默空启动
- 持久状态：retained（含存 QoS）、clean=0 会话（存在性、离线时间、订阅与授予 QoS、出站 QoS1/2 inflight 与等待队列、离线队列、入站 QoS2 pending）；`TIO_SESSION_EXPIRY_MS` 离线过期按墙上时间跨重启/停机生效
- 先落盘再确认：任何 PUBACK / PUBREC / PUBCOMP / PUBREL（以及 CONNACK session_present、SUBACK 等改变持久状态的响应）在对应状态持久化（fsync）前不得发出；SIGKILL 后已确认状态零丢失
- 恢复：启动读 snapshot + 重放 journal；journal 尾部撕裂/垃圾帧记为损坏尾部，忽略并截断（截断后新写入的记录在下次崩溃后仍可恢复）；snapshot 损坏则启动失败（非零退出）；文件有校验和/帧边界
- 在线压缩：journal 达到阈值（1 MiB）时在落盘后、发 socket 前原子写 snapshot 并截断 journal（不在 SIGTERM 也能保持 journal 有界、启动可恢复）；SIGTERM 压缩逻辑相同
- 优雅退出：SIGTERM 停 accept、flush、写 snapshot（compact）并截断 journal 后以退出码 0 结束；重启后 snapshot + 新 journal 继续可恢复
- 恢复后重连：inflight 以 `DUP=1` 同 packet id 重传；AwaitPubcomp 只重发 PUBREL；离线队列 FIFO 投递；入站 QoS2 待 PUBREL 状态保留
- 验收项：`tests/persistence` 9 项（retained/订阅重启、inflight/离线/入站+出站 QoS2 kill -9 恢复、确认即杀零丢失、journal 尾垃圾+snapshot 损坏拒绝、跨重启过期、SIGTERM snapshot 压缩、撕裂尾截断后新写入持久、kill -9 风暴已确认零丢失、在线压缩 journal 有界）；回归 `scripts/verify-all.sh` 全绿
- 限制（需在 README 写明）：fsync 逐条/组提交策略与吞吐代价；磁盘占用上限/压缩频率；崩溃只保证已确认零丢失，不保证未确认消息送达

### P4 认证与 ACL（完成）

黑盒契约（验收脚本 `tests/auth/auth_acl_broker.py`，门禁 `scripts/verify-auth.sh`）：

- `TIO_USERS_FILE=<path>`：`username:$pbkdf2-sha256$<iterations>$<salt_hex>$<hash_hex>`（PBKDF2-HMAC-SHA256，32 字节 dk，salt 十六进制，raw CONNECT password 字节）；`#` 注释/空行忽略；重复用户、格式错、迭代 0、非法十六进制、空用户名、文件缺失均启动失败并打印原因；未设置/为空则不启用认证层（保持匿名开放，兼容既有测试）
- 认证：启用 users 文件时 CONNECT 必须带 username+password 且校验通过；缺失/未知用户/密码错 → CONNACK 0x04 或 0x05 后关闭连接；认证失败不得干扰同 ClientId 的现有连接/会话；`TIO_ALLOW_ANONYMOUS=1` 允许无凭据连接为匿名用户（受 ACL 约束），`0` 为启用 users 文件时的默认，其他值启动失败
- clean=0 会话归属认证用户名：其他已认证用户用同 ClientId 连接（clean=0 或 clean=1）→ CONNACK 0x05；原主重连 `session_present=1`；重启后（P3）归属仍生效
- `TIO_ACL_FILE=<path>`：`user <name>` 设定后续规则归属（首个 `user` 之前的规则归匿名用户），`topic [read|write|readwrite] <filter>`（默认 readwrite），`#` 注释/空行；未知指令/缺 filter/非法过滤器/空 `user`/多余字段/文件缺失均启动失败；用户无规则即拒绝全部（不回退匿名）
- ACL 语义：publish 主题必须匹配该用户允许的 write 过滤器，拒绝时不投递不保留并关闭该连接（不发 ACK）；subscribe 请求过滤器必须被允许的 read 过滤器完全覆盖（按 MQTT 过滤器语义：`sensors/#` 覆盖字面 `sensors`、`sensors/room/temp`，`bob/+` 不覆盖 `bob/#`、`bob/a/b`），否则该过滤器 SUBACK 0x80（同一 SUBSCRIBE 可混合授权码）；遗嘱主题在 CONNECT 时按 write 校验，拒绝 → CONNACK 0x05 后关闭；retained 拒绝写不清除原值
- TLS 仍按既定决策由前置代理终止（不在 broker 内做）；密码哈希只用加盐慢哈希（PBKDF2-SHA256，常量时间比较；迭代次数下限/上限在 README 写明）
- 验收项：`tests/auth` 8 项（认证拒绝/成功、失败认证不扰动现有连接与会话、匿名开关与非法 env、ACL 订阅覆盖矩阵+混合 SUBACK、publish 拒绝关闭与用户隔离、遗嘱+retained ACL、非法 users/ACL 文件启动失败、会话归属跨持久化重启）；回归 `verify-all.sh` 全绿

### P5a 配置、监听地址与僵死连接收尾（完成）

黑盒契约（验收脚本 `tests/ops/ops_broker.py`，门禁 `scripts/verify-ops.sh`）：

- `TIO_CONFIG=<path>` 读取 `key = value` 配置文件（整行 `#` 注释/空行忽略，key/value 两侧空白忽略）；未设置/为空用内置默认
  - `listen = <ipv4|ipv6字面量>:<port>`（如 `127.0.0.1:1883`、`0.0.0.0:1883`、`[::1]:1883`）
  - `data_dir`、`users_file`、`acl_file`、`allow_anonymous`、`closing_timeout_ms`
  - 全部限制键：`max_packet`、`max_outbox`、`max_inbox`、`max_sessions`、`max_subscriptions`、`max_retained`、`max_retained_bytes`、`max_stored_bytes`、`max_inflight`、`retry_ms`、`max_queued_bytes`、`session_expiry_ms`、`max_offline_sessions`
  - 未知键、无 `=`、空 key/value、非法整数/布尔/ listen/端口 0 或 >65535、文件缺失或不可读 → 启动失败（非零退出并打印原因）；监听端口被占用也失败并打印原因
- 优先级：环境变量 > 配置文件 > 默认；空环境变量视为未设置（不覆盖配置）。`TIO_LISTEN` 覆盖 `listen`；`PORT` 只覆盖最终监听地址的端口部分；`TIO_DATA_DIR`/`TIO_USERS_FILE`/`TIO_ACL_FILE`/`TIO_ALLOW_ANONYMOUS`/`TIO_CLOSING_TIMEOUT_MS` 及既有 `TIO_MAX_*`/`TIO_RETRY_MS`/`TIO_SESSION_EXPIRY_MS` 覆盖对应配置键；无配置文件时保持只监听 `127.0.0.1:$PORT` 的既有行为
- `closing_timeout_ms`（env `TIO_CLOSING_TIMEOUT_MS`，默认 ≥5000）：被内核标记为 closing（outbox 溢出）的连接若在此时限内无法把待发数据写完（对端不读），强制关闭并释放会话槽位与 FD，不等对端
- SIGTERM 在纯内存模式也优雅退出（退出码 0，停止监听）
- 验收项：`tests/ops` 4 项（配置 listen/limits + 环境变量覆盖、0.0.0.0 监听与非法配置/坏 TIO_LISTEN/占用端口启动失败、closing 超时释放僵死连接槽位、内存模式 SIGTERM 退出 0）；回归 `verify-all.sh` 全绿

### P6 规模优化与稳定性验证（完成）

规模摸底发现两个真实问题（`tests/soak/scale_soak.py` 复现）：

1. **连接/事件路径 O(N) 放大**：`server.blood` 每轮 `sweep_once` 遍历全部 socket 并逐个 `watch_token`（kevent modify），`on_client` 线性查找 sock，`server_closing_deadline` 每轮扫描全部 sock；`broker.blood` 的 `has_work()`/`service()` 每轮扫描全部 session；10k 顺序连接退化到 ~29 conn/s（单连接 ~35ms，O(N²)），10k 空闲连接下每事件成本不可接受
2. **keepalive 定时器堆随流量无界增长**：`receive`/`service` 每次处理都调用 `schedule_keepalive` 压入新 TimerItem，旧项滞留堆中直到 keepalive 超时；60 线程 9k ops/s 持续 60s 时 RSS 从 2.8MB 涨到 47MB（随已处理报文数线性增长），高流量/长 keepalive 会内存与 CPU 双爆

黑盒契约/验收（`tests/soak/scale_soak.py`，门禁 `scripts/verify-scale.sh`）：

- **性能结构**：运行时改为 handle→sock 索引映射 + 仅处理脏/活跃 socket（内核通知 outbox 变化/关闭/移除/背压切换的 dirty handle），poll 兴趣仅在变化时 modify；closing 超时只跟踪 closing 集合无需每轮扫描全量；内核 `service`/`has_work` 用活跃工作队列（FIFO 公平轮转，语义与原 `WORK_PACKETS`/`REPLAY_BATCH` 公平推进一致），避免每轮全量扫描 session；keepalive 定时器堆大小应为 O(会话数)（Lazy 重排/原位更新均可），不随报文数增长
- **连接规模**：`--conns 10000`（默认 max_sessions 调到 ≥10200）顺序握手完成时间应在数十秒内（目标 ≤15s，不是 O(N²) 的 350s），全部 CONNACK 0x00，broker RSS 合理（< 512MB），FD ≈ 基线 + N
- **扇出**：10k 连接全部订阅同主题，publisher 发 `--fanout 10` 条 QoS0，每个订阅者按序收全 10 条（100k 次投递）
- **清理**：全部 DISCONNECT 后 FD 回到基线 +2 内
- **soak**：`--threads 60 --soak-seconds 60`（QoS1 自投递 + unsubscribe/resubscribe + clean=0 重连 + retained 更新）：无错误、broker 存活可服务、FD 稳定回基线、RSS 峰值 < 热身后 +32MB 且 <256MB（修复 keepalive 堆后不应随 ops 线性增长）；吞吐不低于修复前量级（记录基线）
- **回归**：117+ 单测、`verify-all.sh`（含 60s fuzz、conformance 107、diff 88、limits/qos1/qos2/sessions/fairness、persistence 9、auth 8、ops 4、chaos/leak/clients/upstream）全绿；`tests/soak` 全绿；Linux Docker 实机复验通过
- 记录 1k/10k 连接、扇出、soak 数据到 `docs/perf-baseline.md`；24h 长稳与多线程 recv/send 仍不作为本轮门禁（给出短时 soak 数据与评估结论）

### P5b 可观测性：结构化日志与 Prometheus 指标（完成）

黑盒契约（验收脚本 `tests/obs/obs_broker.py`，门禁 `scripts/verify-obs.sh`）：

- **结构化日志**（stderr，logfmt 行 `ts=<unix_ms> level=<debug|info|warn|error> event=<name> key=value ...`；事件字段值不含换行，简单值直接输出）：
  - `listen` info：`addr=<ip:port>`（启动监听时）
  - `connect` info：`client_id=<id> username=<name|-> clean=<0|1> session_present=<0|1>`（CONNACK 0x00 成功握手，含 resume）
  - `disconnect` info：`client_id=<id> reason=<clean|eof|keepalive|takeover|error|closing_timeout>`（clean=收到 DISCONNECT；eof=对端关闭/读写 EOF；keepalive=1.5× 超时；takeover=被同 client id 顶替；error=socket 读写出错；closing_timeout=closing 超时强制关闭；顶替时旧连接记 takeover，旧 socket 后续关闭不得重复记）
  - `auth_fail` warn：`username=<name|-> reason=<bad_credentials|anonymous_denied>`
  - `acl_deny` warn：`action=<publish|subscribe|will> user=<name|-> topic=<topic 或 filter>`
  - `TIO_LOG_LEVEL` 选择最低输出级别（默认 `info`；`debug<info<warn<error`；非法值启动失败退出 1 打印 `tio: ...`）；级别过滤按上表 level（warn 保留 auth_fail/acl_deny，info 保留 connect/disconnect/listen）
  - **绝不把密码或 CONNECT 凭据字节写入日志**（测试字符串扫描断言）；实现建议：纯内核产出事件记录队列（字符串/枚举），运行时每轮 drain 并格式化输出；事件不参与持久化、不随会话保存
- **Prometheus 指标端点**：
  - `TIO_METRICS_LISTEN=<ipv4>:<port>`（同 listen 语法；未设置/空=关闭；非法/端口占用启动失败退出 1；metrics socket 独立监听，不影响 MQTT listen）
  - 非阻塞 HTTP（与 MQTT 同一 poll 循环，慢请求不得阻塞 MQTT 与其他 scrape）：`GET /metrics` → `200`，`Content-Type: text/plain; version=0.0.4`，`Content-Length`，`Connection: close` 后关闭；其他路径 `404`；支持请求分片到达（收到 `

` 或缓冲到上限如 8KiB 即处理）；HTTP 侧慢客户端不影响 MQTT PING 与其他请求
  - Prometheus 文本指标（允许 `# HELP`/`# TYPE` 注释；数值十进制；计数器重启归零不持久化）：
    - `tio_uptime_seconds`（gauge，进程启动至今秒，浮点或整数）
    - `tio_connections_total`（counter：成功完成 MQTT CONNECT 握手并回 CONNACK 0x00 的次数，含 clean=0 resume；未发 CONNECT 的探测连接/认证失败不计）
    - `tio_connections_connected`（gauge：当前在线连接数）
    - `tio_sessions_offline`（gauge：离线 clean=0 会话数）
    - `tio_subscriptions`（gauge：在线+离线会话的订阅总数）
    - `tio_retained_messages`、`tio_retained_bytes`（gauge：retained 条数、topic+payload 字节）
    - `tio_stored_bytes`（gauge：内核 stored_bytes）
    - `tio_messages_received_total`（counter：被接受处理的入站 PUBLISH 包数，ACL 拒绝的不计）
    - `tio_messages_sent_total`（counter：出站 PUBLISH 投递数，按每个匹配订阅各计一次，含 retained 补发/遗嘱；不含控制包）
    - `tio_bytes_received_total`、`tio_bytes_sent_total`（counter：MQTT 监听连接上读写字节数，不含 metrics HTTP）
  - 验收场景：精确校验连接/订阅/retained（含字节）/消息收发/离线会话/重连计数增量；HTTP 404；慢 HTTP 分片请求时 MQTT 与另一 scrape 仍正常；非法/占用 metrics 地址启动失败
- 验收项：`tests/obs` 3 项（结构化日志连接/断开原因含 keepalive 超时；认证/ACL 事件与级别过滤、无密码泄漏；Prometheus 指标增量与 HTTP 行为/非阻塞/错误启动）；回归 `verify-all.sh` 全绿
- 限制写 README：日志格式无转义规范（含空格/换行的 client id/topic 会破坏字段解析，生产可后续加引号/JSON）；指标仅在主线程更新，重启归零；无直方图/延迟指标；metrics 端点无鉴权（应绑内网/本机）

### P7 全面验证加固：模型检查、随机差分、故障注入、健壮性与崩溃 soak（完成）

对照 Mosquitto 2.1.2 + 净室/模型方法补齐深度验证，发现并修复真实缺口：

- **P7a 模型检查/不变量**：纯内核小上限有界状态探索 + 强不变量（会话/订阅/retained trie、stored 记账独立重算、消息引用计数/空闲表、定时器堆、工作队列/dirty、outbox/背压、QoS1/2 协议语义、会话所有权/过期/顶替）；对植入故障做杀死验证
- **P7b 随机差分 fuzz**（`tests/diff/diff_fuzz.py`，`scripts/verify-difffuzz.sh`）：flow（多客户端随机 SUBSCRIBE/UNSUBSCRIBE/PUBLISH QoS0/1/2/retain/will/ack/DISCONNECT/异常断线）、mutate（合法帧变异/截断/随机字节）、connect（随机 flags/keepalive/cid/extra）；逐步骤对比 Mosquitto 回包与 EOF；自带场景保存与 `--repro`；归一化仅限非规范顺序（control 与 PUBLISH 交错、重叠订阅同消息副本顺序）；已知校验顺序差异（空 client id+clean=0 且畸形 CONNECT：Mosquitto 先回 0x02、tio 严格关闭）显式计数并验证精确模式
- **P7c 故障注入**（`tests/faults/fs_faults.py` + `fault_shim.c`，`scripts/verify-faults.sh`，Linux LD_PRELOAD/Docker）：journal write EIO / fsync ENOSPC 时不得发 PUBACK 且非零退出、重启健康；SIGTERM snapshot rename ENOSPC 时退出非零、journal 不截断、已确认 retained/持久会话重启后完整
- **P7d 健壮性/DoS**（`tests/hardening/hardening_broker.py`，`scripts/verify-hardening.sh`）：
  - 早拒绝畸形固定头（对齐 Mosquitto）：未 CONNECT 时首字节非 CONNECT 立即关闭；CONNECT 后 type 0 立即关闭；PUBACK/PUBREC/PUBREL/PUBCOMP/UNSUBACK RL!=2、PINGREQ/PINGRESP/DISCONNECT RL!=0 在 varint 完成即关闭，不等 body；正确长度残缺 body 仍等待；早关闭仍触发遗嘱
  - `connect_timeout_ms` / `TIO_CONNECT_TIMEOUT_MS`（默认 10000）：半开/未完成 CONNECT 连接超时关闭，释放会话槽/FD，已连接 keepalive=0 会话不受影响
  - `metrics_timeout_ms` / `TIO_METRICS_TIMEOUT_MS`（默认 5000）：metrics HTTP 慢连接/残缺请求超时关闭并回收 FD，不阻塞 MQTT/其他 scrape
  - 认证哈希隔离：用户文件 600k 迭代 PBKDF2 下 20 个并发错误登录期间，健康连接 PING 延迟有界（<500ms），所有失败登录最终被拒
- **P7e 持久化崩溃 soak**（`tests/soak/persistent_soak.py`，`scripts/verify-soak-persistent.sh`）：3 个 QoS1 发布者 + 1 个 clean=0 持久订阅者，反复 SIGKILL/重启；每个收到 PUBACK 的消息必须最终至少送达一次（允许重复），持久会话/订阅跨崩溃保留
- **结果**：模型检查 9 项（136 单测，穷举 3876 状态 + 6×220 步随机游走，7 类植入故障全杀，无新内核 bug）；差分 fuzz flow/mutate/connect 45 例 0 divergence（归一化非规范顺序/PID，1 类 connect 校验顺序差异登记）；加固 4 项（早拒绝畸形固定头、半开 CONNECT 超时、metrics HTTP 空闲超时、600k PBKDF2 20 并发洪泛下健康 PING <500ms）；故障注入 3 项（journal write/fsync 失败不发 PUBACK、snapshot rename 失败不丢已确认状态）；崩溃 soak 6 轮 5078 条 PUBACK 消息 100% 最终送达（14 重复）；既有全部门禁 + `verify-all.sh` 全绿
- 出口：上述新门禁全绿；全部既有门禁 `verify-all.sh` 全绿；Linux Docker 复验；发现的真实 broker 缺口修复并提交（已达成）
- 后续（仍不做）：24h 长稳、多线程 recv/send、MQTT 5.0/WebSocket、部署产物、日志转义与延迟指标

### 后续（待做）

- **P5b 后续**：部署产物（systemd/容器）、日志结构化 JSON/转义、延迟直方图、`$SYS` 主题（可选）
- **P6 后续**：24h 长稳、多线程 recv/send（视规模数据决定）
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

- Blood pre-alpha（0.0.29）：锁定工具链；已知坑（忽略 `bool`/`Result` 不报错、并发 build 会互相干扰、二进制字节受 store 历史影响）写进开发注意事项；官方 llms.txt 明确标准库密码学/TLS 未审计、不建议生产使用，本项目的 PBKDF2 认证依赖 `std.crypto`，需在文档/风险中披露
- 所有权：slab + 下标先做小原型（消息 slab + 订阅 trie）验证 Blood 下可行再铺开
- 仅 macOS arm64 实机验证过；Linux 在 P2 必须实测
- 单线程吞吐上限未知：P2 只摸底，不够再评估多线程收/发（状态仍单线程）
- 范围控制：MQTT 5、认证、ACL、TLS 仍后置；持久化按 P3 黑盒契约实现（落盘在运行时层，内核保持纯数据；内核可输出/恢复可序列化状态与变更，不直接做文件 IO）；QoS 2 已纳入 P1e
