# tio — MQTT 3.1.1 broker（Blood 语言）

用 [Blood](https://blood-lang.org/) 写的单线程、非阻塞 MQTT 3.1.1 broker，只依赖标准库。
协议内核（`packet.blood` / `topic.blood` / `broker.blood`）是纯函数加纯数据：时间 `now` 由外部传入，不碰 socket、文件、时钟或随机；`server.blood` 运行时只做 poll、收发和定时器唤醒。
行为以 Eclipse Mosquitto 2.1.2 为对照（`test/broker/` 协议用例 + 本机实测）。
路线图见 `docs/mqtt-broker-plan.md`，OASIS 3.1.1 规范离线副本在 `docs/spec/oasis-mqtt-v3.1.1/`。

## 构建与运行

```sh
export PATH="$HOME/.blood/bin:$PATH"   # Blood 0.0.29 装在 ~/.blood
blood check
blood test
blood lint
scripts/check-core.sh                  # 内核纯性检查（无 needs/IO/时钟/随机）
blood build                            # 产出 ./tio
PORT=1883 ./tio                        # 默认监听 127.0.0.1:1883；可用 TIO_CONFIG 指定配置文件
```

```sh
# tio.conf（key = value，# 整行注释；环境变量优先于配置文件，空环境变量视为未设置）
cat > tio.conf <<'CONF'
listen = 0.0.0.0:1883
max_sessions = 10000
data_dir = /var/lib/tio
users_file = /etc/tio/users
acl_file = /etc/tio/acl
CONF
TIO_CONFIG=tio.conf ./tio
```

```sh
mosquitto_sub -h 127.0.0.1 -p 1883 -t 'a/+/c' -v
mosquitto_pub -h 127.0.0.1 -p 1883 -t 'a/b/c' -m hi
```

## 支持范围

- 报文：CONNECT/CONNACK、PUBLISH、PUBACK/PUBREC/PUBREL/PUBCOMP、SUBSCRIBE/SUBACK、UNSUBSCRIBE/UNSUBACK、PINGREQ/PINGRESP、DISCONNECT
- 订阅：`+` / `#` 通配符、`$` 开头主题规则；非法过滤器直接断开（同 Mosquitto）；SUBACK 按请求 QoS 授予 0/1/2，每个过滤器记住授予 QoS，重复订阅替换 QoS
- keepalive：1.5× keepalive 内无完整报文断开并触发遗嘱；keepalive=0 不超时
- UTF-8：拒绝畸形 UTF-8、NUL、控制字符与非字符（同 Mosquitto；OASIS 3.1.1 §1.5.3）
- 发布：接受 QoS 0/1/2；投递 QoS = `min(发布 QoS, 订阅授予 QoS)`（实时路由、自订阅、retained 补发、遗嘱统一适用）
- 入站 QoS 1：先回 PUBACK 再转发，DUP 入站照常接受不去重
- 入站 QoS 2（对齐 Mosquitto）：收到 PUBLISH 只记录 pending 并回 PUBREC，不立即投递；同 pid 的重复 PUBLISH（DUP=1 或 0）仅再回 PUBREC、不重复投递；收到 PUBREL 时移除 pending、回 PUBCOMP，然后才按保留规则更新 retained 并路由/自投递一次；重复或未知 PUBREL 幂等回 PUBCOMP；pending 持有消息引用与完整 PUBLISH 帧逻辑字节记账，直到 PUBREL 完成或会话移除/过期/淘汰；每会话 pending 数量上限为 `TIO_MAX_INFLIGHT`、总量受 `TIO_MAX_STORED_BYTES` 约束，超限关闭发布者连接且不追加；clean=0 会话断线保留 pending，重连后 PUBREL 仍能完成且只投递一次，clean=1/移除时丢弃
- 出站 QoS 1/2：每会话 packet id 1–65535 非 0、所有在途 QoS 1/2 共用且唯一；在途窗口 `max_inflight`，窗口满进 FIFO 等待队列，PUBACK/PUBCOMP 释放后按 FIFO 晋升（QoS 1/2 混合）；QoS 1 首帧 DUP=0，超时 `retry_ms` 后同 pid 重传 DUP=1 直到 PUBACK；QoS 2 状态机为 PUBLISH(0x34, DUP=0)→等 PUBREC（超时重传 PUBLISH DUP=1, 0x3C）→收到 PUBREC 切 AwaitPubcomp 并发 PUBREL(0x62)→等 PUBCOMP（超时只重传同 pid PUBREL）→PUBCOMP 后释放；失败/重复 ack 对齐 Mosquitto：未知/重复 PUBACK 静默忽略，未知 PUBREC 回 PUBREL 且不改在途状态，PUBREL 未命中回 PUBCOMP，未知 PUBCOMP 忽略；非法 flags/长度/pid 0 或连接前发 PUBREC/PUBREL/PUBCOMP 断开
- 保留消息：保存发布时 QoS（0/1/2）、订阅时按 `min(存 QoS, 授予 QoS)` 以 retain=1 补发（QoS 2 走完整出站握手）、空 payload 清除（仍转发给现有订阅者）
- 遗嘱消息：异常断线/超时/被顶替时发布，正常 DISCONNECT 清除；支持 will retain 与原始 will QoS 0/1/2（按 `min(will QoS, 授予 QoS)` 投递，QoS 2 原生入 retained 与路由）；空 payload 合法
- 客户端 id：空 id + clean session 自动生成 `tio-N`；空 id + clean=0 回 CONNACK `0x02`
- 重复客户端 id：新连接顶替旧连接（旧连接的遗嘱会发布；clean=0 新连接恢复旧持久会话，clean=1 丢弃旧会话并新建）
- 会话：连接与会话分离。`clean=1` 每次连接都是新会话（`session_present=0`），断线即弃（含入站 pending 与出站 QoS 1/2 在途状态）；`clean=0` 以 client id 为键在内存中持久保留订阅及授予 QoS、QoS 1/2 inflight 状态与 pid、waiting/离线队列、入站 QoS 2 pending 和消息引用记账，CONNACK 在恢复已有会话（在线或离线）时 `session_present=1`，`clean=1` CONNECT 会先彻底丢弃同 client id 旧会话
- 离线会话：保留订阅；其他客户端发布 QoS 1/2 时按 `min(发布 QoS, 授予 QoS)` 只为有效 QoS 1/2 的匹配订阅入 FIFO 队列并记住目标 QoS（QoS 0 丢弃，重叠订阅每个匹配各入一份），不跑重传定时器、不渲染帧；入队后 `waiting_bytes + 逻辑字节 > TIO_MAX_QUEUED_BYTES` 或全局 `stored_bytes + 逻辑字节 > TIO_MAX_STORED_BYTES` 时丢弃新消息（不关会话、不影响其他会话和发布者确认）；离线期间计入 `stored_bytes`（client id、过滤器、inflight/waiting 逻辑字节、入站 pending，保留消息单独计入），不受 `TIO_MAX_SESSIONS` 连接名额限制
- 重连与顶替：clean=0 恢复会话时先回 CONNACK（`session_present=1`），随后按原顺序重发全部 inflight 并为每条重排 `now + retry_ms` 定时器（QoS 1 与 QoS 2 AwaitPubrec 重发 PUBLISH `DUP=1` 同 pid，QoS 2 AwaitPubcomp 只重发 PUBREL），再按窗口空位 FIFO 晋升 waiting（按原目标 QoS、`DUP=0`、新 pid、受 `max_inflight` 限制），PUBACK/PUBCOMP 释放窗口继续晋升；入站 QoS 2 pending 原样保留等待客户端 PUBREL。断线/顶替时清掉旧连接遗留的控制与 QoS 0 帧并扣账，保留会话状态。旧连接句柄被顶替后运行时关闭旧 fd，其清理不会误删新连接接管的会话
- 会话过期：仅对离线 clean=0 会话从断线时刻起计时，`tick(now)` 到 `offline_since + TIO_SESSION_EXPIRY_MS` 时彻底移除（订阅、队列、入站 pending、出站在途、引用与记账全部释放）；在线期间不计时，重连取消，`deadline()` 包含过期定时器
- 离线会话上限：clean=0 会话转入离线时若离线会话数将超过 `TIO_MAX_OFFLINE_SESSIONS`，先彻底移除最旧离线会话（`offline_since` 最小，同刻按断线先后顺序）并保留新离线会话；所有离线的 clean=0 持久会话（包括无订阅/无排队消息的空会话）都计入上限
- 同一次订阅多个匹配的过滤器时，每个匹配订阅各收一份（同 Mosquitto）
- `PORT` 环境变量（1–65535，默认 1883），监听 `127.0.0.1`
- 持久化（`TIO_DATA_DIR` 非空时开启；未设置/为空保持纯内存模式）：retained、clean=0 会话（订阅/授予 QoS、出站 QoS 1/2 inflight 与等待队列、离线队列、入站 QoS 2 pending）落盘并在重启/SIGKILL 后恢复；先 fsync 再发 ACK/响应（详见下节）
- 认证与 ACL（`TIO_USERS_FILE` / `TIO_ACL_FILE` 非空时开启；未设置/为空保持匿名开放）：PBKDF2-SHA256 加盐口令校验、匿名开关、按用户 publish/subscribe/遗嘱 ACL、clean=0 会话归属防跨用户劫持（详见下节）
- 配置与运维（P5a）：`TIO_CONFIG` 配置文件（监听地址/数据目录/用户/ACL/全部上限/closing 超时）、`listen` 支持 `0.0.0.0` 与 IPv6 字面量、环境变量覆盖配置、closing 超时强制释放僵死连接、SIGTERM 优雅退出（内存/持久化模式退出码 0）
- 上限/定时环境变量（正整数；非法/0/溢出时打印 `tio: invalid <NAME>: <value>` 到 stderr 并在监听前退出 1）：`TIO_MAX_PACKET`（默认 1048576）、`TIO_MAX_OUTBOX`（1048576）、`TIO_MAX_INBOX`（默认生效的 `max_packet + 4096 + 8`）、`TIO_MAX_SESSIONS`（10000，并发连接上限；离线会话不占名额）、`TIO_MAX_SUBSCRIPTIONS`（10000）、`TIO_MAX_RETAINED`（10000）、`TIO_MAX_RETAINED_BYTES`（16 MiB）、`TIO_MAX_STORED_BYTES`（64 MiB）、`TIO_MAX_INFLIGHT`（每会话 QoS 1/2 在途窗口与入站 QoS 2 pending 上限，20）、`TIO_RETRY_MS`（QoS 1/2 重传间隔毫秒，20000）、`TIO_MAX_QUEUED_BYTES`（离线会话 FIFO 队列逻辑字节上限，1 MiB）、`TIO_SESSION_EXPIRY_MS`（离线会话过期毫秒，86400000 = 24h）、`TIO_MAX_OFFLINE_SESSIONS`（离线 clean=0 会话数上限，含空会话，10000）


## 背压、每轮预算与 retained 分批（P1f）

- **高/低水位背压**：每会话待发输出 `pending = outbox_len + inflight_out`；高水位 `outbox_high = max_outbox - max_outbox/4`（约 3/4），低水位 `outbox_low = max_outbox/2`。`pending >= high` 时内核暂停处理该连接 inbox 中后续报文、不再渲染响应，`should_read(handle)` 返回 false；运行时把 poll 兴趣改为仅 Writable（不再读该 socket，客户端数据留 TCP 缓冲，不丢不关）；`wrote` 排空到 `pending <= low` 后内核解除暂停，运行时恢复 Readable。自身请求回复在 high 处停下（约 1/4 余量，小回复不会越过 `max_outbox`），retained 补发逐帧检查保证补发积压不越过 `max_outbox`；实时路由 PUBLISH 与定时重传仍沿用旧 `max_outbox`/`max_stored` 超限标记 closing 的规则（不变）；单帧本身超过 `max_outbox` 仍按旧规则无法投递/关闭。
- **每连接每轮预算与 pump**：运行时每轮 poll 后每连接最多读 64 KiB（`read_allowance`：每次 socket read 最多 4 KiB，按 poll 轮计数，见 `server.blood`）；若该连接 inbox 已有可推进工作则本轮不继续读 socket，避免小包洪泛撑大 inbox。内核 `receive` 与 `service(now)` 对每会话每次调用最多处理 64 个完整报文（`WORK_PACKETS`），超出留在 inbox；查询 `has_work` / `has_work_for` 判断是否有可立即推进的缓冲报文或 retained 补发；运行时据此用 0 超时 poll 下一轮并调用 `service(now)` 继续分片。`service` 每次对每个会话推进至多一个 64 报文 chunk 加一个 retained 批次，多会话积压跨轮交替推进（公平，不会一次吞完一个会话）；`deadline()`/`tick(now)` 定时器仍照常生效。
- **retained 分批补发**：SUBSCRIBE 成功后在 SUBACK 之后先同步入队第一批；每会话保存待补发任务（按 accepted filter 顺序，每 filter 内按 retained 存储 seq 顺序，快照为 message slab 引用）。每批最多 `REPLAY_BATCH = 32` 条，并在以下任一情况暂停：outbox pending ≥ high；下一帧加入会超过 `max_outbox`；QoS 1/2 需进入等待队列且 `waiting_bytes + 逻辑字节 > max_outbox`。后续由内核 `service(now)` 在客户端读到低水位、窗口空出或 PUBACK/PUBCOMP 晋升等待队列后继续下一批，直到全部完成。QoS 0/1/2 retained 都走现有 emit/记账/窗口/等待队列路径（`min(存 QoS, 授予 QoS)`、retain=1、QoS1/2 逻辑字节计入 `stored_bytes`、补发豁免 `max_stored_bytes` 拒绝、QoS1/2 等待逻辑字节仍以 `max_outbox` 为界）。补发积压不再因 `max_outbox` 把会话标记 closing，而是暂停等待排空（客户端不读时 outbox 停在 high 附近且 ≤ `max_outbox`，不丢消息不断开）。取消订阅、会话关闭、持久会话断线/过期/淘汰/顶替都会清空待补发任务并释放其消息引用（记账不泄漏）；快照按 accepted filter 各存一份匹配 retained 副本，重叠多过滤器大量 retained 时内存按匹配数放大（已知限制）。
- **与旧行为差异**：SUBSCRIBE 遇到超过 `max_outbox` 的大量 retained 以前会在入队超限时 closing，现在按批次节流直到全部送完；自身请求（如 PINGREQ 洪泛）以前会持续处理直至 outbox 超限断开，现在达到 high 暂停读、排空到 low 恢复，同一连接全部应答。但 `max_outbox` 上限值本身与实时路由/重传超限关闭语义保留。

## 持久化与崩溃恢复（P3）

- **开关**：`TIO_DATA_DIR=<dir>` 非空开启持久化（目录不存在则创建）；未设置/为空是原纯内存模式。数据目录含追加写 `journal` 与 `snapshot`。目录不可创建/不可读、`snapshot` 损坏或状态记录解码失败时启动失败并打印 `tio: persistence: ...`、退出码 1，不会静默空启动
- **持久状态**：retained（topic/payload/存 QoS）、clean=0 会话（client_id、订阅与授予 QoS、QoS 1/2 出站 inflight 的 pid/状态/消息、等待队列、离线队列、入站 QoS 2 pending、`next_pid`）、离线会话的墙上时钟 `offline_since`（停机时间计入 `TIO_SESSION_EXPIRY_MS` 过期）
- **先落盘再确认（write-ahead）**：每轮 event loop（poll 事件 → `receive/service/tick`）结束时导出持久状态；若与上次已落盘内容不同，追加一帧到 `journal` 并 fsync（`SyncMode.Stable`，macOS 为 `F_FULLFSYNC`），成功后才把本轮 outbox 写给客户端。因此 PUBACK/PUBREC/PUBCOMP/PUBREL、CONNACK/SUBACK/UNSUBACK 以及转发给持久订阅者的 PUBLISH 都在对应状态 fsync 后离站；一轮内多个会话/报文合并为一次 fsync（组提交）。空闲轮只比较状态不写盘
- **帧格式与校验**：20 字节头（magic：journal `TIOJ` / snapshot `TIOS`、u64 LE 长度、FNV-1a64 校验和）+ payload；快照状态 v1。启动时读 `snapshot`（若有）+ 顺序重放 `journal` 取最后一个有效状态帧
- **撕裂尾与压缩**：journal 尾部不完整/魔数错/校验失败的帧（及之后所有字节）视为损坏尾部：忽略并截断到最后一个有效帧末尾，截断后新写入的记录可继续被下次恢复读取。`journal` 达到 `COMPACT_JOURNAL_BYTES = 1 MiB` 时在 flush 之后、写 socket 之前原子写 `snapshot`（临时文件 + fsync + rename + 目录 fsync）并截断 `journal`、fsync；启动恢复后若 journal 已 ≥1 MiB 也立即压缩一次。`snapshot` 损坏启动失败
- **优雅退出**：SIGTERM（持久化模式）停止接受新连接/处理循环 → flush → 写 `snapshot`（压缩）→ 清空 `journal` → 关闭并以退出码 0 结束
- **恢复后行为**：clean=0 会话重连 `session_present=1`；inflight 以 `DUP=1` 同 pid 重传，QoS 2 AwaitPubcomp 只重发 PUBREL；等待队列在 PUBACK 后晋升；离线队列 FIFO（`DUP=0`）；入站 QoS 2 pending 等 PUBREL 完成且只投递一次；retained 存 QoS 保留；恢复时按当前 `TIO_MAX_*` 限制确定性丢弃超出部分（已恢复 inflight 即使超 `max_inflight` 也保留重传但阻塞新晋升）
- **限制**：每轮写完整状态帧而非增量（写放大/序列化开销随状态大小增长，高频大状态写会明显变慢）；在线压缩会写全量快照，状态越大停顿越明显，压缩瞬间 journal 峰值约为阈值 + 一个状态帧；单次启动读取上限 256 MiB（合法单状态帧超过则启动失败）；崩溃时仍在线的 clean=0 会话恢复后的离线时间从重启时刻起算（不记录崩溃前最后活动时间）；遗嘱与未发出 outbox 不持久化；QoS 1 仍至少一次，重启重传可能产生重复；数据文件权限依赖进程 umask（未强制 0600）

## 扩展验证与加固（P7）

- **模型检查/不变量**（`model_tests.blood`，纯内核单测）：独立重算记账、消息引用计数/slab/空闲表、会话/订阅 trie/retained trie、定时器堆、工作队列/dirty、outbox/背压、QoS1/2/retained/will/持久会话/持久化往返不变量；2 组小上限 depth=5 穷举（3876 状态）+ 6 组 220 步确定性随机游走 + 定向协议测试；植入 7 类故障全部被杀死
- **随机差分 fuzz**（`tests/diff/diff_fuzz.py` / `scripts/verify-difffuzz.sh`，对照 Mosquitto 2.1.2）：flow（多客户端随机 subscribe/unsubscribe/publish QoS0/1/2/retain/will/ack/断线）、mutate（合法帧变异/截断/扩展）、connect（随机 flags/keepalive/client id/多余字节）；逐步骤原始字节与 EOF 对比；仅归一化非规范顺序（control 与 PUBLISH 交错、重叠订阅同消息副本顺序）；已登记 1 类校验顺序差异（空 client id+clean=0 且畸形 CONNECT：Mosquitto 先回 0x02，tio 严格关闭）
- **早拒绝畸形固定头（对齐 Mosquitto）**：未 CONNECT 时首字节非 CONNECT 立即关闭；CONNECT 后 type 0 立即关闭；PUBACK/PUBREC/PUBREL/PUBCOMP/UNSUBACK 的剩余长度 !=2、PINGREQ/PINGRESP/DISCONNECT !=0 在 varint 完成即关闭（不等 body）；正确长度但 body 未到齐仍等待；早关闭仍触发遗嘱
- **半开握手超时**：`TIO_CONNECT_TIMEOUT_MS` / 配置键 `connect_timeout_ms`（正整数，默认 10000）：accept 后未完成 CONNECT（含部分 CONNECT 头）超过该时间强制关闭并释放会话槽位/FD；已连接连接（含 keepalive=0）不受影响
- **metrics HTTP 空闲超时**：`TIO_METRICS_TIMEOUT_MS` / 配置键 `metrics_timeout_ms`（正整数，默认 5000）：慢/残缺请求超过该时间关闭并回收 FD，不阻塞 MQTT/其他 scrape
- **认证哈希隔离**：每轮 event loop 最多执行 1 次 PBKDF2 校验，其余 CONNECT 留在 inbox/工作队列后续轮公平处理（不丢连接）；20 个并发 600k 迭代错误登录期间健康连接 PING 延迟有界（实测 < 500ms 门禁），所有失败登录最终被拒。限制：高迭代 PBKDF2 仍为同步计算，持续认证洪泛会限制认证吞吐（约每轮 1 次），合法登录突发会排队
- **持久化故障注入**（`tests/faults/fs_faults.py` + `fault_shim.c` / `scripts/verify-faults.sh`，Linux Docker + LD_PRELOAD）：journal write EIO、fsync ENOSPC 时不发 PUBACK、非零退出、重启健康；SIGTERM snapshot rename ENOSPC 时退出非零、journal 不截断、已确认 retained/持久会话恢复完整
- **持久化崩溃 soak**（`tests/soak/persistent_soak.py` / `scripts/verify-soak-persistent.sh`）：3 个 QoS1 发布者 + 1 个持久订阅者 + 多次 SIGKILL/重启；每个收到 PUBACK 的消息最终至少送达一次（允许重复）

## 可观测性：结构化日志与 Prometheus 指标（P5b）

- **结构化日志**（stderr，logfmt）：`ts=<unix_ms> level=<debug|info|warn|error> event=<name> key=value ...`
  - 事件：`listen`（`addr`）、`connect`（`client_id username clean session_present`）、`disconnect`（`client_id reason=clean|eof|keepalive|takeover|error|closing_timeout`）、`auth_fail`（warn：`username reason=bad_credentials|anonymous_denied`）、`acl_deny`（warn：`action=publish|subscribe|will user topic`）
  - 不记录密码/CONNECT 凭据字节；内核产出纯事件队列（上限 65536，满则丢弃新事件），运行时每轮 drain 输出
  - `TIO_LOG_LEVEL=debug|info|warn|error`（默认 `info`；非法值启动失败）；warn 仅输出 warn/error，error 仅 error
- **Prometheus 指标端点**：`TIO_METRICS_LISTEN=<ip:port>`（未设置/空关闭；非法/端口占用启动失败；与 MQTT 共用同一非阻塞 poll 循环，独立监听 socket）
  - `GET /metrics` → `200 text/plain; version=0.0.4`（`Content-Length`、`Connection: close`），其它路径 `404`；请求可任意分片到达（缓冲上限 8KiB），慢 HTTP 请求不阻塞 MQTT 或其他 scrape
  - 指标：`tio_uptime_seconds`、`tio_connections_total`（成功 CONNECT 回 0x00 次数，含 resume）、`tio_connections_connected`（在线连接，含已 accept 未 CONNECT 的 TCP）、`tio_sessions_offline`、`tio_subscriptions`、`tio_retained_messages`、`tio_retained_bytes`、`tio_stored_bytes`、`tio_messages_received_total`（ACL 后接受的入站 PUBLISH）、`tio_messages_sent_total`（入队投递的出站 PUBLISH，每匹配订阅一次，含 retained/遗嘱/离线）、`tio_bytes_received_total`、`tio_bytes_sent_total`（MQTT socket 字节，不含 HTTP）
  - 计数器不持久化（重启归零）；gauge 来自内核实时状态（持久化重启后随恢复状态计算）
- **限制**：日志字段无引号/转义（含空格或换行的 client_id/topic 会破坏 logfmt 解析）；metrics 端点无鉴权（应绑内网/本机）；HTTP 连接无读写超时（依赖对端关闭，慢连接可能占 FD）；无延迟直方图；计数器重启归零

## 规模与稳定性（P6）

- **运行时**：`Server` 维护 handle→sock 索引（`std.Map`）与 dirty handle 队列；内核在 outbox/状态变化、关闭、顶替、移除时通知 dirty handle，`sweep_round` 只处理脏连接，不再每轮遍历全部连接；poll 兴趣仅在变化时 modify；接收缓冲复用；closing 连接单独集合跟踪与到期关闭；poll 超时取内核 deadline、closing deadline 与 100ms 信号上限最小值
- **内核**：活跃工作队列（带 generation 防槽位复用误处理）按 FIFO 公平推进，`service` 只处理有积压的会话（仍每会话每次最多 64 报文 + 1 批 retained）；`has_work()` 只查队列；keepalive 定时器每会话最多一个堆项（活动只刷新 `last_packet_at`，堆顶惰性重排到新 due；堆超过 `4×(live+offline)+64` 时重建清除陈旧项），不再随报文数增长
- **实测**（本机 macOS arm64 loopback，复现见 `docs/perf-baseline.md` / `tests/soak/scale_soak.py`）：1000 顺序连接 ~0.1s；10000 顺序连接 **0.88s（~11.4k conn/s）**；10k 订阅 + 100k 条 QoS0 扇出投递 ~2.0s（~50k msg/s）；60s soak（40 线程 QoS1 自投递 + 重连 + retained churn）489k ops、RSS 稳定（+0.1MB）、FD 回基线
- **限制**：单线程事件循环（尚未做多线程 recv/send；10k 连接/50k 扇出在单线程下达标）；未做 24h 长稳与公网有损环境压测；极端单轮扇出到大量会话时工作队列/dirty 表会持有与活跃会话数线性大小的临时条目

## 配置、监听与僵死连接（P5a）

- **配置文件**：`TIO_CONFIG=<path>`（非空）读取 `key = value`；整行 `#` 注释、空行忽略，key/value 两侧空白忽略；重复键、未知键、无 `=`、空 key/value、非法值、文件缺失/不可读/非 UTF-8 → 启动失败（打印 `tio: ...`，退出码 1，监听前失败）。空/未设置 `TIO_CONFIG` 用内置默认
  - 键：`listen`、`data_dir`、`users_file`、`acl_file`、`allow_anonymous`（0/1）、`closing_timeout_ms`（默认 5000）、`connect_timeout_ms`（默认 10000）、`metrics_timeout_ms`（默认 5000）、`max_packet`、`max_outbox`、`max_inbox`、`max_sessions`、`max_subscriptions`、`max_retained`、`max_retained_bytes`、`max_stored_bytes`、`max_inflight`、`retry_ms`、`max_queued_bytes`、`session_expiry_ms`、`max_offline_sessions`
  - `listen = <ipv4>:<port>`（如 `127.0.0.1:1883`、`0.0.0.0:1883`）或 `[<ipv6>]:<port>`（如 `[::1]:1883`）；端口 1–65535；非法/端口 0/主机名 → 启动失败
- **优先级**：环境变量 > 配置文件 > 默认；空环境变量视为未设置（不覆盖配置）。`TIO_LISTEN` 覆盖完整监听地址；`PORT` 仅覆盖最终监听地址的端口部分；`TIO_DATA_DIR`/`TIO_USERS_FILE`/`TIO_ACL_FILE`/`TIO_ALLOW_ANONYMOUS`/`TIO_CLOSING_TIMEOUT_MS`/`TIO_CONNECT_TIMEOUT_MS`/`TIO_METRICS_TIMEOUT_MS` 与既有 `TIO_MAX_*`/`TIO_RETRY_MS`/`TIO_SESSION_EXPIRY_MS` 覆盖对应配置键（非法值启动失败，`TIO_MAX_*` 仍打印 `tio: invalid <NAME>: <value>`）。无配置时默认监听 `127.0.0.1:$PORT`（默认 1883）
- **closing 超时**：被内核标记 closing（outbox 溢出）的连接从运行时首次观察到起计时；超过 `closing_timeout_ms`（env `TIO_CLOSING_TIMEOUT_MS`）仍未写完（对端不读导致发送缓冲满）→ 强制关闭 socket、移除 poll、释放会话槽位与 FD，不等对端。poll 超时取内核 deadline、最早 closing 到期时间与 100ms 信号检查上限的最小值；正常在超时前排空完仍按原逻辑关闭
- **SIGTERM 优雅退出**：内存模式与持久化模式都安装 SIGTERM watcher；收到后停止循环、关闭监听/poller/连接并以退出码 0 结束（持久化模式额外 flush + snapshot + 清空 journal）；不再打印误导性 I/O 错误；I/O 错误仍退出 1
- **限制**：配置/用户/ACL 文件仅启动时读取，无热加载；`listen` 仅接受 IP 字面量（不接受主机名/DNS）；配置文件读取上限 1 MiB

## 认证与 ACL（P4）

- **用户文件**（`TIO_USERS_FILE=<path>`；未设置/为空不启用认证，保持匿名开放）：每行 `username:$pbkdf2-sha256$<iterations>$<salt_hex>$<hash_hex>`；`#` 整行注释与空行忽略；用户名非空且不可重复；`iterations` 1–5,000,000；salt 非空偶数长度十六进制；hash 64 个十六进制字符（32 字节 PBKDF2-HMAC-SHA256）；文件缺失/不可读/任意行非法 → 启动失败（打印 `tio: ...`，退出码 1，监听前失败）。CONNECT 的 password 按原始二进制字节参与校验（不要求 UTF-8），比较为常量时间（`std.crypto.ct_eq`）
- **认证行为**：启用用户文件时 CONNECT 必须带 username+password 且通过校验，否则回 CONNACK `0x04`（用户/密码错误）或 `0x05`（未授权）后断开；认证在会话顶替/恢复之前判定，失败不影响同 ClientId 的现有连接、订阅或持久会话；`TIO_ALLOW_ANONYMOUS=1` 允许无凭据客户端作为匿名用户（受 ACL 约束），默认 `0` 拒绝，其他值启动失败；不启用用户文件时忽略 CONNECT 凭据（既有行为）。不实现 SCRAM 挑战；密码在 TCP 上明文传输，公网部署需前置 TLS 代理
- **ACL 文件**（`TIO_ACL_FILE=<path>`；未设置/为空不启用 ACL，全部允许）：
  - `user <name>`：设定后续规则归属；首个 `user` 之前的规则归属匿名用户 `""`
  - `topic [read|write|readwrite] <filter>`：默认 `readwrite`；filter 按 MQTT 主题过滤器校验；`#` 注释/空行忽略；未知指令、非法 filter、多余字段、空用户名、文件缺失 → 启动失败
  - 无任何规则的用户拒绝所有 publish/subscribe（不回退匿名规则；匿名规则只作用于匿名用户）
  - **publish**：主题必须匹配该用户任一 write 过滤器（MQTT `$` 首层规则）；被拒 PUBLISH（QoS 0/1/2、retained 更新/清除）不投递、不改 retained、不回任何 ACK，直接关闭该连接（对齐 MQTT-3.3.5-2）
  - **subscribe**：请求过滤器必须被该用户 read 过滤器集合**完全覆盖**（请求匹配的每个主题都被某个 read 过滤器匹配；按 MQTT 过滤器语义：允许 `sensors/#` 覆盖字面 `sensors`、`sensors/room/temp`、`sensors/+/temp` 等；允许 `bob/+` 不覆盖 `bob/#`、`bob/a/b`；支持多规则并集覆盖，算法用有限自动机/状态搜索，遵守 `$` 首层规则）；被拒过滤器在该 SUBSCRIBE 的 SUBACK 中单独返回 `0x80`，允许的同包其它过滤器正常授予，连接不断开；被拒过滤器不入订阅、不存过滤器、不重放 retained
  - **will**：CONNECT 时按本次认证用户的 will topic 做 write 检查，未授权回 CONNACK `0x05` 并关闭；授权后异常断线正常发布
- **会话归属**：clean=0 会话记录认证用户名（或匿名 `""`）；已有 clean=0 会话的 owner 与本次认证用户不同时，clean=0/clean=1 的 CONNECT 都回 CONNACK `0x05` 并关闭，不顶替不修改原会话/原连接；同用户重连正常 `session_present=1`；owner 编入持久化状态（STATE_VERSION=2）跨重启生效
- **限制**：PBKDF2-HMAC 对末尾 `0x00` 填充不可区分，实现直接拒绝以 `0x00` 结尾的候选密码（`shortcut:` 见 `auth.blood`）；PBKDF2 在事件循环内同步计算（建议配置足够高迭代如 ≥600000，但高迭代会阻塞其他连接认证/收发）；用户/ACL 文件仅启动时加载，改文件需重启；ACL 仅支持 `user`/`topic read|write|readwrite <filter>`，不支持 `%u` 替换、空格过滤器、pattern 或文件热加载；策略文件读取上限 1 MiB；owner 字符串不计入 `stored_bytes`

## 已知限制（MVP 不做）

- 只支持 MQTT 3.1.1：协议版本/名称不对回 CONNACK `0x01` 后断开；不支持 MQTT 5.0 和 3.1（`MQIsdp`）；与 Mosquitto 的差分 allowlist 只剩这两条协议版本差异
- QoS 1 是至少一次语义（重传/重复 PUBACK 场景客户端需按 packet id 去重）；QoS 2 在握手完成后精确一次，但客户端在 PUBREC/PUBREL 之前重连仍可能收到 DUP 重传帧，需按 pid 和状态机处理
- 持久化仅覆盖上述 P3 状态，未做掉电级磁盘故障注入验证（只验证进程 SIGKILL/崩溃）；在线压缩为整份快照，无增量 WAL
- 规模验证仅单机 loopback 短时 soak（60s 门禁 + 10k 连接）；未做 24h 长稳与公网有损环境压测；单线程事件循环，未做多线程 recv/send
- 在线 QoS 1/2 等待队列未纳入 `max_outbox` 排队字节（只计入 `stored_bytes` 逻辑字节）；离线队列由 `max_queued_bytes` 和全局 `max_stored_bytes` 约束（溢出丢新消息）；retained 补发不受 `max_stored_bytes` 拒绝，其 QoS 1/2 等待队列额外以 `max_outbox` 为界（超界时暂停补发而不是 closing）；PUBREL 等控制帧按控制回包记账并受 `max_outbox` 约束
- 待补发 retained 任务按 accepted filter 快照匹配消息副本（message slab 引用），重叠过滤器大量匹配时内存按匹配份数放大；快照不额外计入 `stored_bytes`，释放随任务清理完成
- 内核每会话单次 `receive`/`service` 工作预算 64 报文、单批 retained 32 条、运行时每连接每轮读上限 64 KiB 为固定常量（未做环境变量）
- 无 TLS（TLS 由前置代理终止；认证/ACL 已实现但明文 TCP 传输密码）
- 工具链风险：Blood 处于 pre-alpha（无 1.0 前兼容承诺），其标准库密码学代码未审计（本项目认证使用 `std.crypto.pbkdf2`/`ct_eq`）；按 Blood 官方提示，密码学/生产关键部署前应自行评估或只在受控环境使用
- 无运行时配置热加载（配置/用户/ACL/limits 均启动时读取）
- 无 `$SYS` 统计主题、无共享订阅、无桥接
- 单连接单包上限 1 MiB（剩余长度），发件箱上限 1 MiB（慢客户端的自身请求/retained 补发在约 3/4 高水位暂停读并于 1/2 低水位恢复；实时路由/重传超出仍关闭）

## 内核数据结构与上限

内核是纯数据（`Broker.new(limits, seed)`；`seed` 是运行时注入的 16 字节 SipKey 种子，内核不取随机）：

- **会话 slab 与连接分离**：`Vec<Session>` 槽位 + 空闲链表；handle→槽位是哈希表，client id→槽位与订阅/retained trie 子边用 `std.SecureMap`（keyed SipHash）防碰撞，顶替查找不线性扫描；删除/顶替/过期/淘汰后槽位复用。连接句柄只映射当前活动连接；clean=0 会话断线后解绑 handle（`offline=true`、保留在槽位和 by_client 映射中），重连/顶替时把持久状态搬入新连接槽位并重写 trie 槽位，旧 handle 不再命中（运行时 sweep `!has(handle)` 关闭旧 fd）。`live_sessions` 只计活动连接，所有离线 clean=0 持久会话（含空会话）另计 `max_offline_sessions`。
- **订阅 trie**：按主题层级建树，字面层 / `+` / `#` 分开；每个叶子条目存 (会话槽位, 授予 QoS 0/1/2)；发布匹配只走可匹配分支，遵守首层 `$` 规则。同一会话重复订阅替换授予 QoS（仍重发 retained），重叠订阅按每个匹配订阅各发一份、各按自己的授予 QoS；退订删除订阅并回收空节点。会话内保留过滤器字符串与并行 granted QoS 列表用于 SUBACK/重放和记账。
- **retained trie + slab**：按主题层级索引 retained，槽位保存发布时 QoS（0/1/2）；订阅时只遍历匹配分支，按存储/更新顺序以 `min(存 QoS, 授予 QoS)` 补发（QoS 1/2 走完整出站确认流程）；替换、空 payload 清除会释放节点、槽位和记账并清 QoS。
- **消息 slab + 引用计数**：一次 PUBLISH 的 topic/payload 只存一份；每个排队投递帧、每个 inflight 逻辑条目、每个等待队列条目、每个入站 QoS 2 pending 条目各持有一个引用（fanout、重叠订阅、自订阅、retained 补发、QoS 1/2 重传帧、离线队列都走共享槽位并用引用计数），引用归零回收槽位。每会话 outbox 是 FIFO 帧队列（控制回包帧、QoS 0 PUBLISH 引用、QoS 1/2 PUBLISH(pid, dup, retain, qos) 引用），`take_out` 时才渲染成字节，控制回包在对应 PUBLISH 之前的顺序保持不变。断线时释放 outbox 帧引用并清零 outbox/inflight_out 控制帧记账。
- **QoS 1/2 出站状态机**：每会话 `inflight: Vec<Inflight>`（pid、msg 引用、retain、逻辑帧字节、到期时间、token、qos、state=AWAIT_ACK/AWAIT_PUBREC/AWAIT_PUBCOMP）与 `waiting: Vec<Waiting>`（FIFO，msg 引用、retain、逻辑字节、目标 qos）；`next_pid` 在 1..65535 循环分配并跳过所有在途 QoS 1/2 id。新 QoS 1/2 投递若有空窗口直接分配 pid 入 outbox（DUP=0）并登记 inflight（QoS 1 等 PUBACK，QoS 2 等 PUBREC，到期 `now + retry_ms`）；窗口满或已有等待项则入 waiting；离线会话只入 waiting（无定时器/帧，受 `max_queued_bytes`/`max_stored_bytes` 限制，超限丢新）。PUBACK 仅命中 QoS 1 AwaitAck，PUBREC 仅命中 QoS 2 AwaitPubrec（切换 AwaitPubcomp、发 PUBREL、重排定时器），PUBCOMP 仅命中 QoS 2 AwaitPubcomp：移除条目、释放引用、扣减逻辑字节、使对应定时器失效，再按 FIFO 晋升直到窗口满。未知 PUBREC 回 PUBREL 不改状态，未知 PUBCOMP 忽略。出站重传：QoS 1 与 QoS 2 AwaitPubrec 到期追加同 pid 的 PUBLISH DUP=1 帧并重排；QoS 2 AwaitPubcomp 到期只追加同 pid 的 PUBREL 控制帧并重排。会话关闭（clean=1）/顶替/过期/淘汰释放全部 inflight、等待条目、入站 pending 与引用计数；clean=0 断线保留这些状态并重排重传/过期定时器，重连按状态重发。
- **入站 QoS 2 pending**：每会话 `pending_in: Vec<PendingIn>`（pid、msg 引用、retain、逻辑字节）保存已回 PUBREC 但未收到 PUBREL 的消息；同 pid 重复 PUBLISH 只回 PUBREC，PUBREL 命中才回 PUBCOMP 并更新 retained/路由/自投递；每会话条数上限 `max_inflight`、字节计入 `max_stored_bytes`，超限标记发布者 closing 且不记录；clean=0 跨断线保留，移除/过期/淘汰时释放记账与消息引用。
- **定时器堆**：二叉最小堆合并五类条目（due、slot、kind、pid、token）：keepalive、QoS 1 重传、QoS 2 PUBLISH 重传、QoS 2 PUBREL 重传与离线会话过期。keepalive 活动刷新插入新版本项；QoS 1/QoS 2 PUBLISH 到期追加同 pid DUP=1 PUBLISH 帧并重排为 `now + retry_ms`（新 token），QoS 2 PUBREL 到期追加同 pid PUBREL 控制帧并重排；离线过期条目到期彻底移除会话。旧项按（槽位存活、连接/离线状态、会话/条目 token、状态与 due 匹配）惰性丢弃，槽位或 handle 复用不会让陈旧项误判有效；`deadline()`/`tick(now)` 覆盖五类，`deadline` 反映最早到期。
- **内存记账**：`stored_bytes(b) = Σ client_id.len() + Σ 订阅过滤器 len + Σ retained(topic.len()+payload.len) + Σ 控制/QoS 0 的 outbox 排队帧编码字节 + Σ 控制/QoS 0 的 inflight_out + Σ QoS 1/2 未确认逻辑字节 + Σ 入站 QoS 2 pending 逻辑字节`。QoS 1/2 出站逻辑字节 = 完整 PUBLISH 帧长（含 packet id），从入队（等待、离线队列或直接 inflight）起计入一次，直到 PUBACK/PUBCOMP 或会话移除；入站 QoS 2 pending 按完整 PUBLISH 帧长从 PUBLISH 记录时计入一次，直到 PUBREL 完成或会话移除；离线断线清掉控制/QoS 0 outbox 时扣减相应字节，保留的 inflight/waiting/pending 逻辑字节继续计入；过期/淘汰/替换/移除后归零。QoS 1/2 渲染帧在 outbox/inflight_out 中只计入 `outbox_len`/`inflight_out` 用于 `max_outbox`，不在 `stored_bytes` 重复计入，`take_out`/`wrote` 也不扣其逻辑字节；PUBREL、PUBREC、PUBCOMP 等控制回包按控制帧字节计入 `stored_bytes` 直到 `wrote` 扣减，只受 `max_outbox` 约束、不受 `max_stored_bytes` 拒绝（`wrote` 对混合缓冲优先扣控制/QoS 0 部分；部分写时最多只会延迟扣控制字节，绝不会多扣）。inbox 不计入 `stored_bytes`，仍由 `max_inbox` 限制。
- **背压、预算与 retained 待补发**：每会话 `backpressured` 标记高/低水位滞回；`should_read` 供运行时暂停/恢复读；`receive`/`service` 每会话每次最多 64 个完整报文（余留 inbox），`service(now)` 逐会话推进一轮并以 `has_work`/`has_work_for` 通知运行时 0 超时 poll；`replay: Vec<ReplayTask>` 保存按 accepted filter 顺序与 retained seq 顺序的快照消息引用（pos 记录进度），每批最多 32 条并在 outbox high / `max_outbox` / QoS1/2 等待界处暂停，完成、取消订阅、断线、关闭、过期、淘汰、顶替时释放剩余引用。
- **上限行为**：活动连接达到 `max_sessions` 时 `open` 返回 false（运行时直接关闭新连接，不回 CONNACK），离线持久会话不占连接名额；SUBSCRIBE 逐条处理，已有 filter 仍回授予 QoS 并重放 retained，新 filter 超 `max_subscriptions` 或加入后 `stored_bytes > max_stored_bytes` 回 0x80 且不存不重放；retained 新主题受 `max_retained`/`max_retained_bytes`/`max_stored_bytes` 限制，替换受总 retained 字节和 `max_stored_bytes` 增量限制，不满足保留原值，空 payload 清除永远允许并释放记账；实时路由 PUBLISH（含 QoS 1/2 及其等待队列项）到在线会话若加入后 `stored_bytes > max_stored_bytes` 则标记该接收会话 closing 且不追加/不入队；到离线会话则按 `max_queued_bytes`/`max_stored_bytes` 丢弃新消息而不关会话；入站 QoS 2 pending 超 `max_inflight` 条数或加入后 `stored_bytes > max_stored_bytes` 时标记发布者 closing 且不记录、不回 PUBREC；QoS 1/2 首帧/重传帧/重连重发/晋升帧与其它帧一样计入 `outbox_len + inflight_out`，超 `max_outbox` 标记 closing（flush 后关闭，仍继续追加触发超限的那一帧）；SUBACK、retained 补发与控制回包（含 PUBREL 重传）只受 `max_outbox` 约束，不受 `max_stored_bytes` 拒绝（仍计入 `stored_bytes`，可能短暂超出，客户端读走后由 `wrote` 递减；retained 补发 QoS 1/2 的等待队列额外以 `max_outbox` 为界并改为暂停）；自身请求处理在 outbox high 处暂停并暂停读，客户端排空到 low 后经 `service` 继续；实时路由/重传超 `max_outbox` 仍标记 closing，closing 会话不再追加。

## 文件

| 文件 | 内容 |
|---|---|
| `packet.blood` | 固定头/剩余长度 varint、客户端报文解析（含 PUBREC/PUBREL/PUBCOMP）、服务端回包编码（QoS 0/1/2 PUBLISH、PUBACK/PUBREC/PUBREL/PUBCOMP）（纯函数） |
| `topic.blood` | 主题/过滤器校验与通配符匹配（纯函数） |
| `broker.blood` | 纯内核：`open/receive/closed/tick/deadline/take_out/wrote` + `should_read/has_work/has_work_for/service`、`outbox_high/outbox_low`、`stored_bytes`；会话 slab（连接与持久会话分离）、SecureMap、订阅/retained trie（含授予 QoS/retained QoS 0/1/2）、消息 slab 引用计数、QoS 1/2 inflight 状态机与等待队列、入站 QoS 2 pending、离线队列与过期/淘汰、retained 分批待补发任务、合并 keepalive+QoS1/QoS2-PUBLISH/QoS2-PUBREL 重传+session-expiry 定时器堆、上限与记账；持久状态导出/恢复（`export_state`/`decode_state`）与帧编解码/校验/撕裂尾扫描 |
| `persist.blood` | 持久化运行时：数据目录、journal/snapshot 文件读写与 fsync、尾部截断、原子压缩、1 MiB 在线压缩阈值 |
| `auth.blood` | 纯策略：users/ACL 文件解析与校验、PBKDF2-HMAC-SHA256 口令校验（常量时间比较）、publish/subscribe 判定、过滤器覆盖算法（含单元测试） |
| `config.blood` | 纯配置解析与优先级合并（`TIO_CONFIG` 文件 + 环境变量覆盖）、listen 地址解析；`main.blood` 加载并校验后交给运行时 |
| `server.blood` | 运行时：非阻塞 TCP + poll、收发、每连接每轮 64 KiB 读预算、高水位暂停/低水位恢复 poll 兴趣、0 超时 pump 驱动内核 `service`、定时器唤醒；持久化模式（SIGTERM 优雅退出、先落盘再写 socket、在线压缩） |
| `core_tests.blood` | 确定性随机回放与随机字节不变量测试（同 seed 同输入逐字节一致） |
| `main.blood` | `PORT` 与 `TIO_MAX_*` / `TIO_RETRY_MS` / `TIO_SESSION_EXPIRY_MS` 环境变量解析、Limits 构造与入口 |
| `scripts/e2e.sh` | 用 `mosquitto_pub`/`mosquitto_sub` + 原始 socket 的端到端验收 |
| `scripts/check-core.sh` | 内核纯性检查 |
| `tests/diff/diff_broker.py` | 对照 Mosquitto 2.1.2 的原始字节差分测试（含差异校验器，allowlist 仅剩协议版本 2 条） |
| `tests/fuzz/fuzz_broker.py` | 种子语料 + 变异新连接轰炸，健康检查与 RSS 上限断言 |
| `scripts/verify-core.sh` | `check-core` + `blood check` + `blood test` + `blood lint` |
| `scripts/verify-m1.sh` | M1 门禁：verify-core + build + e2e + diff + fuzz |
| `scripts/verify-p1b.sh` | P1b 门禁：verify-m1 + `tests/limits/limits_broker.py` |
| `scripts/verify-p1c.sh` | P1c 门禁：verify-p1b + `tests/qos1/qos1_broker.py` |
| `scripts/verify-p1d.sh` | P1d 门禁：verify-p1c + `tests/sessions/sessions_broker.py` |
| `scripts/verify-p1e.sh` | P1e 门禁：verify-p1d + `tests/qos2/qos2_broker.py` |
| `scripts/verify-p1f.sh` | P1f 门禁：verify-p1e + `tests/fairness/fairness_broker.py` |
| `tests/limits/limits_broker.py` | P1b 上限与内存记账黑盒验收入口 |
| `tests/qos1/qos1_broker.py` | P1c QoS 1（出站/授予/窗口/重传/PUBACK/retained/will QoS）黑盒验收入口 |
| `tests/sessions/sessions_broker.py` | P1d 持久会话（session_present/离线队列/过期/淘汰/顶替）黑盒验收入口 |
| `tests/qos2/qos2_broker.py` | P1e QoS 2（入站去重/出站握手/重传/retained/will QoS2/持久重连/异常 ack 与非法 flags）黑盒验收入口 |
| `tests/fairness/fairness_broker.py` | P1f 公平/背压/分批（ping 洪泛、retained 分批补发、洪泛不饿死其他客户端）黑盒验收入口（只读验收） |
| `tests/conformance/` | 净室 MQTT 3.1.1 一致性套件（107 测试覆盖 120 条款，`statements.json` 全量 141 条款）+ Mosquitto 校准 `deviations.json` + `mutants.py` |
| `tests/upstream/run_paho_testing.py` | 外部基线：Eclipse paho.mqtt.testing `client_test.py`（固定 commit，默认无 ACL 模式 9 过 + 1 预期失败 `test_subscribe_failure`；ACL 能力见 P4） |
| `tests/clients/hetero_clients.py` | 异构客户端矩阵：mosquitto CLI、MQTTX CLI（`-V 3.1.1`）、paho-mqtt 2.2.0（uv venv） |
| `tests/chaos/chaos_broker.py` | Toxiproxy 混沌：1 字节切片（raw/e2e）、低速慢消费者、QoS1 PUBACK 前 `reset_peer` |
| `tests/leak/leak_check.py` | 资源泄漏门禁：多轮客户端后 FD 回基线、RSS 有界、broker 健康 |
| `tests/bench/smoke_bench.py` | 连接/QoS1 吞吐/RSS 摸底（结果见 `docs/perf-baseline.md`） |
| `tests/linux/verify-linux-docker.sh` | Docker 内 Linux 实机验证（build + 全部单测 + e2e） |
| `tests/persistence/persistence_broker.py` | P3 持久化黑盒验收（9 项：重启恢复、kill -9 各类状态零丢失、尾垃圾截断、损坏快照拒绝、跨重启过期、SIGTERM 压缩、在线压缩等） |
| `scripts/verify-persistence.sh` | P3 持久化门禁 |
| `tests/auth/auth_acl_broker.py` | P4 认证/ACL 黑盒验收（8 项：认证拒绝/成功与二进制密码、失败认证不扰动现有连接、匿名开关/非法 env、订阅覆盖矩阵+混合 SUBACK、publish 拒绝关闭与用户隔离、遗嘱/retained ACL、非法文件启动失败、会话归属跨持久化重启） |
| `scripts/verify-auth.sh` | P4 认证/ACL 门禁 |
| `model_tests.blood` | P7 纯内核模型检查/不变量测试（9 项：深度 5 穷举、随机游走、协议/记账/持久化定向模型、不变量自检） |
| `tests/diff/diff_fuzz.py` | P7 随机差分 fuzz（flow/mutate/connect 对照 Mosquitto 2.1.2，可 --repro） |
| `tests/hardening/hardening_broker.py` | P7 健壮性黑盒验收（早拒绝畸形固定头、connect 半开超时、metrics HTTP 空闲超时、认证洪泛不饿死 MQTT） |
| `tests/faults/fs_faults.py` + `fault_shim.c` | P7 持久化故障注入（LD_PRELOAD：journal write/fsync EIO/ENOSPC、snapshot rename ENOSPC） |
| `tests/soak/persistent_soak.py` | P7 持久化崩溃 soak（并发 QoS1 发布者 + 持久订阅者 + 反复 SIGKILL/重启，已确认消息最终送达） |
| `scripts/verify-difffuzz.sh` / `verify-hardening.sh` / `verify-faults.sh` / `verify-soak-persistent.sh` | P7 对应门禁脚本（faults 在 Linux 直接跑、macOS 走 Docker） |
| `tests/obs/obs_broker.py` | P5b 可观测性黑盒验收（3 项：结构化日志 connect/disconnect 原因含 keepalive；auth/ACL 事件与日志级别过滤、无密码泄漏；Prometheus 指标增量/HTTP 404/慢 HTTP 不阻塞/非法与占用地址启动失败） |
| `scripts/verify-obs.sh` | P5b 日志与指标门禁 |
| `tests/soak/scale_soak.py` | P6 规模/长稳验收：N 并发连接、订阅+QoS0 扇出、clean+FD 清理、混合重连/retained soak 与 RSS/FD 界限 |
| `scripts/verify-scale.sh` | P6 规模/soak 门禁（默认 smoke：1000 连接 + 10 扇出 + 30s soak；10k 全量见 `docs/perf-baseline.md`） |
| `tests/ops/ops_broker.py` | P5a 运维黑盒验收（4 项：配置 listen/limits + 环境变量覆盖、0.0.0.0 监听与非法配置/坏 TIO_LISTEN/占用端口启动失败、closing 超时释放僵死连接槽位、内存模式 SIGTERM 退出 0） |
| `scripts/verify-ops.sh` | P5a 配置/监听/closing 超时/SIGTERM 门禁 |
| `scripts/verify-conformance.sh` | 净室一致性套件 + Mosquitto 校准 |
| `scripts/mutant-check.sh` | 8 个植入故障变异体必须被对应测试杀死 |
| `scripts/verify-clients.sh` / `verify-chaos.sh` / `verify-leak.sh` / `verify-upstream.sh` / `bench.sh` | 对应 P2 验收与摸底脚本 |
| `scripts/verify-all.sh` | 全量验证总入口：verify-p1f + persistence + auth + ops + obs + hardening + difffuzz + soak-persistent + scale smoke + conformance + mutants + clients + chaos + leak + upstream |
| `docs/verification.md` / `docs/perf-baseline.md` | P2 验证结果总览与性能摸底基线 |

## 测试

- `blood test`：136 个单测，覆盖 varint 边界与分包、各报文解析（含 PUBREC/PUBREL/PUBCOMP 校验与编码、PUBLISH QoS 2）、UTF-8/控制字符校验、主题匹配表（取自 Mosquitto `03-pattern-matching.py`）、QoS 1 入站、PUBACK、retained、will、keepalive 1.5× 定时器、顶替、重叠/多订阅、拆包、包/收件箱/发件箱上限、确定性随机回放、随机字节不变量，P1b 的 trie 匹配/回收/`$` 规则、retained trie 补发、SecureMap 顶替、slab 复用、消息共享/引用释放/控制帧顺序、定时器堆陈旧项、`stored_bytes` 精确记账与各项上限边界，P1c 的 SUBACK 授予/重复订阅替换/混合重叠订阅各自 QoS、QoS 1 帧字节与 pid 分配跳过/回绕/复用、在途窗口 FIFO 晋升、PUBACK 释放与未知/重复 PUBACK 忽略、DUP=1 重传/到期重排/停传/陈旧定时器、keepalive+多路重传混合堆、retained QoS 补发、will QoS、QoS 1 未确认记账（入队→take_out→wrote→PUBACK/关闭归零）、等待队列/outbox/stored 上限与 retained 补发豁免，P1d 的 clean=0 断线保留与重连 `session_present`、clean=1 丢弃/顶替、离线 QoS 1 FIFO/QoS 0 丢弃/重叠订阅、离线 `max_queued_bytes` 与全局 `max_stored_bytes` 丢新、重连 inflight DUP=1 同 pid 顺序与定时器重排+窗口晋升、过期定时器与在线不计时/过期 CONNECT 处理、最旧离线确定性淘汰与状态释放、clean=0/clean=1 顶替恢复与丢弃、旧句柄清理不误删新会话、遗嘱触发后保留离线会话、混合定时器与槽位/handle 复用陈旧项、离线会话不占 `max_sessions` 连接名额、记账精确归零，以及 P1e 的 SUBACK 授 2、入站 QoS 2 PUBREC 去重/PUBREL 路由/retained 存储时机/重复与未知 PUBREL、出站 QoS 2 完整握手与状态迁移、PUBLISH DUP 与 PUBREL 两种重传及 PUBCOMP 后停止、未知 PUBREC→PUBREL 与未知 PUBCOMP 忽略、PRE-CONNECT ack 断开、QoS 1/QoS 2 混合窗口 FIFO 与 pid 唯一、持久会话重连两种状态恢复与入站 pending 跨重连/clean=1/过期释放、QoS 2 各步精确记账与归零、retained/will QoS 2 与 min 投递、五类定时器混合堆与陈旧项失效、入站 pending 上限/stored 上限/实时路由超限关闭接收方/离线 QoS 2 队列/`max_outbox` 约束，以及 P1f 的 outbox 高低水位滞回暂停/恢复与 `max_outbox` 硬线、ping 洪泛不越界不断开、`receive` 每调用 64 报文预算与 inbox 剩余/`service` 推进、两会话积压按预算交替公平推进、retained 多 filter 顺序分批跨排空续发、QoS1/2 retained 分批与窗口/等待队列/ACK 配合、取消订阅/关闭/持久断线/过期/顶替清理待补发引用与记账、timer deadline 与 pump 共存、运行时每轮读预算与 poll 兴趣恢复逻辑，P4 的用户文件解析/非法输入、PBKDF2 字节精确校验、ACL 解析、publish/订阅覆盖矩阵与匿名/用户隔离，P5a 的配置文件解析/非法/重复/优先级、IPv4/IPv6 listen 解析、closing 超时计算与 poll 等待超时，P6 的 dirty handle 覆盖（入队/顶替/超时/持久关闭）与 keepalive 定时器堆有界/惰性重排，P5b 的日志事件/计数器与日志级别解析，以及 P7 的模型不变量/穷举/随机游走、候选键解析/超时计算/认证预算
- 端到端：先 `PORT=18883 ./tio`，再 `PORT=18883 scripts/e2e.sh`（需要 `mosquitto_pub`/`mosquitto_sub`；含原始 socket 的 keepalive/超限包/分片/畸形用例）
- 差分：`python3 tests/diff/diff_broker.py --bin ./tio`（需要 Mosquitto 2.1.2；88 用例，仅 2 条协议版本 allowlist）
- 变异 fuzz：`python3 tests/fuzz/fuzz_broker.py --bin ./tio --seconds 60 --seed 1`（断言存活、可服务、RSS 有界；失败打印 seed 与输入）
- 上限/记账验收：`python3 tests/limits/limits_broker.py --bin ./tio`
- QoS 1 验收：`python3 tests/qos1/qos1_broker.py --bin ./tio`
- QoS 2 验收：`python3 tests/qos2/qos2_broker.py --bin ./tio`
- 持久会话验收：`python3 tests/sessions/sessions_broker.py --bin ./tio`
- 公平/背压验收：`python3 tests/fairness/fairness_broker.py --bin ./tio`
- 一致性套件：`scripts/verify-conformance.sh`（`tests/conformance/run.py --list` 查看 107 个测试；`--mosquitto` 校准）
- 变异抽查：`scripts/mutant-check.sh`
- 异构客户端：`scripts/verify-clients.sh`（paho-mqtt 自动用 `uv` 安装到临时 venv）
- 混沌：`scripts/verify-chaos.sh`（需要 `toxiproxy-server`）
- 资源泄漏：`scripts/verify-leak.sh`
- 外部基线：`scripts/verify-upstream.sh`（克隆 paho.mqtt.testing 到 `~/.cache/tio-blood/`）
- Linux 验证：`sh tests/linux/verify-linux-docker.sh`（需要 Docker）
- 性能摸底：`scripts/bench.sh`
- 持久化验收：`scripts/verify-persistence.sh`（含 SIGKILL 重启/在线压缩）
- 认证/ACL 验收：`scripts/verify-auth.sh`（PBKDF2 用户、匿名开关、ACL 覆盖矩阵、会话归属）
- 配置/运维验收：`scripts/verify-ops.sh`（配置文件/环境变量优先级、监听地址、closing 超时、SIGTERM 退出 0）
- 可观测性验收：`scripts/verify-obs.sh`（结构化日志 + Prometheus `/metrics`）
- 模型检查：`blood test`（`model_tests.blood` 9 项随 verify-core 一起跑）
- 随机差分 fuzz：`scripts/verify-difffuzz.sh`（`python3 tests/diff/diff_fuzz.py --bin ./tio --cases 40 --seed 1`）
- 健壮性验收：`scripts/verify-hardening.sh`
- 持久化故障注入：`scripts/verify-faults.sh`（Linux 本机或 macOS Docker）
- 持久化崩溃 soak：`scripts/verify-soak-persistent.sh`
- 规模/soak 验收：`scripts/verify-scale.sh`（smoke 1000 连接/30s；全量 10k 连接示例 `python3 tests/soak/scale_soak.py --bin ./tio --conns 10000 --fanout 10 --soak-seconds 60`）
- 全量：`scripts/verify-all.sh`（结果汇总见 `docs/verification.md`）
- 公平/背压/分批验收：`python3 tests/fairness/fairness_broker.py --bin ./tio`
- 单一门禁：`scripts/verify-core.sh`；`FUZZ_SECONDS=10 scripts/verify-p1f.sh`；`scripts/verify-all.sh`
