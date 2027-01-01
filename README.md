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
PORT=1883 ./tio                        # 默认 1883；只监听 127.0.0.1
```

```sh
mosquitto_sub -h 127.0.0.1 -p 1883 -t 'a/+/c' -v
mosquitto_pub -h 127.0.0.1 -p 1883 -t 'a/b/c' -m hi
```

## 支持范围

- 报文：CONNECT/CONNACK、PUBLISH、PUBACK（入站 QoS 1 回 PUBACK；出站 QoS 1 等客户端 PUBACK）、SUBSCRIBE/SUBACK、UNSUBSCRIBE/UNSUBACK、PINGREQ/PINGRESP、DISCONNECT
- 订阅：`+` / `#` 通配符、`$` 开头主题规则；非法过滤器直接断开（同 Mosquitto）；SUBACK 授予 `min(请求 QoS, 1)`（0→0，1→1，2→1），每个过滤器记住授予 QoS，重复订阅替换 QoS
- keepalive：1.5× keepalive 内无完整报文断开并触发遗嘱；keepalive=0 不超时
- UTF-8：拒绝畸形 UTF-8、NUL、控制字符与非字符（同 Mosquitto；OASIS 3.1.1 §1.5.3）
- 发布：接受 QoS 0/1（入站 QoS 1 先回 PUBACK，DUP 入站照常接受不去重）；入站 QoS 2 断开；投递 QoS = `min(发布 QoS, 订阅授予 QoS)`（实时路由、自订阅、retained 补发、遗嘱统一适用）
- 出站 QoS 1：每会话 packet id 1–65535 非 0、在途唯一；在途窗口 `max_inflight`，窗口满进 FIFO 等待队列，PUBACK 释放后按 FIFO 晋升；首帧 DUP=0，超时 `retry_ms` 后以同 pid 重传 DUP=1 直到 PUBACK（至少一次，可能重复）；未知/重复 PUBACK 静默忽略
- 保留消息：保存发布时 QoS（上限 1）、订阅时按 `min(存 QoS, 授予 QoS)` 以 retain=1 补发、空 payload 清除（仍转发给现有订阅者）
- 遗嘱消息：异常断线/超时/被顶替时发布，正常 DISCONNECT 清除；支持 will retain 与 will QoS（will QoS 2 按上限 1 投递）；空 payload 合法
- 客户端 id：空 id + clean session 自动生成 `tio-N`；空 id + clean=0 回 CONNACK `0x02`
- 重复客户端 id：新连接顶替旧连接（旧连接的遗嘱会发布）
- 同一次订阅多个匹配的过滤器时，每个匹配订阅各收一份（同 Mosquitto）
- `PORT` 环境变量（1–65535，默认 1883），监听 `127.0.0.1`
- 上限/定时环境变量（正整数；非法/0/溢出时打印 `tio: invalid <NAME>: <value>` 到 stderr 并在监听前退出 1）：`TIO_MAX_PACKET`（默认 1048576）、`TIO_MAX_OUTBOX`（1048576）、`TIO_MAX_INBOX`（默认生效的 `max_packet + 4096 + 8`）、`TIO_MAX_SESSIONS`（10000）、`TIO_MAX_SUBSCRIPTIONS`（10000）、`TIO_MAX_RETAINED`（10000）、`TIO_MAX_RETAINED_BYTES`（16 MiB）、`TIO_MAX_STORED_BYTES`（64 MiB）、`TIO_MAX_INFLIGHT`（每会话 QoS 1 在途窗口，20）、`TIO_RETRY_MS`（QoS 1 重传间隔毫秒，20000）

## 已知限制（MVP 不做）

- 只支持 MQTT 3.1.1：协议版本/名称不对回 CONNACK `0x01` 后断开；不支持 MQTT 5.0 和 3.1（`MQIsdp`）
- 出站 QoS 最高 1：MQTT 3.1.1 QoS 2 出站未实现，SUBACK 对请求 QoS 2 授予 1（Mosquitto 授 2）；入站 QoS 2 PUBLISH 断开；遗嘱 QoS 2 按上限 1 投递；QoS 1 是至少一次语义（重传/重复 PUBACK 场景客户端需按 packet id 去重）
- 无持久化：retained、会话、clean session=0 的会话状态、inflight 与等待队列都只在内存里，重启清空；clean=0 与 clean=1 行为相同（断线即释放 inflight/等待队列，重连重传留给 P1d）
- QoS 1 等待队列未纳入 `max_outbox` 排队字节（只计入 `stored_bytes` 逻辑字节）；retained 补发不受 `max_stored_bytes` 拒绝，其 QoS 1 等待队列额外受 `max_outbox` 约束
- 无鉴权、无 TLS、无 ACL
- 无 `$SYS` 统计主题、无共享订阅、无桥接
- 单连接单包上限 1 MiB（剩余长度），发件箱上限 1 MiB（超限断开慢客户端）

## 内核数据结构与上限

内核是纯数据（`Broker.new(limits, seed)`；`seed` 是运行时注入的 16 字节 SipKey 种子，内核不取随机）：

- **会话 slab**：`Vec<Session>` 槽位 + 空闲链表；handle→槽位是哈希表，client id→槽位与订阅/retained trie 子边用 `std.SecureMap`（keyed SipHash）防碰撞，顶替查找不线性扫描；删除/顶替后槽位复用。
- **订阅 trie**：按主题层级建树，字面层 / `+` / `#` 分开；每个叶子条目存 (会话槽位, 授予 QoS)；发布匹配只走可匹配分支，遵守首层 `$` 规则。同一会话重复订阅替换授予 QoS（仍重发 retained），重叠订阅按每个匹配订阅各发一份、各按自己的授予 QoS；退订删除订阅并回收空节点。会话内保留过滤器字符串与并行 granted QoS 列表用于 SUBACK/重放和记账。
- **retained trie + slab**：按主题层级索引 retained，槽位保存发布时 QoS（上限 1）；订阅时只遍历匹配分支，按存储/更新顺序以 `min(存 QoS, 授予 QoS)` 补发；替换、空 payload 清除会释放节点、槽位和记账并清 QoS。
- **消息 slab + 引用计数**：一次 PUBLISH 的 topic/payload 只存一份；每个排队投递帧、每个 inflight 逻辑条目、每个等待队列条目各持有一个引用（fanout、重叠订阅、自订阅、retained 补发、QoS 1 重传帧都走共享槽位并用引用计数），引用归零回收槽位。每会话 outbox 是 FIFO 帧队列（控制回包帧、QoS 0 PUBLISH 引用、QoS 1 PUBLISH(pid, dup, retain) 引用），`take_out` 时才渲染成字节，控制回包在对应 PUBLISH 之前的顺序保持不变。
- **QoS 1 状态机**：每会话 `inflight: Vec<Inflight>`（pid、msg 引用、retain、逻辑帧字节、到期时间、token）与 `waiting: Vec<Waiting>`（FIFO，msg 引用、retain、逻辑字节）；`next_pid` 在 1..65535 循环分配并跳过在途 id。新 QoS 1 投递若有空窗口直接分配 pid 入 outbox（DUP=0）并登记 inflight（到期 `now + retry_ms`）；窗口满或已有等待项则入 waiting。PUBACK 命中 inflight 时移除条目、释放引用、扣减逻辑字节、使对应定时器失效，再按 FIFO 晋升直到窗口满。未知/重复 PUBACK 静默忽略。会话关闭/顶替/协议错误释放全部 inflight、等待条目与引用计数。
- **定时器堆**：二叉最小堆合并 keepalive 与 QoS 1 重传两类条目（due、handle、kind、pid、token）：keepalive 活动刷新插入新版本项，重传条目到期后追加一帧 DUP=1（同 pid/topic/payload/retain）并把到期时间重排为 `now + retry_ms`（新的 token）；旧项按有效性（会话未关未 closing、条目仍在、pid/token/due 匹配）惰性丢弃。`deadline()`/`tick(now)` 同时覆盖两类，`deadline` 仍反映最早到期。
- **内存记账**：`stored_bytes(b) = Σ client_id.len() + Σ 订阅过滤器 len + Σ retained(topic.len()+payload.len) + Σ 控制/QoS 0 的 outbox 排队帧编码字节 + Σ 控制/QoS 0 的 inflight_out + Σ QoS 1 未确认逻辑字节`。QoS 1 逻辑字节 = 完整 PUBLISH 帧长（含 packet id），从入队（等待或直接 inflight）起计入一次，直到 PUBACK 或会话移除；QoS 1 渲染帧在 outbox/inflight_out 中只计入 `outbox_len`/`inflight_out` 用于 `max_outbox`，不在 `stored_bytes` 重复计入，`take_out`/`wrote` 也不扣 QoS 1 逻辑字节（`wrote` 对混合缓冲按 QoS 1 已渲染字节优先扣控制/QoS 0 部分；部分写时最多只会延迟扣控制字节，绝不会多扣）。inbox 不计入 `stored_bytes`，仍由 `max_inbox` 限制。
- **上限行为**：存活会话达到 `max_sessions` 时 `open` 返回 false（运行时直接关闭新连接，不回 CONNACK）；SUBSCRIBE 逐条处理，已有 filter 仍回授予 QoS 并重放 retained，新 filter 超 `max_subscriptions` 或加入后 `stored_bytes > max_stored_bytes` 回 0x80 且不存不重放；retained 新主题受 `max_retained`/`max_retained_bytes`/`max_stored_bytes` 限制，替换受总 retained 字节和 `max_stored_bytes` 增量限制，不满足保留原值，空 payload 清除永远允许并释放记账；实时路由 PUBLISH（含 QoS 1 及其等待队列项）到某会话若加入后 `stored_bytes > max_stored_bytes` 则标记该接收会话 closing 且不追加/不入队；QoS 1 首帧/重传帧与其它帧一样计入 `outbox_len + inflight_out`，超 `max_outbox` 标记 closing（flush 后关闭，仍继续追加触发超限的那一帧）；SUBACK、retained 补发与控制回包只受 `max_outbox` 约束，不受 `max_stored_bytes` 拒绝（仍计入 `stored_bytes`，可能短暂超出，客户端读走后由 `wrote` 递减；retained 补发 QoS 1 的等待队列额外以 `max_outbox` 为界）；closing 会话不再追加。

## 文件

| 文件 | 内容 |
|---|---|
| `packet.blood` | 固定头/剩余长度 varint、客户端报文解析、服务端回包编码（纯函数） |
| `topic.blood` | 主题/过滤器校验与通配符匹配（纯函数） |
| `broker.blood` | 纯内核：`open/receive/closed/tick/deadline/take_out/wrote` + `stored_bytes`；会话 slab、SecureMap、订阅/retained trie（含授予 QoS/retained QoS）、消息 slab 引用计数、QoS 1 inflight/等待队列/PUBACK/重传、合并 keepalive+retransmit 定时器堆、上限与记账 |
| `server.blood` | 运行时：非阻塞 TCP + poll、收发、定时器唤醒（改自标准库 `kqueue_server` 示例） |
| `core_tests.blood` | 确定性随机回放与随机字节不变量测试（同 seed 同输入逐字节一致） |
| `main.blood` | `PORT` 与 `TIO_MAX_*` / `TIO_RETRY_MS` 环境变量解析、Limits 构造与入口 |
| `scripts/e2e.sh` | 用 `mosquitto_pub`/`mosquitto_sub` + 原始 socket 的端到端验收 |
| `scripts/check-core.sh` | 内核纯性检查 |
| `tests/diff/diff_broker.py` | 对照 Mosquitto 2.1.2 的原始字节差分测试（含差异校验器） |
| `tests/fuzz/fuzz_broker.py` | 种子语料 + 变异新连接轰炸，健康检查与 RSS 上限断言 |
| `scripts/verify-core.sh` | `check-core` + `blood check` + `blood test` + `blood lint` |
| `scripts/verify-m1.sh` | M1 门禁：verify-core + build + e2e + diff + fuzz |
| `scripts/verify-p1b.sh` | P1b 门禁：verify-m1 + `tests/limits/limits_broker.py` |
| `scripts/verify-p1c.sh` | P1c 门禁：verify-p1b + `tests/qos1/qos1_broker.py` |
| `tests/limits/limits_broker.py` | P1b 上限与内存记账黑盒验收入口 |
| `tests/qos1/qos1_broker.py` | P1c QoS 1（出站/授予/窗口/重传/PUBACK/retained/will QoS）黑盒验收入口 |
| `scripts/verify-all.sh` | 当前验证总入口（调用 verify-p1c） |

## 测试

- `blood test`：61 个单测，覆盖 varint 边界与分包、各报文解析、UTF-8/控制字符校验、主题匹配表（取自 Mosquitto `03-pattern-matching.py`）、QoS 1 入站、PUBACK、retained、will、keepalive 1.5× 定时器、顶替、重叠/多订阅、拆包、包/收件箱/发件箱上限、确定性随机回放、随机字节不变量，P1b 的 trie 匹配/回收/`$` 规则、retained trie 补发、SecureMap 顶替、slab 复用、消息共享/引用释放/控制帧顺序、定时器堆陈旧项、`stored_bytes` 精确记账与各项上限边界，以及 P1c 的 SUBACK 授予上限 1/重复订阅替换/混合重叠订阅各自 QoS、QoS 1 帧字节与 pid 分配跳过/回绕/复用、在途窗口 FIFO 晋升、PUBACK 释放与未知/重复 PUBACK 忽略、DUP=1 重传/到期重排/停传/陈旧定时器、keepalive+多路重传混合堆、retained QoS 补发、will QoS 1/2 上限、QoS 1 未确认记账（入队→take_out→wrote→PUBACK/关闭归零）、等待队列/outbox/stored 上限与 retained 补发豁免
- 端到端：先 `PORT=18883 ./tio`，再 `PORT=18883 scripts/e2e.sh`（需要 `mosquitto_pub`/`mosquitto_sub`；含原始 socket 的 keepalive/超限包/分片/畸形用例）
- 差分：`python3 tests/diff/diff_broker.py --bin ./tio`（需要 Mosquitto 2.1.2）
- 变异 fuzz：`python3 tests/fuzz/fuzz_broker.py --bin ./tio --seconds 60 --seed 1`（断言存活、可服务、RSS 有界；失败打印 seed 与输入）
- 上限/记账验收：`python3 tests/limits/limits_broker.py --bin ./tio`
- QoS 1 验收：`python3 tests/qos1/qos1_broker.py --bin ./tio`
- 单一门禁：`scripts/verify-core.sh`；`FUZZ_SECONDS=10 scripts/verify-p1c.sh`；`scripts/verify-all.sh`
