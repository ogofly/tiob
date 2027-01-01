# tio — MQTT 3.1.1 broker MVP（Blood 语言）

用 [Blood](https://blood-lang.org/) 写的单线程、非阻塞 MQTT 3.1.1 broker，只依赖标准库。
行为以 Eclipse Mosquitto 2.1.2 为对照（`test/broker/` 协议用例 + 本机实测）。

## 构建与运行

```sh
export PATH="$HOME/.blood/bin:$PATH"   # Blood 0.0.29 装在 ~/.blood
blood check
blood test
blood lint
blood build                            # 产出 ./tio
PORT=1883 ./tio                        # 默认 1883；只监听 127.0.0.1
```

```sh
mosquitto_sub -h 127.0.0.1 -p 1883 -t 'a/+/c' -v
mosquitto_pub -h 127.0.0.1 -p 1883 -t 'a/b/c' -m hi
```

## 支持范围

- 报文：CONNECT/CONNACK、PUBLISH、PUBACK（入站 QoS 1）、SUBSCRIBE/SUBACK、UNSUBSCRIBE/UNSUBACK、PINGREQ/PINGRESP、DISCONNECT
- 订阅：`+` / `#` 通配符、`$` 开头主题规则；非法过滤器直接断开（同 Mosquitto）
- 发布：接受 QoS 0/1（QoS 1 回 PUBACK），一律按 QoS 0 投递；入站 QoS 2 断开
- 保留消息：存储、订阅时补发（retain=1）、空 payload 清除（仍转发给现有订阅者）
- 遗嘱消息：异常断线/被顶替时发布，正常 DISCONNECT 清除；支持 will retain；空 payload 合法
- 客户端 id：空 id + clean session 自动生成 `tio-N`；空 id + clean=0 回 CONNACK `0x02`
- 重复客户端 id：新连接顶替旧连接（旧连接的遗嘱会发布）
- 同一次订阅多个匹配的过滤器时，每个匹配订阅各收一份（同 Mosquitto）
- `PORT` 环境变量（1–65535，默认 1883），监听 `127.0.0.1`

## 已知限制（MVP 不做）

- 只支持 MQTT 3.1.1：协议版本/名称不对回 CONNACK `0x01` 后断开；不支持 MQTT 5.0 和 3.1（`MQIsdp`）
- 出站只有 QoS 0：SUBACK 一律授予 0（Mosquitto 会按请求授予 1/2）；无重传、无 inflight 窗口
- 无持久化：retained、会话、clean session=0 的会话状态都只在内存里，重启清空；clean=0 与 clean=1 行为相同
- 无鉴权、无 TLS、无 ACL
- 不主动执行 keepalive 超时（只回 PINGRESP）；半开连接靠 TCP 发现
- 无 `$SYS` 统计主题、无共享订阅、无桥接
- 单连接单包上限 1 MiB（剩余长度），发件箱上限 1 MiB（超限断开慢客户端）
- 全表线性扫描（会话、订阅、retained），适合少量客户端；未做哈希索引

## 文件

| 文件 | 内容 |
|---|---|
| `packet.blood` | 固定头/剩余长度 varint、客户端报文解析、服务端回包编码（纯函数） |
| `topic.blood` | 主题/过滤器校验与通配符匹配（纯函数） |
| `broker.blood` | 无 socket 的会话、订阅、路由、retained、will 状态机 |
| `server.blood` | 非阻塞 TCP + poll 事件循环（改自标准库 `kqueue_server` 示例） |
| `main.blood` | `PORT` 解析与入口 |
| `scripts/e2e.sh` | 用 `mosquitto_pub`/`mosquitto_sub` 的端到端验收 |

## 测试

- `blood test`：19 个单测，覆盖 varint 边界与分包、各报文解析、主题匹配表（取自 Mosquitto `03-pattern-matching.py`）、QoS 1 入站、retained、will、顶替、重叠订阅、拆包
- 端到端：先 `PORT=18883 ./tio`，再 `PORT=18883 scripts/e2e.sh`（需要 `mosquitto_pub`/`mosquitto_sub`）
