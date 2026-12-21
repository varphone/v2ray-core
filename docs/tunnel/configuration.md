# Tunnel 配置参考

本文档列出 V2Ray 5.60.1 `tunnel` 配置块的全部字段、默认值、约束和示例。命令使用方法见[命令行工具](cli.md)。

## 通用规则

`tunnel` 是 V2Ray 顶层配置中的一个应用对象，不要把它写进 `inbounds` 或 `outbounds`。

```json
{
  "tunnel": {
    "role": "server"
  }
}
```

`role` 只接受 `server` 或 `client`。

## 服务端字段

```json
{
  "tunnel": {
    "role": "server",
    "authKeyFile": "/etc/v2ray/tunnel-auth.key",
    "maxPairs": 1000,
    "maxNodesPerPair": 16,
    "maxStreamsPerNode": 32,
    "maxForwardChannelsPerNode": 1,
    "revocationFile": "/etc/v2ray/tunnel-revoked",
    "aclFile": "/etc/v2ray/tunnel-acl",
    "statusFile": "/var/lib/v2ray/tunnel-status.json",
    "eventLogFile": "/var/log/v2ray/tunnel-events.jsonl",
    "metricsHistoryFile": "/var/log/v2ray/tunnel-metrics.jsonl"
  }
}
```

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `role` | string | 无 | 服务端必须是 `server`。 |
| `authKey` | string | 无 | Base64 编码的主密钥，至少 16 字节。与 `authKeyFile` 互斥。 |
| `authKeyFile` | string | 无 | 保存主密钥的文件路径。文件权限必须不允许 group/others 访问，例如 `0600`。与 `authKey` 互斥。 |
| `authKeyPrevious` | string[] | `[]` | 轮换期间继续接受的旧密钥。每个元素是 Base64 编码的 key。 |
| `authKeyPreviousFile` | string | 无 | 保存旧密钥的文件，每行一个 Base64 key，支持空行和 `#` 注释；文件权限必须为 `0600`。 |
| `maxPairs` | uint32 | `1000` | 允许同时存在的 pair 数量上限。 |
| `maxNodesPerPair` | uint32 | `16` | 每个 pair 允许的最大节点数。 |
| `maxStreamsPerNode` | uint32 | `64` | 每个节点允许的最大并发 forward 流数。 |
| `maxForwardChannelsPerNode` | uint32 | `1` | 每个节点允许的持久 forward 通道数。 |
| `revocationFile` | string | 无 | 节点撤销文件，每 2 秒重新读取。 |
| `aclFile` | string | 无 | 服务白名单文件，每 2 秒重新读取。 |
| `statusFile` | string | 无 | 服务端状态 JSON 文件。 |
| `eventLogFile` | string | 无 | JSONL 事件日志文件。 |
| `metricsHistoryFile` | string | 无 | 每分钟追加一次指标历史快照的 JSONL 文件。 |
| `eventLogRetentionDays` | uint32 | `0` | 事件日志按天清理；`0` 表示不按时间清理。 |
| `metricsHistoryRetentionDays` | uint32 | `0` | 指标历史按天清理；`0` 表示不按时间清理。 |

`authKeyFile` 和 `authKeyPreviousFile` 在运行期间只读取一次，修改文件后需要重启服务端。

服务端密钥轮换示例：

```json
"authKeyFile": "/etc/v2ray/tunnel-auth.key",
"authKeyPreviousFile": "/etc/v2ray/tunnel-auth-previous.key"
```

旧 token 在新 key 启用后仍能通过验证。待所有旧设备完成 token 轮换后，移除旧密钥文件中的对应 key，并重启服务端。

## 客户端字段

客户端有两种写法：单 pair 顶层字段，或 `pairs` 数组。两种写法不能同时使用。

### 单 pair 客户端

```json
{
  "tunnel": {
    "role": "client",
    "pair": "<PAIR_TOKEN>",
    "outbound": "tunnel-out",
    "expose": [],
    "forwards": []
  }
}
```

### 多 pair 客户端

```json
{
  "tunnel": {
    "role": "client",
    "outbound": "tunnel-out",
    "pairs": [
      {
        "pair": "<PAIR_TOKEN_A>",
        "outbound": "tunnel-out",
        "expose": [],
        "forwards": []
      },
      {
        "pair": "<PAIR_TOKEN_B>",
        "outbound": "tunnel-out",
        "expose": [],
        "forwards": []
      }
    ]
  }
}
```

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `pair` | string | 无 | 单 pair 客户端 token。 |
| `pairs` | PairConfig[] | 无 | 多 pair 列表；每项至少有一个 expose 或 forward。 |
| `outbound` | string | 无 | tunnel 出站标签；`pairs` 中可以覆盖。 |
| `expose` | ExposeConfig[] | `[]` | 暴露给同 pair 的服务。 |
| `forwards` | ForwardConfig[] | `[]` | 本地监听并转发到同 pair 服务的规则。 |
| `statusFile` | string | 无 | 客户端状态文件路径，建议使用 `/run/v2ray/tunnel-status.json`。 |
| `eventLogFile` | string | 无 | 客户端 JSONL 事件日志路径。 |
| `metricsHistoryFile` | string | 无 | 客户端指标历史 JSONL 路径。 |
| `eventLogRetentionDays` | uint32 | `0` | 事件日志按天清理。 |
| `metricsHistoryRetentionDays` | uint32 | `0` | 指标历史按天清理。 |

多 pair 约束：

- 同一个进程内不能混合顶层 `pair`/`expose`/`forwards` 和 `pairs`。
- 同一个进程内不能出现重复的 pair token。
- 不同 pair 的本地 `listen` 地址不能重复。
- pair 的 `outbound` 为空时继承顶层 `outbound`。
- 不同 pair 可以使用不同 outbound，只要 outbound 的 tag 存在。

### PairConfig

```json
{
  "pair": "<PAIR_TOKEN>",
  "outbound": "tunnel-out",
  "expose": [],
  "forwards": []
}
```

## expose 和 forward

### ExposeConfig

```json
{
  "name": "web",
  "target": "192.168.1.10:80",
  "network": "tcp",
  "description": "internal admin web"
}
```

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `name` | string | 无 | 服务名称；只能包含字母、数字、`_`、`-`，最长 64 字符。 |
| `target` | string | 无 | 目标 `host:port`。 |
| `network` | string | `tcp` | `tcp` 或 `udp`。 |
| `description` | string | 无 | 仅用于本地 manifest 和客户端状态，不发送给服务端或对端。 |

### ForwardConfig

```json
{
  "name": "remote-web",
  "service": "web",
  "listen": "127.0.0.1:18080",
  "peer": "home",
  "network": "tcp"
}
```

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `name` | string | 无 | 本地转发名称。 |
| `service` | string | 无 | 对方 expose 的 `name`。 |
| `listen` | string | 无 | 本地监听地址；端口不能为 `0`。 |
| `peer` | string | 无 | 指定目标节点；省略时要求 pair 中有唯一可用对端。 |
| `network` | string | `tcp` | `tcp` 或 `udp`。 |

## 服务端配置示例

以下示例只展示 tunnel 相关的最小结构。实际配置中的 UUID、端口、TLS 和主代理配置需要按环境替换。

```json
{
  "inbounds": [
    {
      "listen": "127.0.0.1",
      "port": 8888,
      "protocol": "vmess",
      "tag": "tunnel-in",
      "settings": {
        "clients": [
          { "id": "<TUNNEL_UUID>", "alterId": 0 }
        ]
      },
      "streamSettings": {
        "network": "ws",
        "security": "none",
        "wsSettings": { "path": "/tunnel" }
      }
    }
  ],
  "routing": {
    "rules": [
      {
        "type": "field",
        "inboundTag": ["tunnel-in"],
        "outboundTag": "tunnel"
      }
    ]
  },
  "tunnel": {
    "role": "server",
    "authKeyFile": "/etc/v2ray/tunnel-auth.key",
    "maxPairs": 2000,
    "maxNodesPerPair": 16,
    "maxStreamsPerNode": 64,
    "maxForwardChannelsPerNode": 1,
    "revocationFile": "/etc/v2ray/tunnel-revoked",
    "aclFile": "/etc/v2ray/tunnel-acl",
    "statusFile": "/var/lib/v2ray/tunnel-status.json",
    "eventLogFile": "/var/log/v2ray/tunnel-events.jsonl",
    "metricsHistoryFile": "/var/log/v2ray/tunnel-metrics.jsonl",
    "eventLogRetentionDays": 7,
    "metricsHistoryRetentionDays": 30,
    "alertSilenceFile": "/etc/v2ray/tunnel-alert-silence"
  }
}
```

`tunnel-in` 中的 `security: none` 适用于本机 Nginx 终止 TLS 的部署方式。如果 V2Ray 直接对外监听 TLS，需要配置真实的 TLS 证书和 `security: tls`。

## 客户端配置示例

```json
{
  "outbounds": [
    {
      "tag": "tunnel-out",
      "protocol": "vmess",
      "settings": {
        "vnext": [
          {
            "address": "<SERVER_HOST>",
            "port": 443,
            "users": [{ "id": "<TUNNEL_UUID>", "alterId": 0 }]
          }
        ]
      },
      "streamSettings": {
        "network": "ws",
        "security": "tls",
        "tlsSettings": {
          "serverName": "<SERVER_HOST>",
          "allowInsecure": false
        },
        "wsSettings": { "path": "/tunnel" }
      },
      "mux": { "enabled": false }
    }
  ],
  "tunnel": {
    "role": "client",
    "outbound": "tunnel-out",
    "statusFile": "/run/v2ray/tunnel-status.json",
    "pairs": [
      {
        "pair": "<PAIR_TOKEN_A>",
        "expose": [
          { "name": "ssh", "target": "127.0.0.1:22", "network": "tcp" }
        ],
        "forwards": [
          { "name": "remote-web", "service": "web", "listen": "127.0.0.1:18080", "network": "tcp" }
        ]
      }
    ]
  }
}
```

## 告警配置

告警字段可用于服务端和客户端：

```json
"alertWebhook": "https://example.com/hook",
"alertThreshold": 3,
"alertMinIntervalSeconds": 60,
"alertWebhookSecret": "<shared-secret>",
"alertWebhookHeaders": {
  "Authorization": "Bearer <token>"
},
"alertSilenceFile": "/etc/v2ray/tunnel-alert-silence"
```

| 字段 | 默认值 | 说明 |
|---|---|---|
| `alertWebhook` | 空 | 告警接收 URL。为空表示关闭告警。 |
| `alertThreshold` | `1` | 同一告警 key 连续出现多少次后触发。 |
| `alertMinIntervalSeconds` | `60` | 相同告警的最小发送间隔。 |
| `alertWebhookSecret` | 空 | HMAC-SHA256 签名密钥。配置后发送 `X-V2Ray-Signature: sha256=<hex>`。 |
| `alertWebhookHeaders` | `{}` | 自定义请求头。不能包含换行。 |
| `alertSilenceFile` | 空 | 静默规则文件路径。 |
| `alertWebhookAllowInsecureHTTP` | `false` | 允许明文 HTTP Webhook；生产环境不建议开启。 |

告警 key 由 `role + code + pairId + nodeId + service` 组成。投递失败时最多尝试 3 次（含首次；网络错误或 5xx 重试，4xx 不重试），退避为 500 ms、1000 ms。告警状态保存在进程内，重启后不会保留未发送的告警。

## 配置生成器使用的默认路径

`tunnel-config` 未显式覆盖时使用以下默认值：

| 字段 | 默认值 |
|---|---|
| `statusFile` | `/run/v2ray/tunnel-status.json` |
| `eventLogFile` | `/var/log/v2ray/tunnel-events.jsonl` |
| `metricsHistoryFile` | `/var/log/v2ray/tunnel-metrics.jsonl` |
| `eventLogRetentionDays` | `7` |
| `metricsHistoryRetentionDays` | `30` |
| `alertMinIntervalSeconds` | `60` |
| `alertThreshold` | `1` |

字段的完整命令行覆盖方式见[命令行工具](cli.md#tunnel-config)。
