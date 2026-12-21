# Tunnel 命令行工具

V2Ray 5.60.1 提供以下 tunnel 命令：

| 命令 | 用途 |
|---|---|
| `tunnel-token` | 签发单个节点 token。 |
| `tunnel-config` | 根据设备 spec 批量生成或更新客户端配置。 |
| `tunnel-status` | 查看服务端或客户端状态文件。 |
| `tunnel-doctor` | 检查配置、密钥、状态和运行文件。 |
| `tunnel-metrics` | 查询或聚合指标历史。 |
| `tunnel-admin` | 撤销节点、管理 ACL 和服务列表。 |
| `tunnel-mcp` | 通过 stdio MCP 暴露只读或管理工具。 |

所有修改类命令都支持 `-dry-run` 和 `-json`；`-json` 输出到 stdout，错误和日志信息输出到 stderr。

## tunnel-token

生成新的 authKey 或为单个节点签发 token。

```bash
v2ray tunnel-token -gen-key
v2ray tunnel-token -gen-key -json
v2ray tunnel-token \
  -auth-key <AUTH_KEY> \
  -pair <PAIR_ID> \
  -node <NODE_ID> \
  -ttl 8760h
```

参数：

| 参数 | 默认值 | 说明 |
|---|---|---|
| `-auth-key` | 环境变量 `V2RAY_TUNNEL_AUTH_KEY` | 主密钥。 |
| `-pair` | 无 | pair 名称。 |
| `-node` | 无 | 节点名称。 |
| `-ttl` | `8760h` | token 有效期；`0` 表示永不过期。 |
| `-gen-key` | false | 生成随机 32 字节 authKey。 |
| `-json` | false | 输出 JSON。 |

## tunnel-config

根据 JSON spec 生成客户端配置和 manifest。

```bash
v2ray tunnel-config \
  -spec devices.json \
  -out ./clients \
  -auth-key <AUTH_KEY> \
  -tunnel-uuid <TUNNEL_UUID> \
  -server <SERVER_HOST> \
  -port 443 \
  -path /tunnel \
  -ttl 8760h \
  -reconcile \
  -json
```

`-auth-key` 和 `-tunnel-uuid` 也分别支持环境变量 `V2RAY_TUNNEL_AUTH_KEY` 和 `V2RAY_TUNNEL_UUID`。

常用参数：

| 参数 | 默认值 | 说明 |
|---|---|---|
| `-spec` | 无 | spec 文件路径；`-` 表示从 stdin 读取。 |
| `-out` | 无 | 输出目录。 |
| `-tunnel-uuid` | 环境变量 | tunnel 专用入口的 VMess UUID。 |
| `-server` | `my.vaxpl.com` | 服务端主机名。 |
| `-port` | `443` | 服务端端口。 |
| `-path` | `/tunnel` | WebSocket 路径。 |
| `-ttl` | `8760h` | 未单独设置 TTL 的设备默认有效期。 |
| `-status-file` | `/run/v2ray/tunnel-status.json` | 生成配置中的客户端状态文件路径。 |
| `-event-log-file` | `/var/log/v2ray/tunnel-events.jsonl` | 客户端事件日志路径。 |
| `-metrics-history-file` | `/var/log/v2ray/tunnel-metrics.jsonl` | 客户端指标历史路径。 |
| `-event-log-retention-days` | `7` | 事件日志按天清理。 |
| `-metrics-history-retention-days` | `30` | 指标历史按天清理。 |
| `-alert-webhook` | 无 | 客户端告警 Webhook。 |
| `-alert-min-interval-seconds` | `60` | 告警最小间隔。 |
| `-alert-webhook-secret` | 无 | HMAC 签名密钥。 |
| `-alert-silence-file` | 无 | 告警静默文件。 |
| `-alert-header` | 无 | 可重复，格式 `name=value`。 |
| `-alert-threshold` | `1` | 连续错误阈值。 |
| `-alert-webhook-allow-insecure-http` | false | 允许 HTTP Webhook。 |
| `-dry-run` | false | 只输出计划，不写文件。 |
| `-reconcile` | false | 复用有效 token，更新变化配置，备份移除的旧配置。 |
| `-force` | false | 覆盖已有配置文件。 |
| `-json` | false | 输出 JSON 计划或结果。 |

### spec 示例

```json
{
  "devices": [
    {
      "device": "gateway-a",
      "pairId": "customer-a",
      "nodeId": "gateway-1",
      "ttl": "8760h",
      "expose": [
        { "name": "ssh", "target": "127.0.0.1:22", "description": "office shell" },
        { "name": "dns", "target": "127.0.0.1:53", "network": "udp" }
      ],
      "forwards": [
        { "name": "remote-web", "service": "web", "listen": "127.0.0.1:18080" }
      ]
    },
    {
      "device": "gateway-a",
      "pairId": "customer-b",
      "nodeId": "gateway-2",
      "forwards": [
        { "name": "remote-ssh", "service": "ssh", "listen": "127.0.0.1:18081" }
      ]
    }
  ]
}
```

同一 `device` 的多个条目会合并生成一个 `pairs` 配置，输出文件名为 `<device>.json`。没有 `device` 的条目是单 pair 配置，文件名为 `<pairId>-<nodeId>.json`。

### 输出和退出行为

- 配置文件以 `0600` 创建；manifest 以 `0644` 创建；
- `-dry-run` 不创建目录、不写文件；
- 没有 `-force` 且不是 `-reconcile` 时，已存在目标文件会报错；
- `-reconcile` 复用有效的已有 token；如果 token 已过期则重新签发；
- 被移除的旧配置重命名为 `<file>.bak-<timestamp>`，并在 `removedBackups` 中返回；
- 每次成功生成都会更新 `manifest.json`，其中不包含 token、authKey 或告警 secret。

## tunnel-status

读取状态文件。

```bash
v2ray tunnel-status -file /var/lib/v2ray/tunnel-status.json
v2ray tunnel-status -file /run/v2ray/tunnel-status.json -json
```

- 默认文件：`/var/lib/v2ray/tunnel-status.json`。
- 自动识别服务端和客户端状态。
- JSON envelope 包含 `ok`、`role`、`file`、`updatedAt`、`ageSeconds`、`stale` 和原始 `status`。
- 超过 30 秒未更新的状态会显示 `stale: true`。

## tunnel-doctor

检查配置文件、密钥、状态文件、撤销文件、ACL 和告警静默文件。

```bash
v2ray tunnel-doctor -config /etc/v2ray/config.json -json
v2ray tunnel-doctor -config client.json -auth-key <AUTH_KEY> -json
```

检查项包括：

- 配置 JSON 和 tunnel 配置块；
- config 文件权限；
- authKey/authKeyFile/authKeyPrevious/authKeyPreviousFile；
- token 签名、过期时间和重复节点；
- outbound 标签、expose/forward 地址、网络类型和监听地址冲突；
- 客户端状态文件的更新时间、通道状态、最近错误；
- 服务端状态文件、撤销文件、ACL 文件和静默规则。

命令返回码：有 `error` 时返回 `1`；只有 `warning` 时返回 `0`。

## tunnel-metrics

查询指标历史 JSONL。

```bash
v2ray tunnel-metrics -file /var/log/v2ray/tunnel-metrics.jsonl -since 1h -json
v2ray tunnel-metrics -aggregate hour -json
v2ray tunnel-metrics -aggregate day -json
```

- 默认文件：`/var/log/v2ray/tunnel-metrics.jsonl`；
- `-since` 支持 Go duration（如 `30m`、`1h`）或 RFC3339 时间；
- `-limit` 默认 100；设置为 `0` 返回全部；使用 `-aggregate` 且未显式设置 `-limit` 时不截断；
- `-aggregate` 支持 `hour`、`day` 或 Go duration；
- 每个 bucket 包含 `start`、`samples`、`activeMax`、`totalStreams`、`bytesUp`、`bytesDown` 以及可用时的 `pairs`、`nodes`。

聚合规则：某一 pair/node 的累计值与前一条快照相减；如果当前值小于前值，则视为计数器重置并使用当前值。首次快照会以当前累计值计入所在时间桶。

## tunnel-admin

管理撤销和 ACL 文件。

```bash
v2ray tunnel-admin revoke -pair <PAIR_ID> -node <NODE_ID> -json
v2ray tunnel-admin unrevoke -pair <PAIR_ID> -node <NODE_ID> -json
v2ray tunnel-admin acl-set -pair <PAIR_ID> -node <NODE_ID> -services ssh,web -json
v2ray tunnel-admin acl-remove -pair <PAIR_ID> -node <NODE_ID> -json
v2ray tunnel-admin list -json
```

参数：

| 参数 | 默认值 | 说明 |
|---|---|---|
| `action` | 无 | 第一个位置参数：`revoke`、`unrevoke`、`acl-set`、`acl-remove`、`list`。 |
| `-pair` | 无 | pair 名称。 |
| `-node` | 无 | 节点名称。 |
| `-services` | 无 | ACL 服务列表，逗号分隔，或 `*`。 |
| `-revoked-file` | `/etc/v2ray/tunnel-revoked` | 撤销文件。 |
| `-acl-file` | `/etc/v2ray/tunnel-acl` | ACL 文件。 |
| `-audit-file` | `/var/log/v2ray/tunnel-admin-audit.jsonl` | 审计日志；空字符串表示关闭。 |
| `-dry-run` | false | 预览，不写入文件。 |
| `-json` | false | JSON 输出。 |

行为：

- 写入使用临时文件加 rename，并在 Unix 平台使用文件锁；
- 修改前生成 `<file>.bak-<timestamp>` 备份；
- 保留注释和无关行；
- 只有实际变化时才写审计日志；
- 审计失败时 JSON 的 `ok` 为 `false`，返回 `auditError`，退出码为 1；已完成的修改不会自动回滚。

### 文件格式

撤销文件 `/etc/v2ray/tunnel-revoked`：

```text
# pairId nodeId
customer-a gateway-1
customer-b gateway-2
```

ACL 文件 `/etc/v2ray/tunnel-acl`：

```text
# pairId nodeId service1,service2
customer-a gateway-1 ssh,web
customer-b *
```

ACL 只按发送方节点限制可访问的 service；未配置 ACL 的节点默认允许全部 service。

### 告警静默文件

```text
# pairId nodeId service code [until]
customer-a gateway-1 web peer_offline
* * * acl_denied 2030-01-01T00:00:00Z
```

`*` 表示任意值；`until` 为可选的 RFC3339 截止时间。规则在每次告警检查时读取，不需要重启。

## tunnel-mcp

stdio MCP 桥，默认只读。

```bash
v2ray tunnel-mcp
v2ray tunnel-mcp -allow-mutations
v2ray tunnel-mcp -ssh user@host -sudo
v2ray tunnel-mcp -read-only -allow-mutations
```

参数：

| 参数 | 默认值 | 说明 |
|---|---|---|
| `-read-only` | false | 强制只读；优先级高于 `-allow-mutations`。 |
| `-allow-mutations` | false | 允许 `tunnel_config` 和 `tunnel_admin_*` 修改工具。 |
| `-ssh` | 空 | 通过 SSH 在远端执行同一二进制；要求密钥认证。 |
| `-sudo` | false | 远端命令使用 `sudo -n`。 |
| `-remote-binary` | `/usr/local/v2ray/v2ray` | 远端 V2Ray 路径。 |
| `-ssh-strict-host-key` | true | `true` 使用 `StrictHostKeyChecking=yes`；`false` 使用 `accept-new`。 |

默认只读工具：`tunnel_status`、`tunnel_metrics`、`tunnel_doctor`、`tunnel_admin_list`。

启用 `-allow-mutations` 后额外提供：`tunnel_config`、`tunnel_admin_revoke`、`tunnel_admin_unrevoke`、`tunnel_admin_acl_set`、`tunnel_admin_acl_remove`。

只读模式限制：

- 修改类工具不会出现在 `tools/list`，调用会返回错误；
- `tunnel_status` 只接受默认服务端状态文件或 `/run/v2ray/tunnel-status.json`；
- `tunnel_metrics` 只接受 `/var/log/v2ray/tunnel-metrics.jsonl`；
- `tunnel_admin_list` 只接受 `/etc/v2ray/tunnel-revoked` 和 `/etc/v2ray/tunnel-acl`；
- `tunnel_config` 不支持 `-ssh`，因为 authKey/tunnel UUID 通过环境变量传递，不作为远程命令行参数暴露。

MCP resources：

```text
tunnel://status
tunnel://metrics/history
```

可通过查询参数指定允许的默认文件，例如 `tunnel://metrics/history?limit=50`。

## 状态和指标文件

### 服务端状态示例

```json
{
  "version": 1,
  "role": "server",
  "startedAt": "2026-12-21T01:00:00Z",
  "updatedAt": "2026-12-21T01:00:02Z",
  "pairs": 1,
  "nodes": 2,
  "forwardChannels": 2,
  "forwardStreams": 0,
  "streamMetrics": [
    {
      "pairId": "customer-a",
      "nodeId": "gateway-1",
      "active": 0,
      "total": 4,
      "bytesUp": 1200,
      "bytesDown": 6400,
      "lastStreamAt": "2026-12-21T01:00:00Z"
    }
  ],
  "authSuccess": 3,
  "authFailures": 0,
  "limitRejections": 0,
  "aclEntries": 1,
  "aclRejections": 0,
  "recentErrors": []
}
```

服务端状态每约 2 秒更新，文件权限为 `0600`。

### 客户端状态示例

```json
{
  "version": 1,
  "role": "client",
  "startedAt": "2026-12-21T01:00:00Z",
  "updatedAt": "2026-12-21T01:00:02Z",
  "pairs": [
    {
      "pairId": "customer-a",
      "nodeId": "gateway-1",
      "outbound": "tunnel-out",
      "reverseConnected": true,
      "forwardConnected": true,
      "reconnects": 0,
      "lastError": "",
      "recentErrors": [],
      "activeStreams": 0,
      "totalStreams": 4,
      "bytesUp": 1200,
      "bytesDown": 6400,
      "lastStreamAt": "2026-12-21T01:00:00Z",
      "firstByteSamples": 3,
      "lastFirstByteMs": 2.4,
      "avgFirstByteMs": 3.1,
      "p50FirstByteMs": 2.8,
      "p95FirstByteMs": 4.4,
      "p99FirstByteMs": 4.4,
      "firstByteHistogram": [],
      "expose": []
    }
  ],
  "listeners": [
    {
      "pairId": "customer-a",
      "nodeId": "gateway-1",
      "name": "remote-web",
      "service": "web",
      "network": "tcp",
      "listen": "127.0.0.1:18080"
    }
  ]
}
```

客户端状态文件每约 2 秒更新，权限为 `0600`，不包含 token。

### 事件日志示例

```json
{"time":"2026-12-21T01:00:00Z","level":"warn","event":"acl_denied","role":"server","pairId":"customer-a","nodeId":"gateway-1","service":"web","code":"acl_denied","message":"tunnel service is not allowed for this node"}
```

事件日志文件默认按 10 MiB 轮转，保留 `.1`、`.2`、`.3` 三个备份；配置了保留天数时还会清理过期记录。

### 告警 payload 示例

```json
{
  "version": 1,
  "event": "tunnel_alert",
  "action": "firing",
  "time": "2026-12-21T01:00:00Z",
  "role": "server",
  "code": "peer_offline",
  "pairId": "customer-a",
  "nodeId": "gateway-1",
  "service": "web",
  "message": "tunnel peer is offline or ambiguous",
  "host": "server-01"
}
```

`action` 为 `firing` 或 `resolved`。
