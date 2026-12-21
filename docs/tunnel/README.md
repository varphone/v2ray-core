# V2Ray Tunnel 使用手册

本手册介绍 V2Ray 5.60.1 中的通用 tunnel 功能，包括协议概念、部署步骤、配置字段、命令行工具、运维流程和故障排查。v2ray-core 的通用 tunnel 适用于需要在不暴露内网端口的情况下，让一台设备访问另一台设备上指定服务的场景。

阅读对象：部署和运维 tunnel 服务端的实施人员，以及生成、分发和管理客户端配置的人员。

## 功能概览

tunnel 由服务端和客户端两部分组成。服务端运行在具有公网可达入口的 V2Ray 实例上；客户端可以运行在需要访问内网服务的设备上，也可以运行在需要被访问的内网设备上。

tunnel 支持以下方向：

- **reverse**：客户端暴露本机或内网服务，其他节点通过隧道访问该服务。
- **forward**：客户端提供本地监听端口，把连接经过隧道转发到其他节点暴露的服务。
- 同一个 pair 中可以同时存在 expose 和 forward。
- 一个客户端进程可以通过 `pairs` 配置多个 pair，共享同一个 V2Ray 进程。
- 每个 pair 的客户端通道、本地监听端口和 token 相互独立。

### 与主代理的关系

tunnel 使用独立的专用入口和独立的 VMess UUID，不复用主代理的 HTTP、SOCKS 或 VMess 入口凭据。客户端配置只包含 tunnel 出站，不包含主代理凭据。

tunnel 的 `pair token` 由服务端 authKey 通过 HMAC-SHA256 签发，包含 pairId、nodeId 和可选过期时间。token 不是普通的 VMess UUID；它只在 tunnel 握手阶段使用。

## 核心概念

| 名称 | 含义 |
|---|---|
| `pair` | 一组需要互相访问的节点，使用 pairId 标识。 |
| `node` | pair 内的一个节点，使用 nodeId 标识。 |
| `pair token` | 为某个 pair/node 签发的身份 token；客户端配置中的 `pair` 或 `pairs[].pair`。 |
| `expose` | 客户端把本机或内网目标服务暴露给同 pair 的其他节点。 |
| `forward` | 客户端在本地监听端口，把流量转发给同 pair 其他节点暴露的服务。 |
| `peer` | forward 或服务选择时指定的目标节点；不指定时要求 pair 中存在唯一可选节点。 |
| `service` | 服务名称，由 expose 的 `name` 定义。 |
| `outbound` | 指向 tunnel 专用入口的 V2Ray 出站标签。 |
| `authKey` | 服务端签发和验证 token 的主密钥。建议使用 `authKeyFile` 保存。 |

## 快速开始

以下步骤展示一条最小可用链路。完整的服务端入站、路由和 TLS 配置见[配置参考](configuration.md)。

### 1. 准备服务端密钥

```bash
v2ray tunnel-token -gen-key > /tmp/tunnel-auth.key
sudo install -m 600 /tmp/tunnel-auth.key /etc/v2ray/tunnel-auth.key
rm -f /tmp/tunnel-auth.key
```

服务端的 `tunnel` 配置使用 `authKeyFile`，不要把主密钥直接写入 JSON：

```json
"tunnel": {
  "role": "server",
  "authKeyFile": "/etc/v2ray/tunnel-auth.key",
  "statusFile": "/var/lib/v2ray/tunnel-status.json",
  "revocationFile": "/etc/v2ray/tunnel-revoked",
  "aclFile": "/etc/v2ray/tunnel-acl"
}
```

服务端还需要配置一个专用的 VMess WebSocket 入站和一个指向 `tunnel` 的路由规则。完整示例见[服务端配置示例](configuration.md#服务端配置示例)。

### 2. 生成客户端配置

准备设备 spec 文件，具体格式见[配置生成器](cli.md#tunnel-config)。然后执行：

```bash
v2ray tunnel-config \
  --spec devices.json \
  --out ./clients \
  --auth-key "$(cat /etc/v2ray/tunnel-auth.key)" \
  --tunnel-uuid <TUNNEL_UUID> \
  --server <SERVER_HOST> \
  --reconcile \
  --json
```

也可以使用环境变量避免把密钥放进 shell 历史：

```bash
export V2RAY_TUNNEL_AUTH_KEY="$(sudo cat /etc/v2ray/tunnel-auth.key)"
export V2RAY_TUNNEL_UUID=<TUNNEL_UUID>
v2ray tunnel-config --spec devices.json --out ./clients --json
```

客户端配置输出为 `0600` 文件。`manifest.json` 保存在同目录，包含设备、pair、监听地址和服务描述，但不包含 token、authKey 或 Webhook secret。

### 3. 启动和验证

客户端加载生成的配置启动后，可以读取客户端状态文件：

```bash
v2ray tunnel-status -file /run/v2ray/tunnel-status.json -json
```

服务端可以查看：

```bash
v2ray tunnel-status -file /var/lib/v2ray/tunnel-status.json -json
```

检查配置和运行状态：

```bash
v2ray tunnel-doctor -config /etc/v2ray/config.json -json
```

## 文档目录

- [配置参考](configuration.md)：服务端、客户端、pair、expose、forward、告警、日志和历史指标字段。
- [命令行工具](cli.md)：`tunnel-token`、`tunnel-config`、`tunnel-status`、`tunnel-doctor`、`tunnel-metrics`、`tunnel-admin`、`tunnel-mcp`。
- [运维手册](operations.md)：部署、密钥轮换、撤销、ACL、告警、审计、日志清理和备份。
- [故障排查](troubleshooting.md)：常见错误、排查步骤和退出码。

## 运行要求

- 使用 V2Ray 5.60.1 或更高版本。
- 服务端 tunnel 入口应通过 TLS 保护；生产环境建议在 Nginx 或其他反向代理上终止 TLS，再把 `/tunnel` 转发到本机专用入口。
- 服务端入站、Nginx 和防火墙只需暴露 `/tunnel` 入口，不需要暴露内部服务端口。
- 客户端需要能访问服务端的 tunnel 入口，并能够访问本机或内网的 expose 目标。

## 安全提示

- `authKeyFile` 和 `authKeyPreviousFile` 文件不能对 group/others 可读，服务端会拒绝权限过宽的密钥文件。
- pair token 是 bearer token；一旦泄漏，在有效期内可能被重放。应使用较短有效期、及时撤销，并通过 TLS 保护入口。
- 生产环境的告警 Webhook 默认要求 HTTPS；只有显式允许时才可使用 HTTP。
- MCP 桥默认处于只读模式；需要修改配置或撤销节点时，必须显式传入 `-allow-mutations`。
- 管理命令（`tunnel-admin`）会写入审计日志；审计失败会在 JSON 中返回 `auditError` 并设置非零退出码。
- 完整的安全边界和运维建议见[运维手册](operations.md#安全基线)。

## 版本说明

本手册对应 V2Ray 5.60.1。服务端 token 格式与 5.59.0 兼容；5.60.0 增加了 authKey 文件化、密钥轮换、告警、MCP、管理审计和更多状态指标；5.60.1 修正了客户端 firstByte 指标。具体配置变更见 [5.60.0 升级注意事项](operations.md#升级到-5600)。
