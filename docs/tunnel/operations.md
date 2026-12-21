# Tunnel 运维手册

本文档说明 tunnel 的部署、密钥轮换、访问控制、告警、审计、备份和升级流程，以及当前实现的安全边界。

## 安全基线

部署 tunnel 时至少满足以下要求：

- 使用 TLS 保护公网入口；服务端专用入口建议只监听 `127.0.0.1`，由 Nginx 终止 TLS。
- `authKeyFile` 和 `authKeyPreviousFile` 使用 `0600` 权限；服务端会拒绝 group/others 可访问的密钥文件。
- 服务端配置、客户端配置、状态文件、事件日志、指标历史和审计日志使用 `0600` 权限。
- 为 `/tunnel` 入口配置 Nginx 速率限制。
- pair token 使用合理有效期，设备丢失或停用时及时撤销。
- 服务端启用 `aclFile` 和 `revocationFile` 后，定期检查文件内容。
- 生产环境的告警 Webhook 使用 HTTPS，并配置 HMAC 签名验证或自定义鉴权头。
- MCP Agent 默认只读；需要管理权限时显式启用 `-allow-mutations`，并限制 SSH/sudo 权限。
- 对 `/etc/v2ray`、`/var/log/v2ray`、`/var/lib/v2ray` 和客户端配置目录做好权限与备份管理。
- 定期轮换 authKey；不要长期保留 `authKeyPrevious` 或旧密钥文件中的 key。

## 初始部署

### 1. 安装 V2Ray 5.60.1

确认二进制版本：

```bash
v2ray version
```

### 2. 创建目录和密钥文件

```bash
sudo install -d -m 700 /etc/v2ray /var/lib/v2ray /var/log/v2ray
v2ray tunnel-token -gen-key | sudo tee /etc/v2ray/tunnel-auth.key > /dev/null
sudo chmod 600 /etc/v2ray/tunnel-auth.key
sudo touch /etc/v2ray/tunnel-revoked /etc/v2ray/tunnel-acl /etc/v2ray/tunnel-alert-silence
sudo chmod 600 /etc/v2ray/tunnel-revoked /etc/v2ray/tunnel-acl /etc/v2ray/tunnel-alert-silence
```

### 3. 服务端配置

在现有服务端配置中增加以下内容，不要覆盖主代理已有配置：

- 专用 VMess WebSocket 入站 `tunnel-in`；
- 指向应用标签 `tunnel` 的路由规则；
- `tunnel` 服务端配置块，主密钥使用 `authKeyFile`。

完整字段见[服务端字段](configuration.md#服务端字段)，可用配置见[服务端配置示例](configuration.md#服务端配置示例)。

修改前备份配置并校验：

```bash
sudo cp -a /etc/v2ray/config.json /etc/v2ray/config.json.bak-$(date +%Y%m%d-%H%M%S)
sudo v2ray test -config /etc/v2ray/config.json
sudo systemctl restart v2ray
sudo systemctl show v2ray -p ActiveState,SubState,NRestarts
```

如果 service 没有配置 geoip/geosite 资源路径，`v2ray test` 可能需要指定 `V2RAY_LOCATION_ASSET`，具体路径以服务端实际安装位置为准。

### 4. 配置 Nginx 入口

生产环境可以在 Nginx 上终止 TLS，并把 `/tunnel` 转发到本机专用入口。示例：

```nginx
limit_req_zone $binary_remote_addr zone=tunnel_req:10m rate=20r/s;

location = /tunnel {
    limit_req zone=tunnel_req burst=40 nodelay;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
    proxy_set_header Host $host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_pass http://127.0.0.1:8888;
}
```

完成后执行 `nginx -t` 和 `systemctl reload nginx`。

### 5. 生成并分发客户端配置

准备设备 spec 后执行：

```bash
V2RAY_TUNNEL_AUTH_KEY="$(sudo cat /etc/v2ray/tunnel-auth.key)" v2ray tunnel-config --spec devices.json --out ./clients --tunnel-uuid <TUNNEL_UUID> --reconcile --json
```

`tunnel-config` 当前通过 `-auth-key` 或 `V2RAY_TUNNEL_AUTH_KEY` 读取 authKey，不支持 `-auth-key-file`。

分发给设备前确认：

- 客户端配置文件权限为 `0600`；
- 不把 `manifest.json` 当作密钥文件；
- 不通过不受保护的渠道传输包含 token 的客户端配置；
- 多设备场景按设备拆分文件，不要把同一批配置复制给不同设备。

### 6. 上线验证

服务端：

```bash
v2ray tunnel-status -file /var/lib/v2ray/tunnel-status.json -json
v2ray tunnel-doctor -config /etc/v2ray/config.json -json
```

客户端：

```bash
v2ray tunnel-status -file /run/v2ray/tunnel-status.json -json
```

通过本地 forward 端口访问对端服务，并确认服务端状态中的 `streamMetrics` 和客户端状态中的 `totalStreams`、`bytesUp`、`bytesDown` 增加。

## 密钥轮换

服务端支持同时接受当前 key 和历史 key，因此可以在不立即中断旧 token 的情况下降级过渡。

### 轮换步骤

1. 生成新 key：

   ```bash
   v2ray tunnel-token -gen-key > /tmp/tunnel-auth-new.key
   sudo install -m 600 /tmp/tunnel-auth-new.key /etc/v2ray/tunnel-auth.key.new
   ```

2. 把当前 key 保存为历史密钥：

   ```bash
   sudo cp -a /etc/v2ray/tunnel-auth.key /etc/v2ray/tunnel-auth-previous.key
   sudo chmod 600 /etc/v2ray/tunnel-auth-previous.key
   sudo mv /etc/v2ray/tunnel-auth.key.new /etc/v2ray/tunnel-auth.key
   sudo chmod 600 /etc/v2ray/tunnel-auth.key
   ```

3. 配置：

   ```json
   "authKeyFile": "/etc/v2ray/tunnel-auth.key",
   "authKeyPreviousFile": "/etc/v2ray/tunnel-auth-previous.key"
   ```

4. 重启服务端，确认旧客户端仍然可以连接；
5. 使用新 key 重新生成或重新签发客户端 token；
6. 全部客户端切换完成后，从 `authKeyPreviousFile` 中移除旧 key，重启服务端。

注意：

- 密钥文件只在服务端启动时读取一次；修改后需要重启；
- 已经建立的连接不会因为旧 key 被移除而断开，直到连接断开或 token 过期后重新验证；
- `authKeyPrevious` 数组仍可用于临时轮换，但长期建议使用 `authKeyPreviousFile`，避免旧 key 留在 JSON 配置和备份中；
- 不建议把轮换前的备份继续留在可被低权限用户读取的位置。

## 撤销与 ACL

### 撤销节点

```bash
sudo v2ray tunnel-admin revoke -pair customer-a -node gateway-1 -json
sudo v2ray tunnel-admin unrevoke -pair customer-a -node gateway-1 -json
sudo v2ray tunnel-admin list -json
```

- 修改后服务端约 2 秒内重新读取文件；
- 已被撤销节点的新连接会被拒绝；
- 已建立的对端 worker 会在清理周期内关闭；
- 撤销不会删除客户端配置文件或 token，只是服务端拒绝；
- 每次实际修改都会生成备份文件和审计记录。

### 设置服务白名单

```bash
sudo v2ray tunnel-admin acl-set -pair customer-a -node gateway-1 -services ssh,web -json
sudo v2ray tunnel-admin acl-remove -pair customer-a -node gateway-1 -json
```

规则说明：

- 第一个 `*` 或逗号列表表示允许的 service；
- 没有为某节点配置 ACL 时，默认允许所有 service；
- ACL 按发送方节点生效；它不限制 provider 节点暴露什么服务；
- 使用 `-dry-run` 可以只预览变化，不写入文件。

## 告警和静默

### 配置 Webhook

```json
"alertWebhook": "https://alerts.example.com/hook",
"alertThreshold": 3,
"alertMinIntervalSeconds": 60,
"alertWebhookSecret": "<shared-secret>",
"alertWebhookHeaders": {
  "Authorization": "Bearer <token>"
},
"alertSilenceFile": "/etc/v2ray/tunnel-alert-silence"
```

- Webhook 默认必须是 HTTPS；HTTP 需要显式设置 `alertWebhookAllowInsecureHTTP: true`；
- 配置 `alertWebhookSecret` 时，请求头 `X-V2Ray-Signature` 的值为 `sha256=<hex HMAC-SHA256(raw-body)>`；
- 签名验证应使用原始请求体，不要先解析再重新序列化；
- 相同告警在规定间隔内只发送一次；
- 相同告警可配置连续出现阈值，默认 1 次；
- 网络错误和 5xx 最多尝试 3 次（含首次），4xx 不重试；
- 告警状态保存在内存中，进程重启后不会保留未发送的通知；
- 恢复事件发送 `action: "resolved"`；静默期间的恢复会被静默清除，不补发。

### 静默规则

```text
# pairId nodeId service code [until]
customer-a gateway-1 web peer_offline
* * * acl_denied 2030-01-01T00:00:00Z
```

使用 `tunnel-doctor` 可以检查静默文件中的有效、过期和非法规则：

```bash
v2ray tunnel-doctor -config /etc/v2ray/config.json -json
```

## 审计和备份

### 管理审计

默认审计文件：`/var/log/v2ray/tunnel-admin-audit.jsonl`，权限 `0600`。

每条记录包含：

```json
{
  "time": "2026-12-21T01:00:00Z",
  "actor": "root",
  "host": "server-01",
  "action": "revoke",
  "file": "/etc/v2ray/tunnel-revoked",
  "pairId": "customer-a",
  "nodeId": "gateway-1",
  "changed": true,
  "backup": "/etc/v2ray/tunnel-revoked.bak-..."
}
```

如果审计日志写入失败：

- 修改已经完成，不会自动回滚；
- JSON 输出 `ok: false` 并包含 `auditError`；
- 进程返回非零退出码；
- 应立即检查 `/var/log/v2ray` 权限和磁盘空间。

### 配置备份

- 服务端配置更新前人工备份；
- `tunnel-admin` 每次实际修改前自动备份到 `<file>.bak-<timestamp>`；
- `tunnel-config -reconcile` 删除旧配置前改为重命名为 `.bak-<timestamp>`；
- 客户端配置包含 token，备份和分发时使用 `0600` 权限。

## 状态、事件历史和指标历史

### 文件位置和权限

| 文件 | 默认路径 | 权限 | 更新频率 |
|---|---|---|---|
| 服务端状态 | `/var/lib/v2ray/tunnel-status.json` | `0600` | 约 2 秒 |
| 客户端状态 | `/run/v2ray/tunnel-status.json` | `0600` | 约 2 秒 |
| 事件日志 | `/var/log/v2ray/tunnel-events.jsonl` | `0600` | 事件触发时 |
| 指标历史 | `/var/log/v2ray/tunnel-metrics.jsonl` | `0600` | 每 60 秒 |
| 管理审计 | `/var/log/v2ray/tunnel-admin-audit.jsonl` | `0600` | 管理操作时 |

事件日志和指标历史按 10 MiB 轮转，保留 `.1`、`.2`、`.3` 三个备份。`eventLogRetentionDays` 和 `metricsHistoryRetentionDays` 配置按天清理；设置为 `0` 时只轮转不按时间删除。

### 指标查询

```bash
v2ray tunnel-metrics -since 1h -json
v2ray tunnel-metrics -aggregate hour -json
v2ray tunnel-metrics -aggregate day -json
```

指标方向：`bytesUp` 表示客户端发送方向或服务端 forward 发送方向；`bytesDown` 表示接收方向。

客户端首字节延迟统计只对 forward 流计算：TCP 从建立本地 forward 连接后开始计时，在收到第一段远端数据时记录；UDP 从建立转发会话后开始计时，在收到第一个响应数据报时记录。该指标包含完整的隧道转发路径，以及本地程序发送首个请求前的等待时间。

## MCP 使用和权限

默认只读：

```bash
v2ray tunnel-mcp
```

需要管理工具时：

```bash
v2ray tunnel-mcp -allow-mutations
```

远程设备：

```bash
v2ray tunnel-mcp -ssh user@host -sudo
```

- 默认使用 SSH 密钥认证和 `StrictHostKeyChecking=yes`；
- 首次连接前先通过正常 `ssh` 流程确认主机密钥；
- 使用 `-sudo` 时远端依赖无密码 sudo；
- 只读模式只允许默认状态文件、默认指标历史和默认撤销/ACL 文件路径；
- `tunnel_config` 不支持 `-ssh`，因为 authKey 和 tunnel UUID 通过环境变量传递；
- 远程使用建议为 Agent 配置独立 SSH 用户和受限 sudo 权限。

MCP resources：`tunnel://status`、`tunnel://metrics/history`。

## 升级到 5.60.0

5.60.1 相对 5.60.0 仅修正客户端 firstByte 指标，不引入配置变更；以下为 5.60.0 的配置升级注意事项。

升级前确认：

1. 备份 `/etc/v2ray/config.json`、`/usr/local/v2ray/v2ray`、客户端配置和密钥文件；
2. 确认 authKey 文件权限为 `0600`；
3. 确认运行账户可以写状态文件和日志文件；
4. 如果使用 MCP 自动化，给修改类调用加上 `-allow-mutations`；
5. 如果使用 HTTP Webhook，评估是否继续使用；继续使用需要显式配置 `alertWebhookAllowInsecureHTTP: true`，生产建议改为 HTTPS；
6. 5.60.0 服务端会以 `0600` 写状态文件，原来直接读取该文件的非特权工具需要相应调整。

兼容性：

- 5.60.0 服务端继续接受 5.59.0 格式的 pair token；
- tunnel 协议握手版本和 token 格式没有变化；
- 新增配置字段不影响旧客户端；
- 新生成的重点字段包括 statusFile、事件日志、指标历史和 Webhook 配置，旧配置需要手动添加。

## 当前限制和残余风险

1. **Token 重放**：pair token 是 bearer token，在有效期内被截获后可能被重放。当前通过 TLS、较短 TTL 和撤销控制风险；彻底解决需要挑战响应、mTLS 或通道绑定，属于协议级改造。
2. **密钥文件只在启动时读取**：`authKeyFile`、`authKeyPreviousFile` 修改后需要重启；正在运行的连接不会因为旧 key 被移除而立即断开。
3. **审计失败不回滚**：`tunnel-admin` 已写入的变更不会因审计日志失败而自动恢复；需要根据 `auditError` 和备份人工处理。
4. **告警不持久化**：告警发送状态、重试队列都在进程内，重启后丢失；当前不保证 Webhook 投递成功，只做有限次重试。
5. **告警状态上限**：告警 key 状态有数量上限；未认证的错误不会携带任意 token 中的 pair/node 身份，并且认证失败日志会限速，避免无限增长和日志放大。
6. **UDP 仅支持固定目标**：支持 `network: "udp"` 的 expose/forward，但 RTSP 动态 RTP/RTCP 端口需要额外的 ALG 或专门代理，不在当前通用 tunnel 范围内。
7. **ACL 是按发送方的 service 白名单**：当前不支持同一节点针对不同 peer 的不同 service 规则。
8. **Unix/Windows 差异**：密钥文件权限检查在 Windows 上跳过；管理文件的 advisory 文件锁在 Unix 上生效，Windows 上当前为 no-op。
9. **MCP 只读不是文件系统沙箱**：只读模式限制降低误操作，不能替代操作系统权限隔离；不要在受信任环境外使用高权限 MCP。
10. **没有服务端 Web 管理 API**：管理通过本地文件、CLI、SSH 和 MCP 完成，不开放公网管理端口。
