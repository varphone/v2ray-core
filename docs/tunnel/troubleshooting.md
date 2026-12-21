# Tunnel 故障排查

排查 tunnel 时，先判断问题属于哪一层：服务端配置和入口、客户端 token 和通道、服务暴露和服务访问、状态文件或权限，还是告警和日志。

## 先运行诊断

服务端：

```bash
v2ray tunnel-doctor -config /etc/v2ray/config.json -json
v2ray tunnel-status -file /var/lib/v2ray/tunnel-status.json -json
```

客户端：

```bash
v2ray tunnel-status -file /run/v2ray/tunnel-status.json -json
v2ray tunnel-doctor -config client.json -auth-key <AUTH_KEY> -json
```

诊断命令有 `error` 时返回码为 `1`；只有 `warning` 时返回码为 `0`。优先处理 error，再处理 warning。

## 服务端启动失败

### `tunnel authKey and authKeyFile cannot both be set`

服务端配置同时写了 `authKey` 和 `authKeyFile`。只保留一种；推荐保留 `authKeyFile`。

### `tunnel secret file must not be accessible by group or others`

密钥文件权限过宽。执行：

```bash
sudo chmod 600 /etc/v2ray/tunnel-auth.key /etc/v2ray/tunnel-auth-previous.key
```

然后重启服务端。

### `failed to read tunnel authKeyFile`

确认文件存在、运行用户可读、路径没有被错误拼写。文件只在启动时读取，修改后需要重启。

### `tunnel alertWebhook must use https`

Webhook 使用了 `http://`。将地址改为 `https://`。仅本地测试时可显式配置：

```json
"alertWebhookAllowInsecureHTTP": true
```

### `invalid tunnel alertWebhookHeaders`

请求头名称或值包含非法字符（例如冒号、换行）。请求头名称不能包含 `:` 或换行，值不能包含换行。

### `invalid previous tunnel authKey`

`authKeyPrevious` 或 `authKeyPreviousFile` 中包含无法解码的 key。检查 base64 内容，以及文件中是否混入注释外文本。

## 客户端连接失败

### `pair token expired` 或 `tunnel token rejected`

检查：

- 客户端 token 与服务端当前 authKey 或历史 key 是否匹配；
- 客户端和服务端系统时间是否接近；
- token 是否已经过期；
- 节点是否已撤销或 ACL 是否拒绝；
- 服务端 `tunnel-doctor` 的 `auth-key` 检查。

### 客户端状态一直显示 `reverseConnected: false` / `forwardConnected: false`

检查：

- 客户端 outbound 是否指向正确的服务端地址、端口和 `/tunnel` 路径；
- 服务端专用 VMess 入站是否启用，UUID 是否与客户端 outbound 一致；
- Nginx `/tunnel` 是否配置 WebSocket 升级头；
- 服务端路由是否把 `tunnel-in` 路由到 `tunnel`；
- 客户端配置里的 `outbound` 标签是否存在；
- `tunnel-doctor` 输出中是否有 outbound 或 token 错误。

客户端状态中的 `lastError` 和 `recentErrors` 会记录最近错误；服务端状态中的 `recentErrors` 也会记录拒绝原因。

### `tunnel peer is offline or ambiguous`

原因可能是：

- 对端节点还没有建立 reverse 通道；
- pair 中没有在线节点，或同时有多个可选节点但没有指定 `peer`；
- 对端节点 token 过期或被撤销。

处理：

- 增加 forward 的 `peer` 指定目标节点；
- 检查对端客户端是否在线；
- 查看服务端 `nodes` 数量和 `recentErrors`；
- 如果只允许一个对端，确保 pair 中只有一个在线的 target 节点。

### `tunnel service is not exposed`

forward 中的 `service` 与对端 expose 的 `name` 不一致，或对端 expose 配置未加载。检查双方配置中的服务名称。

### `tunnel service is not allowed for this node`

发送方节点的 ACL 拒绝了该 service。查看 `/etc/v2ray/tunnel-acl`，确认规则中的 `pairId`、`nodeId` 和 service 是否匹配。可先用 `tunnel-admin list -json` 查看解析结果。

### `tunnel node is revoked` / `node_revoked`

节点在 `/etc/v2ray/tunnel-revoked` 中。使用 `tunnel-admin unrevoke` 取消撤销，等待约 2 秒，然后让客户端重新连接。

### 客户端一直重连

查看客户端状态：

- `reconnects` 是否持续增加；
- `lastError` 或 `recentErrors` 中的具体错误；
- 服务端 `recentErrors` 和 `authFailures`；
- 客户端状态文件和事件日志是否能写入。

客户端退避上限为 10 秒，并带有随机抖动；短时间断线后通常会自动恢复。

## 服务访问失败

### forward 端口可以连接但没有数据

检查：

- 对端 expose 的 `target` 是否可访问；
- 对端客户端是否允许访问目标端口；
- 服务端是否为该 service 放行 ACL；
- 是否有防火墙、Nginx 或目标服务本身拒绝。

服务端状态中的 `streamMetrics` 应随连接增长 `total` 和 `bytesUp`/`bytesDown`；客户端状态中的 `totalStreams` 和 `bytesDown` 也会增长。

### 本地监听失败

检查 `listen` 是否被其他进程占用，端口是否被禁用，以及多 pair 配置中是否存在重复监听地址。配置生成器和服务端/客户端都会校验重复地址，但手工修改配置后仍需检查。

### UDP 服务不可用

- expose 和 forward 两边的 `network` 都要设置为 `udp`；
- 目标必须是固定 `host:port`；
- 客户端本地 UDP 会话有 256 个上限和 60 秒空闲回收；
- RTSP 动态 RTP/RTCP 端口不保证可用，建议使用 TCP interleaved 或单独规划固定端口。

## 状态文件问题

### `failed to read status file`

检查状态文件是否在配置的 `statusFile` 路径生成。服务端状态文件权限为 `0600`，非特权用户读取需要使用正确权限或 `sudo`。

### `status is stale` / `stale: true`

状态文件超过 30 秒没有更新。检查 V2Ray 进程是否运行、状态文件路径是否可写，以及配置中的 `statusFile` 是否与查看路径一致。

客户端状态默认路径是 `/run/v2ray/tunnel-status.json`，服务端默认路径是 `/var/lib/v2ray/tunnel-status.json`，二者不同。

## 配置生成器问题

### `output files exist (use -force or -reconcile)`

目标文件已经存在。先用 `-dry-run -json` 确认动作：

```bash
v2ray tunnel-config --spec devices.json --out ./clients --dry-run --json
```

需要更新时使用 `-reconcile`（复用有效 token，只改变化部分）或 `-force`（全部重写）。

### 生成配置后 `v2ray test` 失败

先确认服务端/客户端二进制版本一致，再运行 `tunnel-doctor`。`v2ray test` 需要 geoip/geosite 资源；本地测试可设置 `V2RAY_LOCATION_ASSET` 到包含 `geoip.dat` 和 `geosite.dat` 的目录。

### 恢复旧配置

`-reconcile` 移除的旧配置保存在同目录的 `<file>.bak-<timestamp>`。核对后改名恢复，再更新 manifest 或重新运行生成器。

## 告警问题

### 没有收到 Webhook

检查：

- `alertWebhook` 是否配置且为 HTTPS；
- 是否被 `/etc/v2ray/tunnel-alert-silence` 静默；
- 错误是否达到 `alertThreshold`；
- 相同告警是否仍在 `alertMinIntervalSeconds` 内；
- 服务端/客户端状态文件或事件日志中是否记录了对应错误；
- 网络、DNS、证书和防火墙是否允许出站请求。

### 签名校验失败

接收端必须对**原始请求体字节**计算 HMAC-SHA256，并去掉 `sha256=` 前缀再比较。不要先解析 JSON 再重新序列化。

### 恢复通知缺失

只有先前成功发送过 `firing` 的告警才会发送 `resolved`。静默期间恢复会被静默清除，不会补发；认证失败类错误没有自动恢复信号。

## MCP 问题

### 工具列表只有只读工具

5.60.0 及以上默认只读。需要修改类工具时使用：

```bash
v2ray tunnel-mcp -allow-mutations
```

`-read-only` 优先级高于 `-allow-mutations`。

### `file path is not allowed in read-only mode`

只读模式限制了状态、指标、撤销和 ACL 文件路径。使用默认路径，或改用 `-allow-mutations` 并明确传入路径。

### SSH 主机密钥校验失败

先手动执行正常 SSH 连接确认主机密钥，再使用 MCP。临时允许首次连接：

```bash
v2ray tunnel-mcp -ssh user@host -ssh-strict-host-key=false
```

生产环境建议保持默认严格模式。

### 远端命令权限不足

管理 `/etc/v2ray` 文件需要远端 root 权限。确认远端配置了无密码 sudo，并使用 `-sudo`。

## 指标查询问题

- `tunnel-metrics` 默认只查最近的记录；使用 `-limit 0` 或 `-since` 扩大范围；
- 使用 `-aggregate` 时，第一次快照会以当前累计值计入时间桶；如果历史文件从运行中途开始，第一个桶可能偏大；
- 指标历史每分钟生成一条，短时间内的连接数变化不会立即体现在历史文件中；实时状态请看状态文件。

## 需要收集的诊断材料

提交问题前建议收集：

1. `v2ray version`；
2. `tunnel-doctor -config ... -json` 的脱敏输出；
3. 服务端和客户端状态 JSON（删除内部地址和业务信息后）；
4. 相关时间段的 `tunnel-events.jsonl`；
5. 服务端和客户端 V2Ray 日志；
6. 客户端生成的 `manifest.json`（不要发送客户端配置，因为其中包含 token）。
