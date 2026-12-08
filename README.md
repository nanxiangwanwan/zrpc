# zrpc 1.0.0

独立 Go gRPC 事件通信库。参考原 RPC 模块的功能，重新实现，不依赖任何业务框架。Go 1.24。

## 安装

```bash
go get github.com/nanxiangwanwan/zrpc
```

## 启动

```go
rpc, err := zrpc.New(zrpc.Config{
    Name: "game",
    Group: "game", // 可选
    Addr: "0.0.0.0:1122",
    Redis: &zrpc.RedisConfig{Addr: "127.0.0.1:6379", DB: 0},
    TLSDir: "./cert/game", // 可选，自动生成证书并启用双向 TLS
    RequireTLS: true, // 推荐：禁止连接未启用 TLS 的目标
})
if err != nil { panic(err) }
// 双向 TLS 自动认证；无需注册 OnConnectAuth、OnAuth。
if err := rpc.On("hello", func(ctx context.Context, req *pb.SendMessageRequest) (*pb.SendMessageResponse, error) {
    return &pb.SendMessageResponse{Code: zrpc.CodeSuccess, Data: req.Data}, nil
}); err != nil { panic(err) }
if err := rpc.Start(); err != nil { panic(err) }
defer rpc.Close()
// 按业务生命周期保持进程运行
```

导入 context、github.com/nanxiangwanwan/zrpc 和 github.com/nanxiangwanwan/zrpc/pb。

已有 Redis 客户端：删除 Config.Redis，使用 zrpc.WithRedisClient(client)。
自定义服务发现：使用 zrpc.WithRegistry(registry)，例如进程内测试 NewMemoryRegistry()。
三种方式互斥。

## 地址

Addr 优先；端口 0 自动分配。Addr 为空时，PortRange（例如 10000-10100）选择局域网 IPv4 和可用端口。
0.0.0.0 或 :: 监听时自动注册局域网 IPv4。
AdvertiseAddr 可覆盖注册地址，端口 0 使用实际监听端口。公网 NAT 端口映射须自行配置。
Redis 默认 Hash zrpc:servers，字段为服务器名称，值为 JSON（name、group、addr、startTime、fingerprint，时间为 Unix 毫秒）。新版可以读取旧纯地址记录（组为空、启动时间为 0）；旧版无法读取新版 JSON，请协调升级。旧自定义 Registry 仍可用于不分组服务，但不提供组及启动时间；完整信息请实现 InfoRegistry。

## 通信

```go
result := rpc.Send("game", "hello", []byte("hello"))
if result.Code == zrpc.CodeSuccess {
    fmt.Println(string(result.Data))
}
```

SendContext 支持取消；Send 默认超时 10 秒。data 可为字符串、JSON、Protobuf 或其他二进制，但所有请求必须非空，包括匹配及 Ping。响应 data 允许为空。Ping 自动发送非空内容。
GetServers、Ping、PingAll、Disconnect 提供服务检测及主动断线。
系统事件 _zrpc.handshake、_zrpc.ping 不可覆盖。
CodeUnauthorized=2 保留给认证层，业务不能返回此错误码。

## 服务组与 Ping

```go
servers, err := rpc.GetServers() // []ServerInfo: Name, Group, Addr, StartTime, Fingerprint
names, err := rpc.GetServerNamesByGroup("game") // 名称排序
info, err := rpc.GetServerInfo("game-1")

rpc.OnPing(func(data map[string]string) {
    data["player"] = "online=100"
})
rpc.OnPing(func(data map[string]string) {
    data["battle"] = "active=20"
})
pong, err := rpc.Ping("game-1") // Time, Memory, Data
```

Group 默认空字符串；不存在的组返回空列表。Ping 每次创建独立 map，按注册顺序同步执行所有模块回调，重复 key 后写覆盖前写。回调必须快速执行，不得保留 map 或异步修改；不同 Ping 可能并发调用同一回调，模块共享状态自行同步。单个模块 panic 记录日志并继续，可能返回部分模块数据。Memory 为 Go 运行时信息（字节、GC 次数、goroutine 数），不是系统 RSS。Ping 响应结构与旧版不同，需升级调用端。查询返回已注册记录，不保证在线。

## 认证规则

1. 新连接调用 OnConnectAuth(server) 生成非空匹配数据，默认 []byte("connect")；外部证明封装在 data 中。
2. 认证 data 原样发送，不再使用内部 AES；目标启用 TLS 时，认证和全部业务消息由 gRPC TLS 保护。
3. 服务端检查非空数据、时间窗口；双向 TLS 模式下额外检查 RPC Server 名称与已经验证的客户端证书名称一致。可选 OnAuth 执行附加认证，默认 true。生成 32 字节随机 sign 并返回；客户端自动保存。
4. 后续业务消息只做当前连接的 sign 与 server 比较，不查询 Redis、不重复 AES/RSA。
5. 同名服务器新认证使旧令牌失效；ConnEnd 释放连接级会话。断网依靠 gRPC Keepalive 检测。
6. 仅在认证层明确拒绝、业务尚未执行时可重新匹配并重发一次。未知执行结果绝不自动重发。
7. 公网应配置 TLSDir 和 RequireTLS=true，并保护注册中心。双向 TLS 下无需额外认证回调；若有业务授权要求可注册 OnAuth。明文模式默认 true 不验证身份，非 TLS 传输会暴露数据及令牌。

## 自动 TLS

配置 TLSDir（每个服务实例独立目录）即可在 Start 时自动生成 ECDSA P-256 私钥和自签名证书，分别保存在 server.key、server.crt。证书有效期一年，启动时距离到期不足 30 天，或旧证书缺少客户端/服务端用途时，会使用原私钥自动续签。运行期间不热更新证书。证书丢失但私钥存在时可重新签发；私钥缺失但证书存在、证书损坏或身份不匹配时启动失败，不自动覆盖。

Redis 只记录公开的 SHA-256 完整证书指纹（64 位十六进制字符串），不会记录私钥。客户端首次连接时根据目标记录决定使用 TLS 1.3 或明文。双向 TLS 中，客户端查询目标注册信息，服务端按客户端证书名称查询注册信息；双方验证证书名称、指纹、有效期及用途，并由 TLS 验证私钥所有权。匹配时检查 Server 与证书名称一致。正常业务通信不查询注册中心。TLS 失败不降级。RequireTLS=true 禁止出站连接明文目标；TLSDir 非空才有本机证书，连接 TLS 目标必须先启动本机 RPC。没有 TLSDir 的节点只能连接明文目标。无需 CA 或人工生成命令。

Redis/InfoRegistry 是信任来源，必须限制写权限、保护访问链路和凭据；如果注册中心被篡改，指纹验证不再可靠。内置 Redis 注册中心允许同名覆盖，不能作为对不可信注册者的隔离边界。OnAuth 和 OnConnectAuth 是可选扩展；双向 TLS 默认已完成服务器身份认证，但业务级权限仍由业务方控制。旧版 Registry 不支持 TLS 元数据。已建立的连接不会因注册记录变化立即撤销；断线重新连接时再验证。

AESKey 与 WithTLS 已移除，由 TLSDir/RequireTLS 替代。匹配协议内部编码不兼容旧版，升级时请同步升级通信两端（旧单向 TLS 节点不兼容双向 TLS）。证书轮换或服务器重启后，旧客户端连接失效时重新获取注册信息。

## 第一版限制

- Redis Hash 正常退出时比较完整注册记录注销，异常宕机可能留下旧地址；暂未实现注册租约和 TTL。
- 以服务器名称作为唯一逻辑身份，不支持多个同名实例同时保持认证。
- 自动重连后由下一次发送触发认证；连接不可用时下次调用重新解析地址。
- 未实现异步队列、广播、负载均衡、自动业务重试。
- 证书在启动时自动管理，长期运行超过有效期需要安排重启续签；暂未实现热更新。

## 开发测试

```bash
go mod tidy
go test -race ./...
go vet ./...
```

协议源码位于 pb/message.proto，修改协议应使用 protoc 重新生成 Go 文件。
