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
    TLS: true, // 自动生成内存证书并启用双向 TLS，禁止明文出站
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

## 复用项目已有的 Redis 客户端（推荐已有 Redis 的项目使用）

如果业务项目已经初始化了 go-redis v9 客户端，不需要再创建一套 Redis 连接池。将已有客户端传入 WithRedisClient，Config.Redis 保持 nil。

以下是完整可运行的示例（把 redis.NewClient 部分替换为项目现有实例即可）：

```go
package main

import (
    "context"
    "log"
    "os"
    "os/signal"
    "syscall"

    "github.com/redis/go-redis/v9"
    "github.com/nanxiangwanwan/zrpc"
    "github.com/nanxiangwanwan/zrpc/pb"
)

func main() {
    // 项目已有 Redis 实例时，直接使用它，不要再次创建。
    redisClient := redis.NewClient(&redis.Options{
        Addr: "127.0.0.1:6379",
        Password: "",
        DB: 0,
    })
    defer redisClient.Close() // 由业务项目负责关闭 Redis。

    rpc, err := zrpc.New(zrpc.Config{
        Name: "game-1",
        Group: "game",
        Addr: "0.0.0.0:8001",
        TLS: true,
    }, zrpc.WithRedisClient(redisClient))
    if err != nil {
        log.Print(err)
        return
    }
    // 先关闭 RPC 再关闭 Redis，确保正常注销。
    defer func() {
        if err := rpc.Close(); err != nil {
            log.Printf("RPC 关闭失败: %v", err)
        }
    }()

    if err := rpc.On("hello", func(ctx context.Context, req *pb.SendMessageRequest) (*pb.SendMessageResponse, error) {
        return &pb.SendMessageResponse{Code: zrpc.CodeSuccess, Data: req.Data}, nil
    }); err != nil {
        log.Print(err)
        return
    }

    if err := rpc.Start(); err != nil {
        log.Printf("RPC 启动失败: %v", err)
        return
    }

    log.Printf("RPC 监听地址: %s，注册地址: %s", rpc.Addr(), rpc.AdvertiseAddr())

    ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
    defer stop()
    <-ctx.Done()
}
```

注意：

- WithRedisClient 接收 redis.UniversalClient，例如 *redis.Client 或 *redis.ClusterClient。
- Config.Redis、WithRedisClient、WithRegistry 必须且只能选择一种。
- RPC.Close() 自动关闭 RPC 连接、服务并清理本机 Redis 注册，但不会关闭外部 Redis 客户端。
- 外部 Redis 客户端的连接池、重试参数和生命周期由业务项目管理。
- 使用 Config.Redis 时则由 zrpc 创建、管理并关闭 Redis 客户端。
- 同一通信集群必须使用相同的 Redis 注册数据空间（Redis、DB、RegistryKey）。

## Config 完整配置说明

| 字段 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| Name | 是 | 无 | 服务器唯一名称，例如 game-1。同一注册 Hash 内已有同名记录则启动失败，Group 不影响唯一性。 |
| Group | 否 | 空字符串 | 逻辑分组，例如 game，供 GetServerNamesByGroup 查询。 |
| Addr | 二选一 | 空字符串 | 本机监听 IP:端口。非空时忽略 PortRange；端口 0 由系统分配。 |
| PortRange | 二选一 | 空字符串 | Addr 为空时自动选择局域网 IPv4 和范围内可用端口，如 10000-10100。 |
| AdvertiseAddr | 否 | 自动推导 | 其他服务器实际连接的注册地址，不改变监听地址。端口 0 使用实际监听端口。 |
| Redis | 三选一 | nil | 内部创建 Redis 的配置；已有实例通过 WithRedisClient 传入，自定义注册中心通过 WithRegistry 传入。 |
| TLS | 否 | false | true 启用双向 TLS 1.3，自动生成内存证书并拒绝明文连接；双方需一致。 |
| SendTimeout | 否 | 10 秒 | 单次发送超时上限，包含服务发现、连接认证、请求处理；内部注册等操作也使用此配置。使用 Go time.Duration，例如 3*time.Second。非正数使用默认值。 |
| MaxDataBytes | 否 | 1 MiB | 单条请求或响应 Data 字段最大字节数；最大 64 MiB，非正数使用默认值。 |
| RegistryKey | 否 | zrpc:servers | Redis 注册 Hash 键名。不同环境可使用不同键名；同一通信集群必须一致。 |

### RedisConfig 子配置

| 字段 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| Addr | 是 | 无 | Redis 的 IP 或域名加端口，例如 127.0.0.1:6379。 |
| Password | 否 | 空字符串 | Redis 密码。无密码时留空。 |
| DB | 否 | 0 | Redis 数据库编号。 |

### 地址配置场景

| 场景 | 配置示例 | 说明 |
| --- | --- | --- |
| 固定端口 | Addr: "0.0.0.0:8001" | 监听所有 IPv4 网卡，自动注册局域网 IP 和 8001 端口。 |
| 本机测试 | Addr: "127.0.0.1:8001" | 只监听本机回环地址，其他机器无法直接连接。 |
| 自动端口 | Addr: "0.0.0.0:0" | 由系统选择端口，并注册实际端口。 |
| 端口范围 | PortRange: "10000-10100" | Addr 留空，按顺序选取可用端口并绑定局域网 IPv4。 |
| 多网卡或 NAT | Addr: "0.0.0.0:8001", AdvertiseAddr: "10.0.0.8:9001" | 注册指定外部可达地址；需自行保证网络及端口映射可达。 |

普通部署只需要 Name、Addr（或 PortRange）以及一种 Redis/Registry 接入方式。Group、AdvertiseAddr、SendTimeout、MaxDataBytes、RegistryKey 均可省略；推荐显式开启 TLS。

## 地址

Addr 优先；端口 0 自动分配。Addr 为空时，PortRange（例如 10000-10100）选择局域网 IPv4 和可用端口。
0.0.0.0 或 :: 监听时自动注册局域网 IPv4。
AdvertiseAddr 可覆盖注册地址，端口 0 使用实际监听端口。公网 NAT 端口映射须自行配置。
Redis 默认 Hash zrpc:servers，字段为服务器名称，值为 JSON（name、group、addr、startTime、fingerprint、instanceId，时间为 Unix 毫秒）。新版可以读取旧纯地址记录（组为空、启动时间为 0）；旧版无法读取新版 JSON，请协调升级。自定义注册中心必须实现 InfoRegistry，并保证同名注册原子拒绝。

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
7. 公网应配置 TLS=true，并保护注册中心。双向 TLS 下无需额外认证回调；若有业务授权要求可注册 OnAuth。明文模式默认 true 不验证身份，非 TLS 传输会暴露数据及令牌。

## 自动 TLS

配置 TLS=true 即可在 Start 时生成独立 ECDSA P-256 私钥与自签名证书，证书在本次进程生命周期内使用，不设业务有效期，同时支持客户端及服务端认证。证书和私钥仅保存在进程内存，不创建目录或文件，不需要 CA、人工命令或外部密钥分发。每次启动生成新身份。

Redis 只记录公开的 SHA-256 完整证书指纹（64 位十六进制字符串），不保存证书或私钥。双方通过注册中心验证对端名称、指纹及用途，并由 TLS 验证私钥所有权。匹配时检查 Server 与客户端证书名称一致。正常业务通信不查询注册中心。

TLS=true 要求双向 TLS 1.3，拒绝所有明文入站及出站；TLS=false 使用明文通信，无法连接要求双向 TLS 的节点。TLS 验证失败不自动降级。TLS 节点需先 Start 再发出请求。OnAuth 和 OnConnectAuth 为可选扩展。

Redis/InfoRegistry 是信任来源，必须限制写权限、保护访问链路和凭据；如果注册中心被篡改，指纹验证不再可靠。内置 Redis 注册中心原子拒绝同名启动；随机 InstanceID 用于区分启动实例。同一实例恢复注册是幂等的。Redis 客户端自动重连及有限重试，运行中每 5 秒检查并恢复注册；归属冲突时关闭 RPC。共享 Redis 写权限仍是信任边界。业务级权限仍由业务方控制。已建立的连接不会因注册记录变化立即撤销；断线重新连接时再验证。已知旧传输断开后，下次发送重新查询最新地址及证书指纹；执行结果未知的请求不自动重发。

## 第一版限制

- Redis Hash 正常退出时先停止服务，再比较完整注册记录注销，不设 TTL 以避免网络分区期间同名启动。异常宕机残留记录需确认旧进程已停止后人工清除。
- 以服务器名称作为唯一逻辑身份，不支持多个同名实例同时保持认证。
- 自动重连后由下一次发送触发认证；连接不可用时下次调用重新解析地址。
- 未实现异步队列、广播、负载均衡、自动业务重试。
- 内存证书随进程生命周期使用，无定时轮换；重启生成新证书。

## 开发测试

```bash
go mod tidy
go test -race ./...
go vet ./...
```

协议源码位于 pb/message.proto，修改协议应使用 protoc 重新生成 Go 文件。
