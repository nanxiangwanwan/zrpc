package zrpc

import (
 "context"
 "errors"
 "fmt"
 "log/slog"
 "strings"
 "time"

 "github.com/redis/go-redis/v9"
 "github.com/nanxiangwanwan/zrpc/pb"
)

const Version = "1.0.0"
const (
 CodeSuccess int32 = 0
 CodeFailed int32 = 1
 CodeTimeout int32 = -1
 CodeUnauthorized int32 = 2
)
const (
 EventHandshake = "_zrpc.handshake"
 EventPing = "_zrpc.ping"
)

// Config 定义单个 RPC 实例的启动配置。
type Config struct {
 // Name 服务器唯一名称，必填，例如 game-1。相同注册中心内不能重名。
 Name string

 // Group 可选服务器分组，例如 game；默认空字符串。分组不改变 Name 的唯一性。
 Group string

 // Addr 本机 TCP 监听地址，例如 0.0.0.0:8001 或 127.0.0.1:8001。
 // 端口为 0 时由系统分配。非空时优先使用 Addr，忽略 PortRange。
 // Addr 与 PortRange 至少填写一个。
 Addr string

 // PortRange 自动选择本机局域网 IPv4 和可用端口，例如 10000-10100。
 // 仅在 Addr 为空时生效，从小到大尝试，默认不启用。
 PortRange string

 // AdvertiseAddr 注册到 Redis、供其他服务器连接的地址，例如 10.0.0.8:8001。
 // 默认根据监听地址推导；监听所有网卡时自动选择局域网 IPv4。
 // 指定端口 0 表示使用实际监听端口。适用于多网卡、容器和 NAT。
 // 仅修改注册地址，不改变本机监听地址，也不会自动建立端口映射。
 AdvertiseAddr string

 // Redis 由 zrpc 创建和管理 Redis 客户端时使用的配置。
 // 已有客户端时保持 nil，并通过 WithRedisClient(client) 传入。
 // Redis、WithRedisClient、WithRegistry 三种方式必须且只能选择一种。
 Redis *RedisConfig

 // TLS 是否启用双向 TLS 1.3 加密和证书身份认证，默认 false。
 // true 时自动生成内存证书和私钥，禁止明文入站和出站。
 // 通信双方均应启用 TLS；无需手动生成证书或配置认证回调。
 TLS bool

 // SendTimeout 单次 Send/SendContext 的超时上限，包含发现、连接、认证及业务请求。
 // 默认 10*time.Second；小于或等于 0 时使用默认值。
 // 调用者更短的 context 截止时间仍然有效。也用于注册等内部操作的超时。
 SendTimeout time.Duration

 // MaxDataBytes 单条 RPC 请求或响应 Data 字段的最大字节数，不是整个网络包大小。
 // 默认 1 MiB (1024*1024)，最大 64 MiB；小于或等于 0 时使用默认值。
 MaxDataBytes int

 // RegistryKey Redis 服务注册 Hash 的键名，默认 zrpc:servers。
 // 同一通信集群应使用相同 Redis、DB 和键名；不同键名可隔离环境。
 // Name 在同一 Hash 内唯一。自定义 WithRegistry 时由注册中心自行决定键名。
 RegistryKey string
}

// RedisConfig 用于由本库创建 Redis 实例。
type RedisConfig struct {
 // Addr Redis 服务地址，必填，例如 127.0.0.1:6379。
 Addr string

 // Password Redis 密码，无密码时留空。
 Password string

 // DB Redis 数据库编号，默认 0。
 DB int
}
// MessageHandler 业务事件处理器，data 保持原始二进制。
type MessageHandler func(context.Context,*pb.SendMessageRequest)(*pb.SendMessageResponse,error)
// AuthHandler 可选附加认证。双向 TLS 已验证客户端身份；明文模式默认不验证身份。
type AuthHandler func(context.Context,*pb.SendMessageRequest) bool
// ConnectAuthHandler 为目标服务器动态生成非空匹配数据，仅认证时调用。
type ConnectAuthHandler func(server string) []byte

type options struct {
 redis redis.UniversalClient
 registry Registry
 logger *slog.Logger
}
type Option func(*options)
// WithRedisClient 复用现有 redis.UniversalClient（单机、集群或哨兵客户端）。
// Config.Redis 必须为 nil。客户端的连接配置、重试策略和关闭由调用方负责；
// RPC.Close 只清理本机注册和 RPC 资源，不关闭外部 Redis 客户端。
func WithRedisClient(c redis.UniversalClient) Option { return func(o *options){o.redis=c} }
// WithRegistry 使用自定义服务发现，不依赖 Redis。
func WithRegistry(r Registry) Option {return func(o *options){o.registry=r}}
func WithLogger(l *slog.Logger) Option {return func(o *options){o.logger=l}}

func normalize(c Config)(Config,error){
 c.Name=strings.TrimSpace(c.Name);c.Group=strings.TrimSpace(c.Group); c.Addr=strings.TrimSpace(c.Addr);c.PortRange=strings.TrimSpace(c.PortRange);c.AdvertiseAddr=strings.TrimSpace(c.AdvertiseAddr)
 if c.Name==""{return c,errors.New("服务器名称不能为空")}
 if c.Addr==""&&c.PortRange==""{return c,errors.New("必须配置 Addr 或 PortRange")}
 if c.SendTimeout<=0{c.SendTimeout=10*time.Second}
 if c.MaxDataBytes<=0{c.MaxDataBytes=1024*1024}
 if c.MaxDataBytes>64*1024*1024{return c,fmt.Errorf("MaxDataBytes 不能超过 64MB")}
 if c.RegistryKey==""{c.RegistryKey="zrpc:servers"}
 if c.Redis!=nil{r:=*c.Redis;c.Redis=&r}
 return c,nil
}
