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

// Config 定义单个 RPC 实例的配置。TLSDir 非空启用双向 TLS，空时本机监听明文 gRPC。
type Config struct {
 Name string
 Group string // 可选服务器组
 Addr string
 PortRange string
 AdvertiseAddr string
 Redis *RedisConfig
 TLSDir string // 可选，独立的本机双向 TLS 证书目录，启动时自动生成或加载
 RequireTLS bool // 可选，禁止出站连接无证书指纹的服务器
 SendTimeout time.Duration
 MaxDataBytes int
 RegistryKey string
}
// RedisConfig 用于由本库创建 Redis 实例。
type RedisConfig struct { Addr string; Password string; DB int }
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
// WithRedisClient 复用现有 Redis，Close 不关闭外部实例。
func WithRedisClient(c redis.UniversalClient) Option { return func(o *options){o.redis=c} }
// WithRegistry 使用自定义服务发现，不依赖 Redis。
func WithRegistry(r Registry) Option {return func(o *options){o.registry=r}}
func WithLogger(l *slog.Logger) Option {return func(o *options){o.logger=l}}

func normalize(c Config)(Config,error){
 c.Name=strings.TrimSpace(c.Name);c.Group=strings.TrimSpace(c.Group); c.Addr=strings.TrimSpace(c.Addr);c.PortRange=strings.TrimSpace(c.PortRange);c.AdvertiseAddr=strings.TrimSpace(c.AdvertiseAddr)
 if c.Name==""{return c,errors.New("服务器名称不能为空")}
 if c.Addr==""&&c.PortRange==""{return c,errors.New("必须配置 Addr 或 PortRange")}
 c.TLSDir=strings.TrimSpace(c.TLSDir)
 if c.SendTimeout<=0{c.SendTimeout=10*time.Second}
 if c.MaxDataBytes<=0{c.MaxDataBytes=1024*1024}
 if c.MaxDataBytes>64*1024*1024{return c,fmt.Errorf("MaxDataBytes 不能超过 64MB")}
 if c.RegistryKey==""{c.RegistryKey="zrpc:servers"}
 if c.Redis!=nil{r:=*c.Redis;c.Redis=&r}
 return c,nil
}
