package zrpc

import (
 "context"
 "crypto/tls"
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

// Config 定义单个 RPC 实例的配置。AESKey 可为空；非空时必须为 16、24 或 32 字节。
type Config struct {
 Name string
 Group string // 可选服务器组
 Addr string
 PortRange string
 AdvertiseAddr string
 Redis *RedisConfig
 AESKey []byte // 可选，仅加密连接匹配消息及其响应
 SendTimeout time.Duration
 MaxDataBytes int
 RegistryKey string
}
// RedisConfig 用于由本库创建 Redis 实例。
type RedisConfig struct { Addr string; Password string; DB int }
// MessageHandler 业务事件处理器，data 保持原始二进制。
type MessageHandler func(context.Context,*pb.SendMessageRequest)(*pb.SendMessageResponse,error)
// AuthHandler 首次匹配的外部认证函数。默认返回 true；可自行实现 RSA。
type AuthHandler func(context.Context,*pb.SendMessageRequest) bool
// ConnectAuthHandler 为目标服务器动态生成非空匹配数据，仅认证时调用。
type ConnectAuthHandler func(server string) []byte

type options struct {
 redis redis.UniversalClient
 registry Registry
 serverTLS *tls.Config
 clientTLS *tls.Config
 logger *slog.Logger
}
type Option func(*options)
// WithRedisClient 复用现有 Redis，Close 不关闭外部实例。
func WithRedisClient(c redis.UniversalClient) Option { return func(o *options){o.redis=c} }
// WithRegistry 使用自定义服务发现，不依赖 Redis。
func WithRegistry(r Registry) Option {return func(o *options){o.registry=r}}
// WithTLS 可选 TLS 配置；公网部署必须使用可信 TLS 配置。
func WithTLS(server,client *tls.Config) Option {return func(o *options){if server!=nil{o.serverTLS=server.Clone()};if client!=nil{o.clientTLS=client.Clone()}}}
func WithLogger(l *slog.Logger) Option {return func(o *options){o.logger=l}}

func normalize(c Config)(Config,error){
 c.Name=strings.TrimSpace(c.Name);c.Group=strings.TrimSpace(c.Group); c.Addr=strings.TrimSpace(c.Addr);c.PortRange=strings.TrimSpace(c.PortRange);c.AdvertiseAddr=strings.TrimSpace(c.AdvertiseAddr)
 if c.Name==""{return c,errors.New("服务器名称不能为空")}
 if c.Addr==""&&c.PortRange==""{return c,errors.New("必须配置 Addr 或 PortRange")}
 if len(c.AESKey)!=0&&len(c.AESKey)!=16&&len(c.AESKey)!=24&&len(c.AESKey)!=32{return c,errors.New("AESKey 必须为空或为 16、24、32 字节")}
 c.AESKey=append([]byte(nil),c.AESKey...)
 if c.SendTimeout<=0{c.SendTimeout=10*time.Second}
 if c.MaxDataBytes<=0{c.MaxDataBytes=1024*1024}
 if c.MaxDataBytes>64*1024*1024{return c,fmt.Errorf("MaxDataBytes 不能超过 64MB")}
 if c.RegistryKey==""{c.RegistryKey="zrpc:servers"}
 if c.Redis!=nil{r:=*c.Redis;c.Redis=&r}
 return c,nil
}
