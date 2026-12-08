package zrpc

import (
 "context"
 "encoding/json"
 "errors"
 "fmt"
 "strings"
 "sync"

 "github.com/redis/go-redis/v9"
)

// ServerInfo 注册信息。Addr 是访问地址，StartTime 为 Unix 毫秒时间戳。
// 旧地址记录没有组及启动时间，分别返回空字符串和 0。
type ServerInfo struct {
 Name string `json:"name"`
 Group string `json:"group"`
 Addr string `json:"addr"`
 StartTime int64 `json:"startTime"`
 Fingerprint string `json:"fingerprint"` // SHA-256 证书指纹，空表示明文
 InstanceID string `json:"instanceId"` // 每次启动随机生成，用于注册归属检查
}

// ErrDuplicateServer 表示服务器名称已被占用。
var ErrDuplicateServer = errors.New("服务器名称已存在")

// Registry 服务发现接口。自定义旧实现可继续用于不分组的服务。
type Registry interface {
 Register(ctx context.Context,name,addr string) error
 Unregister(ctx context.Context,name,addr string) error
 Get(ctx context.Context,name string)(string,error)
 List(ctx context.Context)(map[string]string,error)
}

// InfoRegistry 支持完整注册信息。内置 Redis 和内存注册中心均支持。
// UnregisterInfo 必须比较完整注册记录，避免旧实例删除新的注册记录。
type InfoRegistry interface {
 Registry
 RegisterInfo(context.Context,ServerInfo) error
 UnregisterInfo(context.Context,ServerInfo) error
 GetInfo(context.Context,string)(ServerInfo,error)
 ListInfo(context.Context)([]ServerInfo,error)
}

func decodeServerInfo(name,value string)(ServerInfo,error){
 if value==""{return ServerInfo{},fmt.Errorf("服务器未注册: %s",name)}
 if strings.HasPrefix(strings.TrimSpace(value),"{"){
  var info ServerInfo
  if err:=json.Unmarshal([]byte(value),&info);err!=nil{return ServerInfo{},fmt.Errorf("服务器 %s 注册信息无效: %w",name,err)}
  if info.Name!=name||info.Addr==""{return ServerInfo{},fmt.Errorf("服务器 %s 注册信息无效",name)}
  return info,nil
 }
 return ServerInfo{Name:name,Addr:value},nil
}

func decodeServerList(entries map[string]string)([]ServerInfo,error){
 out:=make([]ServerInfo,0,len(entries))
 for name,value:=range entries{
  info,err:=decodeServerInfo(name,value);if err!=nil{return nil,err}
  out=append(out,info)
 }
 return out,nil
}

type redisRegistry struct {client redis.UniversalClient; key string}
func NewRedisRegistry(client redis.UniversalClient,key string) InfoRegistry {
 if key==""{key="zrpc:servers"}
 return &redisRegistry{client:client,key:key}
}
func(r *redisRegistry)Register(ctx context.Context,name,addr string)error{return r.RegisterInfo(ctx,ServerInfo{Name:name,Addr:addr})}
func(r *redisRegistry)RegisterInfo(ctx context.Context,info ServerInfo)error{
 b,err:=json.Marshal(info);if err!=nil{return err}
 // 原子拒绝同名；相同实例的重试和恢复是幂等的。
 n,err:=r.client.Eval(ctx,"local v=redis.call('HGET',KEYS[1],ARGV[1]); if not v then redis.call('HSET',KEYS[1],ARGV[1],ARGV[2]); return 1 end; if ARGV[3] ~= '' and v == ARGV[2] then return 1 end; return 0",[]string{r.key},info.Name,string(b),info.InstanceID).Int()
 if err!=nil{return err}
 if n==0{return fmt.Errorf("%w: %s",ErrDuplicateServer,info.Name)}
 return nil
}
func(r *redisRegistry)Unregister(ctx context.Context,name,addr string)error{
 // 兼容旧调用：原子比较地址。RPC 实例关闭使用更严格的 UnregisterInfo。
 return r.client.Eval(ctx,"local v=redis.call('HGET',KEYS[1],ARGV[1]); if not v then return 0 end; if v==ARGV[2] then return redis.call('HDEL',KEYS[1],ARGV[1]) end; local ok,d=pcall(cjson.decode,v); if ok and type(d)=='table' and d.addr==ARGV[2] then return redis.call('HDEL',KEYS[1],ARGV[1]) end; return 0",[]string{r.key},name,addr).Err()
}
func(r *redisRegistry)UnregisterInfo(ctx context.Context,info ServerInfo)error{
 b,err:=json.Marshal(info);if err!=nil{return err}
 return r.client.Eval(ctx,"if redis.call('HGET',KEYS[1],ARGV[1]) == ARGV[2] then return redis.call('HDEL',KEYS[1],ARGV[1]) end return 0",[]string{r.key},info.Name,string(b)).Err()
}
func(r *redisRegistry)GetInfo(ctx context.Context,name string)(ServerInfo,error){
 value,err:=r.client.HGet(ctx,r.key,name).Result()
 if errors.Is(err,redis.Nil){return ServerInfo{},fmt.Errorf("服务器未注册: %s",name)}
 if err!=nil{return ServerInfo{},err}
 return decodeServerInfo(name,value)
}
func(r *redisRegistry)ListInfo(ctx context.Context)([]ServerInfo,error){
 entries,err:=r.client.HGetAll(ctx,r.key).Result();if err!=nil{return nil,err}
 return decodeServerList(entries)
}
func(r *redisRegistry)Get(ctx context.Context,name string)(string,error){
 info,err:=r.GetInfo(ctx,name);return info.Addr,err
}
func(r *redisRegistry)List(ctx context.Context)(map[string]string,error){
 infos,err:=r.ListInfo(ctx);if err!=nil{return nil,err}
 out:=make(map[string]string,len(infos));for _,info:=range infos{out[info.Name]=info.Addr};return out,nil
}

// MemoryRegistry 进程内注册中心，适合本地测试。
type MemoryRegistry struct {mu sync.RWMutex; entries map[string]ServerInfo}
func NewMemoryRegistry()*MemoryRegistry{return &MemoryRegistry{entries:make(map[string]ServerInfo)}}
func(r *MemoryRegistry)Register(ctx context.Context,name,addr string)error{return r.RegisterInfo(ctx,ServerInfo{Name:name,Addr:addr})}
func(r *MemoryRegistry)RegisterInfo(_ context.Context,info ServerInfo)error{
 r.mu.Lock();defer r.mu.Unlock();if r.entries==nil{r.entries=make(map[string]ServerInfo)};if current,ok:=r.entries[info.Name];ok{if info.InstanceID!=""&&current==info{return nil};return fmt.Errorf("%w: %s",ErrDuplicateServer,info.Name)};r.entries[info.Name]=info;return nil
}
func(r *MemoryRegistry)Unregister(_ context.Context,name,addr string)error{
 r.mu.Lock();defer r.mu.Unlock();if info,ok:=r.entries[name];ok&&info.Addr==addr{delete(r.entries,name)};return nil
}
func(r *MemoryRegistry)UnregisterInfo(_ context.Context,info ServerInfo)error{
 r.mu.Lock();defer r.mu.Unlock();if current,ok:=r.entries[info.Name];ok&&current==info{delete(r.entries,info.Name)};return nil
}
func(r *MemoryRegistry)GetInfo(_ context.Context,name string)(ServerInfo,error){
 r.mu.RLock();defer r.mu.RUnlock();info,ok:=r.entries[name];if !ok||info.Addr==""{return ServerInfo{},fmt.Errorf("服务器未注册: %s",name)};return info,nil
}
func(r *MemoryRegistry)ListInfo(_ context.Context)([]ServerInfo,error){
 r.mu.RLock();defer r.mu.RUnlock();out:=make([]ServerInfo,0,len(r.entries));for _,info:=range r.entries{out=append(out,info)};return out,nil
}
func(r *MemoryRegistry)Get(ctx context.Context,name string)(string,error){info,err:=r.GetInfo(ctx,name);return info.Addr,err}
func(r *MemoryRegistry)List(ctx context.Context)(map[string]string,error){
 infos,err:=r.ListInfo(ctx);if err!=nil{return nil,err};out:=make(map[string]string,len(infos));for _,info:=range infos{out[info.Name]=info.Addr};return out,nil
}
