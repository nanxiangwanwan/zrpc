package zrpc

import (
 "context"
 "errors"
 "fmt"
 "sync"

 "github.com/redis/go-redis/v9"
)

// Registry 服务发现接口，Redis 仅为其中一种实现。
// Unregister 必须比较当前地址，避免旧实例删除不同地址的新注册。
type Registry interface {
 Register(ctx context.Context,name,addr string) error
 Unregister(ctx context.Context,name,addr string) error
 Get(ctx context.Context,name string)(string,error)
 List(ctx context.Context)(map[string]string,error)
}

type redisRegistry struct {client redis.UniversalClient; key string}
func NewRedisRegistry(client redis.UniversalClient,key string) Registry {
 if key==""{key="zrpc:servers"}
 return &redisRegistry{client:client,key:key}
}
func(r *redisRegistry)Register(ctx context.Context,name,addr string)error{return r.client.HSet(ctx,r.key,name,addr).Err()}
func(r *redisRegistry)Unregister(ctx context.Context,name,addr string)error{
 return r.client.Eval(ctx,"if redis.call('HGET',KEYS[1],ARGV[1]) == ARGV[2] then return redis.call('HDEL',KEYS[1],ARGV[1]) end return 0",[]string{r.key},name,addr).Err()
}
func(r *redisRegistry)Get(ctx context.Context,name string)(string,error){
 a,err:=r.client.HGet(ctx,r.key,name).Result();if errors.Is(err,redis.Nil)||err==nil&&a==""{return "",fmt.Errorf("服务器未注册: %s",name)};return a,err
}
func(r *redisRegistry)List(ctx context.Context)(map[string]string,error){return r.client.HGetAll(ctx,r.key).Result()}

// MemoryRegistry 进程内注册中心，适合本地测试，不提供跨进程发现。
type MemoryRegistry struct {mu sync.RWMutex; entries map[string]string}
func NewMemoryRegistry()*MemoryRegistry{return &MemoryRegistry{entries:make(map[string]string)}}
func(r *MemoryRegistry)Register(_ context.Context,name,addr string)error{r.mu.Lock();defer r.mu.Unlock();if r.entries==nil{r.entries=make(map[string]string)};r.entries[name]=addr;return nil}
func(r *MemoryRegistry)Unregister(_ context.Context,name,addr string)error{r.mu.Lock();defer r.mu.Unlock();if r.entries[name]==addr{delete(r.entries,name)};return nil}
func(r *MemoryRegistry)Get(_ context.Context,name string)(string,error){r.mu.RLock();defer r.mu.RUnlock();a:=r.entries[name];if a==""{return "",fmt.Errorf("服务器未注册: %s",name)};return a,nil}
func(r *MemoryRegistry)List(_ context.Context)(map[string]string,error){r.mu.RLock();defer r.mu.RUnlock();out:=make(map[string]string,len(r.entries));for k,v:=range r.entries{out[k]=v};return out,nil}
