package zrpc

import (
 "context"
 "runtime"
 "time"

 "github.com/nanxiangwanwan/zrpc/pb"
)

// MemoryInfo 为 Go 进程运行时信息，内存单位为字节，并非操作系统 RSS。
type MemoryInfo struct {
 Alloc uint64 `json:"alloc"`
 Sys uint64 `json:"sys"`
 HeapAlloc uint64 `json:"heapAlloc"`
 NumGC uint32 `json:"numGC"`
 NumGoroutine int `json:"numGoroutine"`
}

// Pong 为 Ping 返回信息。
type Pong struct {
 Time int64 `json:"time"`
 Memory MemoryInfo `json:"memory"`
 Data map[string]string `json:"data"`
}

// PingHandler 在当前 Ping 请求中同步填写模块数据。
// 每次 Ping 使用独立 map；不要保留 map 或异步修改。
// 多次 Ping 可以并发执行，模块自身的共享状态必须并发安全。
type PingHandler func(data map[string]string)

// OnPing 追加监听函数，按注册顺序执行；nil 忽略。
func(r *RPC)OnPing(h PingHandler){
 if h==nil{return}
 r.pingMu.Lock();r.pingHandlers=append(r.pingHandlers,h);r.pingMu.Unlock()
}

func(r *RPC)handlePing(ctx context.Context)*pb.SendMessageResponse{
 var m runtime.MemStats
 runtime.ReadMemStats(&m)
 pong:=Pong{Time:time.Now().UnixMilli(),Memory:MemoryInfo{Alloc:m.Alloc,Sys:m.Sys,HeapAlloc:m.HeapAlloc,NumGC:m.NumGC,NumGoroutine:runtime.NumGoroutine()},Data:make(map[string]string)}
 r.pingMu.RLock()
 handlers:=append([]PingHandler(nil),r.pingHandlers...)
 r.pingMu.RUnlock()
 for _,handler:=range handlers{
  if ctx.Err()!=nil{return failure(CodeTimeout,"Ping 已取消或超时")}
  // 单个模块 panic 不影响其他模块；异常写入日志。
  func(){
   defer func(){if v:=recover();v!=nil{r.logger.Error("Ping 模块处理异常","err",v)}}()
   handler(pong.Data)
  }()
 }
 if ctx.Err()!=nil{return failure(CodeTimeout,"Ping 已取消或超时")}
 out:=ResData(CodeSuccess,"pong",pong)
 if len(out.Data)>r.cfg.MaxDataBytes{return failure(CodeFailed,"Ping 响应数据过大")}
 return out
}
