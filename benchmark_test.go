package zrpc

import (
 "bytes"
 "context"
 "fmt"
 "runtime"
 "sync"
 "testing"
 "time"
 "os"
 "sort"

 "github.com/redis/go-redis/v9"

 "github.com/nanxiangwanwan/zrpc/pb"
)

// BenchmarkThroughput 测试预热后的真实 TCP RPC 往返，固定并发数。
// 所有请求都通过 Send，服务端原样返回消息体。
func BenchmarkThroughput(b *testing.B) {
 for _, tlsEnabled := range []bool{false,true} {
 for _, size := range []int{64,1024,10240} {
  for _, concurrency := range []int{1,10,100,1000} {
   b.Run(fmt.Sprintf("tls=%t/bytes=%d/concurrency=%d",tlsEnabled,size,concurrency),func(b *testing.B){
    registry:=benchmarkRegistry(b)
    newNode:=func(name string)*RPC{
     r,err:=New(Config{Name:name,Addr:"127.0.0.1:0",TLS:tlsEnabled,SendTimeout:10*time.Second},WithRegistry(registry))
     if err!=nil{b.Fatal(err)}
     b.Cleanup(func(){if err:=r.Close();err!=nil{b.Error(err)}})
     if err:=r.Start();err!=nil{b.Fatal(err)}
     return r
    }
    server:=newNode("bench-server")
    client:=newNode("bench-client")
    if err:=server.On("echo",func(_ context.Context,req *pb.SendMessageRequest)(*pb.SendMessageResponse,error){
     return &pb.SendMessageResponse{Code:CodeSuccess,Data:req.Data},nil
    });err!=nil{b.Fatal(err)}
    payload:=bytes.Repeat([]byte{42},size)
    if res:=client.Send("bench-server","echo",payload);res.Code!=CodeSuccess||!bytes.Equal(res.Data,payload){b.Fatalf("预热失败: %s",res.Msg)}
    type result struct {success,failed int; total time.Duration}
    results:=make([]result,concurrency)
    start:=make(chan struct{})
    var wg sync.WaitGroup
    wg.Add(concurrency)
    for w:=0;w<concurrency;w++{
     go func(w int){
      defer wg.Done()
      <-start
      var v result
      for i:=w;i<b.N;i+=concurrency{
       t:=time.Now()
       res:=client.Send("bench-server","echo",payload)
       v.total+=time.Since(t)
       if res.Code==CodeSuccess&&bytes.Equal(res.Data,payload){v.success++}else{v.failed++}
      }
      results[w]=v
     }(w)
    }
    b.ReportAllocs()
    b.SetBytes(int64(size))
    b.ResetTimer()
    close(start)
    wg.Wait()
    b.StopTimer()
    elapsed:=b.Elapsed()
    var success,failed int
    var total time.Duration
    for _,v:=range results{success+=v.success;failed+=v.failed;total+=v.total}
    if elapsed>0{b.ReportMetric(float64(success)/elapsed.Seconds(),"success/s")}
    if b.N>0{
     b.ReportMetric(float64(total.Nanoseconds())/float64(b.N)/1000,"mean_us")
     b.ReportMetric(100*float64(failed)/float64(b.N),"failed_pct")
    }
    b.ReportMetric(float64(runtime.GOMAXPROCS(0)),"gomaxprocs")
    if failed>0{b.Errorf("失败 %d/%d",failed,b.N)}
   })
  }
 }
}
}

// benchmarkRegistry uses a real Redis instance in CI; local runs can use memory.
func benchmarkRegistry(b *testing.B) Registry {
 addr:=os.Getenv("ZRPC_BENCH_REDIS")
 if addr==""{return NewMemoryRegistry()}
 client:=redis.NewClient(&redis.Options{Addr:addr,PoolSize:128})
 key:=fmt.Sprintf("zrpc:bench:%d",time.Now().UnixNano())
 ctx,cancel:=context.WithTimeout(context.Background(),5*time.Second)
 defer cancel()
 if err:=client.Ping(ctx).Err();err!=nil{_ = client.Close();b.Fatal(err)}
 b.Cleanup(func(){
  ctx,cancel:=context.WithTimeout(context.Background(),5*time.Second);defer cancel()
  if err:=client.Del(ctx,key).Err();err!=nil{b.Error(err)}
  if err:=client.Close();err!=nil{b.Error(err)}
 })
 return NewRedisRegistry(client,key)
}

// BenchmarkNewConnections measures real TCP establishment, registry discovery,
// TLS handshake (if enabled), zrpc sign authentication, and first echo.
// Independent pre-started client identities avoid same-name session eviction.
// Each iteration opens a fresh channel; identity generation is outside timing.
// Close is included in throughput, but excluded from reported request latency.
func BenchmarkNewConnections(b *testing.B){
 for _,enabled:=range []bool{false,true}{
  for _,concurrency:=range []int{1,10,100,1000}{
   b.Run(fmt.Sprintf("tls=%t/concurrency=%d",enabled,concurrency),func(b *testing.B){
    registry:=benchmarkRegistry(b)
    startNode:=func(name string)*RPC{
     r,err:=New(Config{Name:name,Addr:"127.0.0.1:0",TLS:enabled,SendTimeout:20*time.Second},WithRegistry(registry))
     if err!=nil{b.Fatal(err)}
     b.Cleanup(func(){if err:=r.Close();err!=nil{b.Error(err)}})
     if err:=r.Start();err!=nil{b.Fatal(err)}
     return r
    }
    server:=startNode("bench-server")
    if err:=server.On("echo",func(_ context.Context,req *pb.SendMessageRequest)(*pb.SendMessageResponse,error){
     return &pb.SendMessageResponse{Code:CodeSuccess,Data:req.Data},nil
    });err!=nil{b.Fatal(err)}
    workers:=min(concurrency,b.N)
    clients:=make([]*RPC,workers)
    for i:=range clients{clients[i]=startNode(fmt.Sprintf("bench-client-%d",i))}
    payload:=bytes.Repeat([]byte{42},64)
    type result struct{ success,failed int; total time.Duration; firstError string; samples []time.Duration }
    results:=make([]result,workers)
    start:=make(chan struct{})
    var wg sync.WaitGroup
    wg.Add(workers)
    for w:=0;w<workers;w++{
     go func(w int){
      defer wg.Done()
      <-start
      client:=clients[w]
      var v result
      for i:=w;i<b.N;i+=workers{
       t:=time.Now()
       res:=client.Send("bench-server","echo",payload)
       elapsed:=time.Since(t)
       v.total+=elapsed
       if res.Code==CodeSuccess&&bytes.Equal(res.Data,payload){v.success++;v.samples=append(v.samples,elapsed)}else{v.failed++;if v.firstError==""{v.firstError=res.Msg}}
       client.Disconnect("bench-server")
      }
      results[w]=v
     }(w)
    }
    b.ReportAllocs()
    b.ResetTimer()
    close(start)
    wg.Wait()
    b.StopTimer()
    var success,failed int
    var total time.Duration
    var samples []time.Duration
    firstError:=""
    for _,v:=range results{success+=v.success;failed+=v.failed;total+=v.total;samples=append(samples,v.samples...);if firstError==""{firstError=v.firstError}}
    if b.Elapsed()>0{b.ReportMetric(float64(success)/b.Elapsed().Seconds(),"connections/s")}
    if b.N>0{b.ReportMetric(float64(total.Nanoseconds())/float64(b.N)/1000,"mean_us");b.ReportMetric(100*float64(failed)/float64(b.N),"failed_pct")}
    b.ReportMetric(float64(workers),"workers")
    if len(samples)>0{
     sort.Slice(samples,func(i,j int)bool{return samples[i]<samples[j]})
     b.ReportMetric(float64(samples[(len(samples)-1)*95/100].Nanoseconds())/1000,"p95_us")
     b.ReportMetric(float64(samples[(len(samples)-1)*99/100].Nanoseconds())/1000,"p99_us")
    }
    if failed>0{b.Errorf("连接失败 %d/%d: %s",failed,b.N,firstError)}
   })
  }
 }
}
