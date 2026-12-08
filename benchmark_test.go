package zrpc

import (
 "bytes"
 "context"
 "fmt"
 "runtime"
 "sync"
 "testing"
 "time"

 "github.com/nanxiangwanwan/zrpc/pb"
)

// BenchmarkThroughput 测试预热后的真实 TCP RPC 往返，固定并发数。
// 所有请求都通过 Send，服务端原样返回消息体。
func BenchmarkThroughput(b *testing.B) {
 for _, size := range []int{64,1024,10240} {
  for _, concurrency := range []int{1,10,100,1000} {
   b.Run(fmt.Sprintf("bytes=%d/concurrency=%d",size,concurrency),func(b *testing.B){
    registry:=NewMemoryRegistry()
    newNode:=func(name string)*RPC{
     r,err:=New(Config{Name:name,Addr:"127.0.0.1:0",AESKey:[]byte("0123456789abcdef"),SendTimeout:10*time.Second},WithRegistry(registry))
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
