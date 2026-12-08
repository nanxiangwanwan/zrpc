package zrpc

import (
 "context"
 "errors"
 "sync"
 "sync/atomic"
 "testing"
 "time"
 "fmt"
 "os"

 "github.com/redis/go-redis/v9"

 "github.com/nanxiangwanwan/zrpc/pb"
)

func TestDuplicateServerStart(t *testing.T){
 reg:=NewMemoryRegistry()
 const n=20
 var wg sync.WaitGroup
 var success atomic.Int32
 nodes:=make([]*RPC,n)
 for i:=range nodes{
  r,e:=New(Config{Name:"duplicate",Addr:"127.0.0.1:0"},WithRegistry(reg));if e!=nil{t.Fatal(e)};nodes[i]=r
 }
 start:=make(chan struct{})
 for _,r:=range nodes{wg.Add(1);go func(r *RPC){defer wg.Done();<-start;e:=r.Start();if e==nil{success.Add(1)}else if !errors.Is(e,ErrDuplicateServer){t.Errorf("unexpected error: %v",e)}}(r)}
 close(start);wg.Wait()
 if success.Load()!=1{t.Fatalf("started %d",success.Load())}
 for _,r:=range nodes{if e:=r.Close();e!=nil{t.Error(e)}}
 if _,e:=reg.GetInfo(context.Background(),"duplicate");e==nil{t.Fatal("registration remains")}
}

func TestConcurrentFirstConnectSingleFlight(t *testing.T){
 reg:=&countingTLSRegistry{MemoryRegistry:NewMemoryRegistry()}
 start:=func(name string)*RPC{
  r,e:=New(Config{Name:name,Addr:"127.0.0.1:0",TLS:true},WithRegistry(reg));if e!=nil{t.Fatal(e)}
  if e=r.Start();e!=nil{t.Fatal(e)}
  t.Cleanup(func(){_ = r.Close()});return r
 }
 a:=start("a");b:=start("b")
 var auth atomic.Int32
 b.OnAuth(func(_ context.Context,_ *pb.SendMessageRequest)bool{auth.Add(1);time.Sleep(20*time.Millisecond);return true})
 var wg sync.WaitGroup
 ready:=make(chan struct{})
 for i:=0;i<1000;i++{wg.Add(1);go func(){defer wg.Done();<-ready;if _,e:=a.Ping("b");e!=nil{t.Error(e)}}()}
 close(ready);wg.Wait()
 if n:=reg.reads.Load();n!=2{t.Fatalf("expected two registry queries, got %d",n)}
 if n:=auth.Load();n!=1{t.Fatalf("expected one auth, got %d",n)}
}

func TestRedisRegistrationRecovery(t *testing.T){
 addr:=os.Getenv("ZRPC_BENCH_REDIS");if addr==""{t.Skip("requires Redis")}
 c:=redis.NewClient(&redis.Options{Addr:addr});defer c.Close()
 ctx:=context.Background()
 key:=fmt.Sprintf("zrpc:test:stability:%d",time.Now().UnixNano())
 defer c.Del(ctx,key)
 reg:=NewRedisRegistry(c,key)
 a,e:=New(Config{Name:"node",Addr:"127.0.0.1:0",TLS:true},WithRegistry(reg));if e!=nil{t.Fatal(e)}
 if e=a.Start();e!=nil{t.Fatal(e)};defer a.Close()
 b,e:=New(Config{Name:"node",Addr:"127.0.0.1:0",TLS:true},WithRegistry(reg));if e!=nil{t.Fatal(e)};defer b.Close()
 if e=b.Start();!errors.Is(e,ErrDuplicateServer){t.Fatalf("expected duplicate: %v",e)}
 old,e:=reg.GetInfo(ctx,"node");if e!=nil{t.Fatal(e)}
 if e=c.HDel(ctx,key,"node").Err();e!=nil{t.Fatal(e)}
 deadline:=time.Now().Add(12*time.Second)
 for{
  got,e:=reg.GetInfo(ctx,"node")
  if e==nil&&got==old{break}
  if time.Now().After(deadline){t.Fatalf("registration not restored: %v",e)}
  time.Sleep(50*time.Millisecond)
 }
 if e=a.Close();e!=nil{t.Fatal(e)}
 if c.HExists(ctx,key,"node").Val(){t.Fatal("registration not removed")}
 if e=b.Start();e!=nil{t.Fatal(e)}
 if e=b.Close();e!=nil{t.Fatal(e)}
}
