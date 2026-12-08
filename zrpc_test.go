package zrpc

import (
 "context"
 "sync"
 "sync/atomic"
 "testing"
 "time"

 "github.com/nanxiangwanwan/zrpc/pb"
 "google.golang.org/grpc"
 "google.golang.org/grpc/credentials/insecure"
 "google.golang.org/protobuf/proto"
)

func testRPC(t *testing.T,name string,registry Registry)*RPC{
 t.Helper();r,e:=New(Config{Name:name,Addr:"127.0.0.1:0",AESKey:[]byte("0123456789abcdef"),AuthData:[]byte("test"),SendTimeout:3*time.Second},WithRegistry(registry));if e!=nil{t.Fatal(e)};if e=r.Start();e!=nil{t.Fatal(e)};t.Cleanup(func(){if e:=r.Close();e!=nil{t.Error(e)}});return r
}
func TestProtocol(t *testing.T){
 in:=&pb.SendMessageRequest{Server:"game",Timestamp:123,Event:"test",Data:[]byte{0,1,2},Sign:"abc"};b,e:=proto.Marshal(in);if e!=nil{t.Fatal(e)};var out pb.SendMessageRequest;if e=proto.Unmarshal(b,&out);e!=nil||!proto.Equal(in,&out){t.Fatalf("roundtrip: %v %v",out.String(),e)}
}
func TestHandshakeConcurrentAndDisconnect(t *testing.T){
 reg:=NewMemoryRegistry();a:=testRPC(t,"a",reg);b:=testRPC(t,"b",reg)
 var count atomic.Int32
 b.OnAuth(func(_ context.Context,req *pb.SendMessageRequest)bool{count.Add(1);return string(req.Data)=="test"})
 if e:=b.On("echo",func(_ context.Context,q *pb.SendMessageRequest)(*pb.SendMessageResponse,error){return &pb.SendMessageResponse{Data:q.Data},nil});e!=nil{t.Fatal(e)}
 var wg sync.WaitGroup
 for i:=0;i<20;i++{wg.Add(1);go func(){defer wg.Done();v:=a.Send("b","echo",[]byte("ok"));if v.Code!=0||string(v.Data)!="ok"{t.Errorf("send: %v",v)}}()}
 wg.Wait();if count.Load()!=1{t.Fatalf("auth count %d",count.Load())}
 b.authMu.Lock();old:=b.sessions["a"].session.Load().sign;b.authMu.Unlock()
 a.Disconnect("b")
 deadline:=time.Now().Add(3*time.Second)
 for {b.authMu.Lock();gone:=b.sessions["a"]==nil;b.authMu.Unlock();if gone{break};if time.Now().After(deadline){t.Fatal("session not removed")};time.Sleep(10*time.Millisecond)}
 if v:=a.Send("b","echo",nil);v.Code!=0{t.Fatal(v)}
 b.authMu.Lock();fresh:=b.sessions["a"].session.Load().sign;b.authMu.Unlock();if fresh==old{t.Fatal("sign reused")}
 if count.Load()!=2{t.Fatal("expected reauthentication")}
 if p,e:=a.Ping("b");e!=nil||p.ServerTime==0{t.Fatalf("ping: %v %v",p,e)}
}
func TestRejectUnauthenticated(t *testing.T){
 r:=testRPC(t,"server",NewMemoryRegistry());conn,e:=grpc.NewClient(r.Addr(),grpc.WithTransportCredentials(insecure.NewCredentials()));if e!=nil{t.Fatal(e)};defer conn.Close()
 ctx,cancel:=context.WithTimeout(context.Background(),3*time.Second);defer cancel()
 v,e:=pb.NewMessageServiceClient(conn).SendMessage(ctx,&pb.SendMessageRequest{Server:"fake",Event:"echo",Sign:"wrong"});if e!=nil||v.Code!=CodeUnauthorized{t.Fatalf("got %v %v",v,e)}
}
func TestAuthRejected(t *testing.T){
 reg:=NewMemoryRegistry();a:=testRPC(t,"a",reg);b:=testRPC(t,"b",reg)
 b.OnAuth(func(context.Context,*pb.SendMessageRequest)bool{return false})
 if v:=a.Send("b",EventPing,nil);v.Code==0{t.Fatal("authentication accepted")}
}
func TestAddressAndRegistry(t *testing.T){
 reg:=NewMemoryRegistry();r:=testRPC(t,"server",reg)
 if a,e:=reg.Get(context.Background(),"server");e!=nil||a!=r.Addr(){t.Fatalf("address %s %v",a,e)}
 if e:=r.Close();e!=nil{t.Fatal(e)};if _,e:=reg.Get(context.Background(),"server");e==nil{t.Fatal("registration remains")}
 for _,s:=range []string{"0-1","1-65536","3-2","bad"}{if _,_,e:=portRange(s);e==nil{t.Errorf("accepted %s",s)}}
}
