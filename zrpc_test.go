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
 t.Helper();r,e:=New(Config{Name:name,Addr:"127.0.0.1:0",AESKey:[]byte("0123456789abcdef"),SendTimeout:3*time.Second},WithRegistry(registry));if e!=nil{t.Fatal(e)};if e=r.Start();e!=nil{t.Fatal(e)};t.Cleanup(func(){if e:=r.Close();e!=nil{t.Error(e)}});return r
}
func TestProtocol(t *testing.T){
 in:=&pb.SendMessageRequest{Server:"game",Timestamp:123,Event:"test",Data:[]byte{0,1,2},Sign:"abc"};b,e:=proto.Marshal(in);if e!=nil{t.Fatal(e)};var out pb.SendMessageRequest;if e=proto.Unmarshal(b,&out);e!=nil||!proto.Equal(in,&out){t.Fatalf("roundtrip: %v %v",out.String(),e)}
}
func TestHandshakeConcurrentAndDisconnect(t *testing.T){
 reg:=NewMemoryRegistry();a:=testRPC(t,"a",reg);b:=testRPC(t,"b",reg)
 var count atomic.Int32
 var generated atomic.Int32
 a.OnConnectAuth(func(server string)[]byte{if server!="b"{t.Errorf("target: %s",server)};generated.Add(1);return []byte("test")})
 b.OnAuth(func(_ context.Context,req *pb.SendMessageRequest)bool{count.Add(1);return string(req.Data)=="test"})
 if e:=b.On("echo",func(_ context.Context,q *pb.SendMessageRequest)(*pb.SendMessageResponse,error){return &pb.SendMessageResponse{Data:q.Data},nil});e!=nil{t.Fatal(e)}
 var wg sync.WaitGroup
 for i:=0;i<20;i++{wg.Add(1);go func(){defer wg.Done();v:=a.Send("b","echo",[]byte("ok"));if v.Code!=0||string(v.Data)!="ok"{t.Errorf("send: %v",v)}}()}
 wg.Wait();if count.Load()!=1{t.Fatalf("auth count %d",count.Load())}
 b.authMu.Lock();old:=b.sessions["a"].session.Load().sign;b.authMu.Unlock()
 a.Disconnect("b")
 deadline:=time.Now().Add(3*time.Second)
 for {b.authMu.Lock();gone:=b.sessions["a"]==nil;b.authMu.Unlock();if gone{break};if time.Now().After(deadline){t.Fatal("session not removed")};time.Sleep(10*time.Millisecond)}
 if v:=a.Send("b","echo",[]byte("again"));v.Code!=0{t.Fatal(v)}
 b.authMu.Lock();fresh:=b.sessions["a"].session.Load().sign;b.authMu.Unlock();if fresh==old{t.Fatal("sign reused")}
 if generated.Load()!=2{t.Fatalf("generated %d",generated.Load())}
 if count.Load()!=2{t.Fatal("expected reauthentication")}
 if p,e:=a.Ping("b");e!=nil||p.Time==0{t.Fatalf("ping: %v %v",p,e)}
}
func TestRejectUnauthenticated(t *testing.T){
 r:=testRPC(t,"server",NewMemoryRegistry());conn,e:=grpc.NewClient(r.Addr(),grpc.WithTransportCredentials(insecure.NewCredentials()));if e!=nil{t.Fatal(e)};defer conn.Close()
 ctx,cancel:=context.WithTimeout(context.Background(),3*time.Second);defer cancel()
 v,e:=pb.NewMessageServiceClient(conn).SendMessage(ctx,&pb.SendMessageRequest{Server:"fake",Event:"echo",Sign:"wrong",Data:[]byte("test")});if e!=nil||v.Code!=CodeUnauthorized{t.Fatalf("got %v %v",v,e)}
}
func TestAuthRejected(t *testing.T){
 reg:=NewMemoryRegistry();a:=testRPC(t,"a",reg);b:=testRPC(t,"b",reg)
 b.OnAuth(func(context.Context,*pb.SendMessageRequest)bool{return false})
 if v:=a.Send("b",EventPing,[]byte("ping"));v.Code==0{t.Fatal("authentication accepted")}
}
func TestAddressAndRegistry(t *testing.T){
 reg:=NewMemoryRegistry();r:=testRPC(t,"server",reg)
 if a,e:=reg.Get(context.Background(),"server");e!=nil||a!=r.Addr(){t.Fatalf("address %s %v",a,e)}
 if e:=r.Close();e!=nil{t.Fatal(e)};if _,e:=reg.Get(context.Background(),"server");e==nil{t.Fatal("registration remains")}
 for _,s:=range []string{"0-1","1-65536","3-2","bad"}{if _,_,e:=portRange(s);e==nil{t.Errorf("accepted %s",s)}}
}

func TestOptionalAESAndNonEmpty(t *testing.T){
 reg:=NewMemoryRegistry()
 makeRPC:=func(name string,key []byte)*RPC{
  r,e:=New(Config{Name:name,Addr:"127.0.0.1:0",AESKey:key,SendTimeout:3*time.Second},WithRegistry(reg))
  if e!=nil{t.Fatal(e)};if e=r.Start();e!=nil{t.Fatal(e)};t.Cleanup(func(){_ = r.Close()});return r
 }
 a:=makeRPC("plain-a",nil);makeRPC("plain-b",nil);c:=makeRPC("encrypted",[]byte("0123456789abcdef"))
 if p,e:=a.Ping("plain-b");e!=nil||p.Time==0{t.Fatalf("default plaintext ping: %v %v",p,e)}
 if _,e:=a.Ping("encrypted");e==nil{t.Fatal("plaintext accepted by encrypted peer")}
 if _,e:=c.Ping("plain-b");e==nil{t.Fatal("encrypted accepted by plaintext peer")}
 if v:=a.Send("plain-b","echo",nil);v.Code!=CodeFailed{t.Fatal("empty data accepted")}
 a.Disconnect("plain-b")
 a.OnConnectAuth(func(string)[]byte{return nil})
 if _,e:=a.Ping("plain-b");e==nil{t.Fatal("empty handshake accepted")}
 a.OnConnectAuth(nil)
 if _,e:=a.Ping("plain-b");e!=nil{t.Fatal(e)}
 if _,e:=New(Config{Name:"bad",Addr:"127.0.0.1:0",AESKey:[]byte("bad")},WithRegistry(reg));e==nil{t.Fatal("invalid AES key accepted")}
}
func TestServerRejectEmptyData(t *testing.T){
 r:=testRPC(t,"server",NewMemoryRegistry())
 conn,e:=grpc.NewClient(r.Addr(),grpc.WithTransportCredentials(insecure.NewCredentials()));if e!=nil{t.Fatal(e)};defer conn.Close()
 ctx,cancel:=context.WithTimeout(context.Background(),3*time.Second);defer cancel()
 client:=pb.NewMessageServiceClient(conn)
 for _,event:=range []string{EventHandshake,EventPing,"echo"}{
  v,e:=client.SendMessage(ctx,&pb.SendMessageRequest{Server:"raw",Event:event,Timestamp:time.Now().UnixMilli()});if e!=nil||v.Code!=CodeFailed{t.Fatalf("empty %s: %v %v",event,v,e)}
 }
}
func TestHandshakeEncoding(t *testing.T){
 a,e:=newAEAD([]byte("0123456789abcdef"));if e!=nil{t.Fatal(e)}
 for _,mode:=range []bool{false,true}{
  cipher:=a;if !mode{cipher=nil}
  if _,e:=packHandshake(cipher,nil,nil);e==nil{t.Fatal("empty data accepted")}
  b,e:=packHandshake(cipher,[]byte("connect"),nil);if e!=nil{t.Fatal(e)}
  p,e:=unpackHandshake(cipher,b,nil);if e!=nil||string(p)!="connect"{t.Fatalf("roundtrip %s %v",p,e)}
 }
 b,e:=seal(a,nil,nil);if e!=nil{t.Fatal(e)}
 if _,e:=unpackHandshake(a,append([]byte{handshakeAES},b...),nil);e==nil{t.Fatal("encrypted empty plaintext accepted")}
}

func TestServerGroupsAndPingModules(t *testing.T){
 reg:=NewMemoryRegistry()
 start:=func(name,group string)*RPC{
  r,e:=New(Config{Name:name,Group:group,Addr:"127.0.0.1:0"},WithRegistry(reg));if e!=nil{t.Fatal(e)}
  if e=r.Start();e!=nil{t.Fatal(e)}
  t.Cleanup(func(){_ = r.Close()});return r
 }
 before:=time.Now().UnixMilli()
 a:=start("game-2","game");b:=start("game-1","game");start("login","login")
 names,e:=a.GetServerNamesByGroup("game");if e!=nil||len(names)!=2||names[0]!="game-1"||names[1]!="game-2"{t.Fatalf("group: %v %v",names,e)}
 empty,e:=a.GetServerNamesByGroup("missing");if e!=nil||empty==nil||len(empty)!=0{t.Fatalf("empty group: %v %v",empty,e)}
 infos,e:=a.GetServers();if e!=nil||len(infos)!=3||infos[0].Name!="game-1"{t.Fatalf("list: %v %v",infos,e)}
 info,e:=a.GetServerInfo("game-1");if e!=nil||info.Group!="game"||info.Addr!=b.AdvertiseAddr()||info.StartTime<before||info.StartTime>time.Now().UnixMilli(){t.Fatalf("info: %v %v",info,e)}
 if _,e:=a.GetServerInfo("missing");e==nil{t.Fatal("missing server returned")}
 b.OnPing(func(data map[string]string){data["players"]="100"})
 b.OnPing(func(data map[string]string){data["battle"]=data["players"]})
 b.OnPing(func(map[string]string){panic("test")})
 b.OnPing(func(data map[string]string){data["db"]="ok"})
 b.OnPing(nil)
 var wg sync.WaitGroup
 for i:=0;i<20;i++{wg.Add(1);go func(){defer wg.Done();p,e:=a.Ping("game-1");if e!=nil||p.Time==0||p.Memory.NumGoroutine==0||len(p.Data)!=3||p.Data["battle"]!="100"||p.Data["db"]!="ok"{t.Errorf("ping: %v %v",p,e)}}()}
 wg.Wait()
 p,e:=a.Ping("login");if e!=nil||p.Data==nil||len(p.Data)!=0{t.Fatalf("empty ping: %v %v",p,e)}
 if e=b.Close();e!=nil{t.Fatal(e)}
 names,e=a.GetServerNamesByGroup("game");if e!=nil||len(names)!=1||names[0]!="game-2"{t.Fatalf("unregister: %v %v",names,e)}
}
func TestRegistryInfoCompatibility(t *testing.T){
 legacy,e:=decodeServerInfo("old","127.0.0.1:1234");if e!=nil||legacy.Name!="old"||legacy.Addr!="127.0.0.1:1234"||legacy.Group!=""||legacy.StartTime!=0{t.Fatalf("legacy: %v %v",legacy,e)}
 info,e:=decodeServerInfo("new",`{"name":"new","group":"game","addr":"127.0.0.1:1234","startTime":123}`);if e!=nil||info.Group!="game"||info.StartTime!=123{t.Fatalf("json: %v %v",info,e)}
 if _,e:=decodeServerInfo("bad",`{"name":"other","addr":"x"}`);e==nil{t.Fatal("wrong name accepted")}
 reg:=NewMemoryRegistry();ctx:=context.Background()
 old:=ServerInfo{Name:"game",Group:"game",Addr:"127.0.0.1:1234",StartTime:1}
 fresh:=old;fresh.StartTime=2
 if e:=reg.RegisterInfo(ctx,old);e!=nil{t.Fatal(e)}
 if e:=reg.RegisterInfo(ctx,fresh);e!=nil{t.Fatal(e)}
 if e:=reg.UnregisterInfo(ctx,old);e!=nil{t.Fatal(e)}
 got,e:=reg.GetInfo(ctx,"game");if e!=nil||got!=fresh{t.Fatalf("new record deleted: %v %v",got,e)}
}
