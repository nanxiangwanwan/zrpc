package zrpc

import (
 "context"
 "crypto/tls"
 "crypto/x509"
 "sync/atomic"
 "strings"
 "testing"
 "time"

 "github.com/nanxiangwanwan/zrpc/pb"
 "google.golang.org/grpc"
 "google.golang.org/grpc/credentials"
 "google.golang.org/grpc/credentials/insecure"
)

func TestTLSAutoCertificates(t *testing.T){
 cfg,fp,e:=newTLSIdentity("node");if e!=nil{t.Fatal(e)}
 cert,e:=x509.ParseCertificate(cfg.Certificates[0].Certificate[0]);if e!=nil||!hasCertUsage(cert,x509.ExtKeyUsageClientAuth)||!hasCertUsage(cert,x509.ExtKeyUsageServerAuth){t.Fatal("certificate must support both roles")}
 if len(fp)!=64||cert.Subject.CommonName!="node"||cfg.Certificates[0].PrivateKey==nil{t.Fatal("invalid identity")}
 _,other,e:=newTLSIdentity("node");if e!=nil||other==fp{t.Fatalf("certificate reused: %s %v",other,e)}
 if _,_,e:=newTLSIdentity("");e==nil{t.Fatal("empty name accepted")}
}

func TestTLSRegistryConnections(t *testing.T){
 reg:=NewMemoryRegistry()
 start:=func(name string,enabled bool)*RPC{
  r,e:=New(Config{Name:name,Addr:"127.0.0.1:0",TLS:enabled,SendTimeout:800*time.Millisecond},WithRegistry(reg));if e!=nil{t.Fatal(e)}
  if e=r.Start();e!=nil{t.Fatal(e)}
  t.Cleanup(func(){_ = r.Close()});return r
 }
 a:=start("a",true)
 b:=start("b",true)
 plain:=start("plain",false)
 ai,e:=a.GetServerInfo("a");if e!=nil||len(ai.Fingerprint)!=64{t.Fatalf("a: %v %v",ai,e)}
 bi,e:=a.GetServerInfo("b");if e!=nil||len(bi.Fingerprint)!=64||bi.Fingerprint==ai.Fingerprint{t.Fatalf("b: %v %v",bi,e)}
 pi,e:=a.GetServerInfo("plain");if e!=nil||pi.Fingerprint!=""{t.Fatalf("plain: %v %v",pi,e)}
 for _,pair:=range []struct{from *RPC;to string}{{a,"b"},{b,"a"},{plain,"plain"}}{
  p,e:=pair.from.Ping(pair.to);if e!=nil||p.Time==0{t.Fatalf("ping %s to %s: %v %v",pair.from.cfg.Name,pair.to,p,e)}
 }
 if _,e:=a.Ping("plain");e==nil{t.Fatal("TLS permitted plaintext")}
 if _,e:=plain.Ping("b");e==nil{t.Fatal("client without TLS certificate accepted")}
 a.Disconnect("b")
 bad:=*bi;bad.Fingerprint=strings.Repeat("0",64)
 if e:=reg.RegisterInfo(context.Background(),bad);e!=nil{t.Fatal(e)}
 if _,e:=a.Ping("b");e==nil{t.Fatal("wrong fingerprint accepted")}
 bad.Fingerprint="invalid"
 if e:=reg.RegisterInfo(context.Background(),bad);e!=nil{t.Fatal(e)}
 if _,e:=a.Ping("b");e==nil{t.Fatal("invalid fingerprint accepted")}
 if e:=reg.RegisterInfo(context.Background(),*bi);e!=nil{t.Fatal(e)}
 if _,e:=a.Ping("b");e!=nil{t.Fatal(e)}
}

func TestMutualTLSRejectsImpersonation(t *testing.T){
 reg:=NewMemoryRegistry()
 start:=func(name string)*RPC{
  r,e:=New(Config{Name:name,Addr:"127.0.0.1:0",TLS:true,SendTimeout:time.Second},WithRegistry(reg));if e!=nil{t.Fatal(e)}
  if e=r.Start();e!=nil{t.Fatal(e)}
  t.Cleanup(func(){_ = r.Close()});return r
 }
 a:=start("a");b:=start("b")
 bi,e:=a.GetServerInfo("b");if e!=nil{t.Fatal(e)}
 var calls atomic.Int32
 b.OnAuth(func(context.Context,*pb.SendMessageRequest)bool{calls.Add(1);return true})
 rawHandshake:=func(creds credentials.TransportCredentials,name string)(*pb.SendMessageResponse,error){
  conn,e:=grpc.NewClient(b.Addr(),grpc.WithTransportCredentials(creds));if e!=nil{return nil,e};defer conn.Close()
  ctx,cancel:=context.WithTimeout(context.Background(),time.Second);defer cancel()
  return pb.NewMessageServiceClient(conn).SendMessage(ctx,&pb.SendMessageRequest{Server:name,Event:EventHandshake,Timestamp:time.Now().UnixMilli(),Data:[]byte("connect")})
 }
 creds,e:=peerCredentials("b",bi.Fingerprint,true,a.localCertificate);if e!=nil{t.Fatal(e)}
 resp,e:=rawHandshake(creds,"fake");if e!=nil||resp.Code!=CodeUnauthorized{t.Fatalf("forged name accepted: %v %v",resp,e)}
 if calls.Load()!=0{t.Fatal("external callback invoked before identity verification")}
 resp,e=rawHandshake(creds,"a");if e!=nil||resp.Code!=CodeSuccess{t.Fatalf("valid identity rejected: %v %v",resp,e)}
 if calls.Load()!=1{t.Fatal("external callback not invoked")}
 b.OnAuth(func(context.Context,*pb.SendMessageRequest)bool{return false})
 resp,e=rawHandshake(creds,"a");if e!=nil||resp.Code!=CodeUnauthorized{t.Fatalf("external rejection ignored: %v %v",resp,e)}
 b.OnAuth(nil)
 // TLS peer presenting a self-signed but unregistered certificate.
 rogue,_,e:=newTLSIdentity("rogue");if e!=nil{t.Fatal(e)}
 rogueCreds,e:=peerCredentials("b",bi.Fingerprint,true,&rogue.Certificates[0]);if e!=nil{t.Fatal(e)}
 if _,e:=rawHandshake(rogueCreds,"rogue");e==nil{t.Fatal("unregistered TLS client accepted")}
 // A different key with the same registered name must also be rejected.
 forged,_,e:=newTLSIdentity("a");if e!=nil{t.Fatal(e)}
 forgedCreds,e:=peerCredentials("b",bi.Fingerprint,true,&forged.Certificates[0]);if e!=nil{t.Fatal(e)}
 if _,e:=rawHandshake(forgedCreds,"a");e==nil{t.Fatal("forged certificate accepted")}
 // A client without a certificate cannot use the protected server.
 noCert:=credentials.NewTLS(&tls.Config{MinVersion:tls.VersionTLS13,InsecureSkipVerify:true})
 if _,e:=rawHandshake(noCert,"a");e==nil{t.Fatal("missing client certificate accepted")}
 if _,e:=rawHandshake(insecure.NewCredentials(),"a");e==nil{t.Fatal("plaintext accepted by TLS listener")}
}

type countingTLSRegistry struct{
 *MemoryRegistry
 reads atomic.Int64
}
func(r *countingTLSRegistry)GetInfo(ctx context.Context,name string)(ServerInfo,error){
 r.reads.Add(1)
 return r.MemoryRegistry.GetInfo(ctx,name)
}
func TestMutualTLSRegistryOnlyOnConnect(t *testing.T){
 reg:=&countingTLSRegistry{MemoryRegistry:NewMemoryRegistry()}
 start:=func(name string)*RPC{
  r,e:=New(Config{Name:name,Addr:"127.0.0.1:0",TLS:true},WithRegistry(reg));if e!=nil{t.Fatal(e)}
  if e=r.Start();e!=nil{t.Fatal(e)}
  t.Cleanup(func(){_ = r.Close()});return r
 }
 a:=start("a");start("b")
 if _,e:=a.Ping("b");e!=nil{t.Fatal(e)}
 reads:=reg.reads.Load();if reads!=2{t.Fatalf("expected two registry reads: %d",reads)}
 for i:=0;i<20;i++{if _,e:=a.Ping("b");e!=nil{t.Fatal(e)}}
 if reg.reads.Load()!=reads{t.Fatal("unexpected registry lookup on ordinary messages")}
 a.Disconnect("b")
 if _,e:=a.Ping("b");e!=nil{t.Fatal(e)}
 if reg.reads.Load()!=reads+2{t.Fatal("reconnection did not verify both identities")}
}

func TestTLSRestartRefreshesFingerprint(t *testing.T){
 reg:=NewMemoryRegistry()
 start:=func(name,addr string)*RPC{
  r,e:=New(Config{Name:name,Addr:addr,TLS:true,SendTimeout:2*time.Second},WithRegistry(reg));if e!=nil{t.Fatal(e)}
  if e=r.Start();e!=nil{t.Fatal(e)}
  t.Cleanup(func(){_ = r.Close()});return r
 }
 a:=start("a","127.0.0.1:0")
 b:=start("b","127.0.0.1:0")
 if _,e:=a.Ping("b");e!=nil{t.Fatal(e)}
 old,e:=a.GetServerInfo("b");if e!=nil{t.Fatal(e)}
 a.clientMu.Lock();item:=a.clients["b"];a.clientMu.Unlock()
 if e:=b.Close();e!=nil{t.Fatal(e)}
 fresh:=start("b",old.Addr)
 info,e:=a.GetServerInfo("b");if e!=nil||info.Fingerprint==old.Fingerprint||info.Addr!=fresh.Addr(){t.Fatalf("identity not refreshed: %v %v",info,e)}
 deadline:=time.Now().Add(2*time.Second)
 for !item.stats.disconnected.Load(){if time.Now().After(deadline){t.Fatal("old transport not disconnected")};time.Sleep(5*time.Millisecond)}
 if _,e:=a.Ping("b");e!=nil{t.Fatalf("new fingerprint not discovered: %v",e)}
}
