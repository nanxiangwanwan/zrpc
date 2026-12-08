package zrpc

import (
 "context"
 "crypto/tls"
 "crypto/x509"
 "sync/atomic"
 "os"
 "path/filepath"
 "strings"
 "testing"
 "time"

 "github.com/nanxiangwanwan/zrpc/pb"
 "google.golang.org/grpc"
 "google.golang.org/grpc/credentials"
 "google.golang.org/grpc/credentials/insecure"
)

func TestTLSAutoCertificates(t *testing.T){
 dir:=t.TempDir()
 cfg,fp,e:=loadOrCreateTLS(dir,"node");if e!=nil{t.Fatal(e)}
 cert,e:=x509.ParseCertificate(cfg.Certificates[0].Certificate[0]);if e!=nil||!hasCertUsage(cert,x509.ExtKeyUsageClientAuth)||!hasCertUsage(cert,x509.ExtKeyUsageServerAuth){t.Fatal("certificate must support both roles") }
 if len(fp)!=64{t.Fatal(fp)}
 _,again,e:=loadOrCreateTLS(dir,"node");if e!=nil||again!=fp{t.Fatalf("certificate not reused: %s %v",again,e)}
 keyPath:=filepath.Join(dir,"server.key")
 info,e:=os.Stat(keyPath);if e!=nil||info.Mode().Perm()!=0600{t.Fatalf("key permissions: %v %v",info,e)}
 if _,_,e:=loadOrCreateTLS(dir,"another");e==nil{t.Fatal("shared certificate directory accepted")}
 _,other,e:=loadOrCreateTLS(t.TempDir(),"node");if e!=nil||other==fp{t.Fatalf("duplicate certificate: %s %v",other,e)}
 if e:=os.Remove(keyPath);e!=nil{t.Fatal(e)}
 if _,_,e:=loadOrCreateTLS(dir,"node");e==nil{t.Fatal("missing key accepted")}
}

func TestTLSRegistryConnections(t *testing.T){
 reg:=NewMemoryRegistry()
 start:=func(name,dir string,require bool)*RPC{
  r,e:=New(Config{Name:name,Addr:"127.0.0.1:0",TLSDir:dir,RequireTLS:require,SendTimeout:800*time.Millisecond},WithRegistry(reg));if e!=nil{t.Fatal(e)}
  if e=r.Start();e!=nil{t.Fatal(e)}
  t.Cleanup(func(){_ = r.Close()});return r
 }
 a:=start("a",t.TempDir(),false)
 b:=start("b",t.TempDir(),false)
 plain:=start("plain","",false)
 strict:=start("strict",t.TempDir(),true)
 ai,e:=a.GetServerInfo("a");if e!=nil||len(ai.Fingerprint)!=64{t.Fatalf("a: %v %v",ai,e)}
 bi,e:=a.GetServerInfo("b");if e!=nil||len(bi.Fingerprint)!=64||bi.Fingerprint==ai.Fingerprint{t.Fatalf("b: %v %v",bi,e)}
 pi,e:=a.GetServerInfo("plain");if e!=nil||pi.Fingerprint!=""{t.Fatalf("plain: %v %v",pi,e)}
 for _,pair:=range []struct{from *RPC;to string}{{a,"b"},{b,"a"},{a,"plain"},{strict,"b"},{plain,"plain"}}{
  p,e:=pair.from.Ping(pair.to);if e!=nil||p.Time==0{t.Fatalf("ping %s to %s: %v %v",pair.from.cfg.Name,pair.to,p,e)}
 }
 if _,e:=strict.Ping("plain");e==nil{t.Fatal("RequireTLS permitted plaintext")}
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
  r,e:=New(Config{Name:name,Addr:"127.0.0.1:0",TLSDir:t.TempDir(),SendTimeout:time.Second},WithRegistry(reg));if e!=nil{t.Fatal(e)}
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
 rogue,_,e:=loadOrCreateTLS(t.TempDir(),"rogue");if e!=nil{t.Fatal(e)}
 rogueCreds,e:=peerCredentials("b",bi.Fingerprint,true,&rogue.Certificates[0]);if e!=nil{t.Fatal(e)}
 if _,e:=rawHandshake(rogueCreds,"rogue");e==nil{t.Fatal("unregistered TLS client accepted")}
 // A different key with the same registered name must also be rejected.
 forged,_,e:=loadOrCreateTLS(t.TempDir(),"a");if e!=nil{t.Fatal(e)}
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
  r,e:=New(Config{Name:name,Addr:"127.0.0.1:0",TLSDir:t.TempDir(),RequireTLS:true},WithRegistry(reg));if e!=nil{t.Fatal(e)}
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
