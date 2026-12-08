package zrpc

import (
 "context"
 "os"
 "path/filepath"
 "strings"
 "testing"
 "time"
)

func TestTLSAutoCertificates(t *testing.T){
 dir:=t.TempDir()
 _,fp,e:=loadOrCreateTLS(dir,"node");if e!=nil{t.Fatal(e)}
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
 strict:=start("strict","",true)
 ai,e:=a.GetServerInfo("a");if e!=nil||len(ai.Fingerprint)!=64{t.Fatalf("a: %v %v",ai,e)}
 bi,e:=a.GetServerInfo("b");if e!=nil||len(bi.Fingerprint)!=64||bi.Fingerprint==ai.Fingerprint{t.Fatalf("b: %v %v",bi,e)}
 pi,e:=a.GetServerInfo("plain");if e!=nil||pi.Fingerprint!=""{t.Fatalf("plain: %v %v",pi,e)}
 for _,pair:=range []struct{from *RPC;to string}{{a,"b"},{b,"a"},{plain,"b"},{a,"plain"},{strict,"b"}}{
  p,e:=pair.from.Ping(pair.to);if e!=nil||p.Time==0{t.Fatalf("ping %s to %s: %v %v",pair.from.cfg.Name,pair.to,p,e)}
 }
 if _,e:=strict.Ping("plain");e==nil{t.Fatal("RequireTLS permitted plaintext")}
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
