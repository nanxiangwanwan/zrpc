package zrpc

import (
 "bytes"
 "context"
 "crypto/ecdsa"
 "crypto/elliptic"
 "crypto/rand"
 "crypto/sha256"
 "crypto/subtle"
 "crypto/tls"
 "crypto/x509"
 "crypto/x509/pkix"
 "encoding/hex"
 "encoding/pem"
 "errors"
 "fmt"
 "math/big"
 "os"
 "path/filepath"
 "time"

 "google.golang.org/grpc/credentials"
 "google.golang.org/grpc/credentials/insecure"
 "google.golang.org/grpc/peer"
)

const certLifetime = 365 * 24 * time.Hour
const certRenewBefore = 30 * 24 * time.Hour

// loadOrCreateTLS 在启动时加载本机独立证书；不存在时生成，临近过期时续签。
// 每个 RPC 实例应使用独立目录。私钥不进入注册中心。
func loadOrCreateTLS(dir,name string)(*tls.Config,string,error){
 if err:=os.MkdirAll(dir,0700);err!=nil{return nil,"",err}
 keyPath,certPath:=filepath.Join(dir,"server.key"),filepath.Join(dir,"server.crt")
 keyPEM,keyErr:=os.ReadFile(keyPath)
 certPEM,certErr:=os.ReadFile(certPath)
 if keyErr!=nil&&!errors.Is(keyErr,os.ErrNotExist){return nil,"",keyErr}
 if certErr!=nil&&!errors.Is(certErr,os.ErrNotExist){return nil,"",certErr}
 if errors.Is(keyErr,os.ErrNotExist){
  if certErr==nil{return nil,"",errors.New("证书存在但私钥缺失，拒绝覆盖")}
  key,err:=ecdsa.GenerateKey(elliptic.P256(),rand.Reader);if err!=nil{return nil,"",err}
  der,err:=x509.MarshalPKCS8PrivateKey(key);if err!=nil{return nil,"",err}
  keyPEM=pem.EncodeToMemory(&pem.Block{Type:"PRIVATE KEY",Bytes:der})
  // 不覆盖已存在的私钥，避免意外改变身份。
  if err:=writeNewKey(keyPath,keyPEM);err!=nil{return nil,"",err}
 }
 keyBlock,rest:=pem.Decode(keyPEM)
 if keyBlock==nil||len(bytes.TrimSpace(rest))!=0||keyBlock.Type!="PRIVATE KEY"{return nil,"",errors.New("私钥格式无效")}
 parsed,err:=x509.ParsePKCS8PrivateKey(keyBlock.Bytes);if err!=nil{return nil,"",err}
 key,ok:=parsed.(*ecdsa.PrivateKey);if !ok||key.Curve!=elliptic.P256(){return nil,"",errors.New("私钥必须为 ECDSA P-256")}
 if err:=os.Chmod(keyPath,0600);err!=nil{return nil,"",err}
 now:=time.Now()
 renew:=errors.Is(certErr,os.ErrNotExist)
 if !renew{
  pair,err:=tls.X509KeyPair(certPEM,keyPEM);if err!=nil{return nil,"",fmt.Errorf("本机证书或私钥无效: %w",err)}
  leaf,err:=x509.ParseCertificate(pair.Certificate[0]);if err!=nil{return nil,"",err}
  if leaf.Subject.CommonName!=name{return nil,"",errors.New("证书目录属于其他服务器，请使用独立 TLSDir")}
  if err:=leaf.CheckSignature(leaf.SignatureAlgorithm,leaf.RawTBSCertificate,leaf.Signature);err!=nil{return nil,"",err}
  if now.Before(leaf.NotBefore){return nil,"",errors.New("证书尚未生效，请检查系统时间")}
  renew=!now.Add(certRenewBefore).Before(leaf.NotAfter)||!hasCertUsage(leaf,x509.ExtKeyUsageClientAuth)||!hasCertUsage(leaf,x509.ExtKeyUsageServerAuth)
 }
 if renew{
  serial,err:=rand.Int(rand.Reader,new(big.Int).Lsh(big.NewInt(1),128));if err!=nil{return nil,"",err}
  if serial.Sign()==0{serial.SetInt64(1)}
  tmpl:=&x509.Certificate{SerialNumber:serial,Subject:pkix.Name{CommonName:name},NotBefore:now.Add(-5*time.Minute),NotAfter:now.Add(certLifetime),KeyUsage:x509.KeyUsageDigitalSignature,ExtKeyUsage:[]x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth,x509.ExtKeyUsageClientAuth},BasicConstraintsValid:true}
  der,err:=x509.CreateCertificate(rand.Reader,tmpl,tmpl,&key.PublicKey,key);if err!=nil{return nil,"",err}
  certPEM=pem.EncodeToMemory(&pem.Block{Type:"CERTIFICATE",Bytes:der})
  if err:=writeCertificate(certPath,certPEM);err!=nil{return nil,"",err}
 }
 pair,err:=tls.X509KeyPair(certPEM,keyPEM);if err!=nil{return nil,"",err}
 fp:=sha256.Sum256(pair.Certificate[0])
 return &tls.Config{Certificates:[]tls.Certificate{pair},MinVersion:tls.VersionTLS13},hex.EncodeToString(fp[:]),nil
}

func writeNewKey(path string,data []byte)error{
 file,err:=os.OpenFile(path,os.O_WRONLY|os.O_CREATE|os.O_EXCL,0600);if err!=nil{return err}
 _,err=file.Write(data)
 if err==nil{err=file.Sync()}
 closeErr:=file.Close()
 if err==nil{err=closeErr}
 if err!=nil{_ = os.Remove(path)}
 return err
}

func writeCertificate(path string,data []byte)error{
 file,err:=os.CreateTemp(filepath.Dir(path),".server-cert-*");if err!=nil{return err}
 defer os.Remove(file.Name())
 _,err=file.Write(data)
 if err==nil{err=file.Sync()}
 closeErr:=file.Close()
 if err==nil{err=closeErr}
 if err!=nil{return err}
 return os.Rename(file.Name(),path)
}

func hasCertUsage(cert *x509.Certificate,usage x509.ExtKeyUsage)bool{
 for _,u:=range cert.ExtKeyUsage{if u==usage{return true}}
 return false
}

func decodeFingerprint(fingerprint string)([]byte,error){
 expected,err:=hex.DecodeString(fingerprint)
 if err!=nil||len(expected)!=sha256.Size{return nil,errors.New("服务器证书指纹格式无效")}
 return expected,nil
}

// verifyPinnedCertificate 对照可信注册记录验证证书身份、指纹、有效期及用途。
// TLS 握手另外验证对端持有对应私钥。
func verifyPinnedCertificate(cert *x509.Certificate,name string,expected []byte,usage x509.ExtKeyUsage)error{
 if cert.Subject.CommonName!=name||name==""{return errors.New("证书服务器名称不匹配")}
 actual:=sha256.Sum256(cert.Raw)
 if subtle.ConstantTimeCompare(actual[:],expected)!=1{return errors.New("服务器证书指纹不匹配")}
 now:=time.Now()
 if now.Before(cert.NotBefore)||!now.Before(cert.NotAfter){return errors.New("服务器证书不在有效期内")}
 if !hasCertUsage(cert,usage){return errors.New("服务器证书用途不匹配")}
 return nil
}

// mutualServerTLS 要求客户端出示证书，并在 TLS 握手阶段查询注册中心验证身份。
// RequireAnyClientCert 配合 VerifyConnection 进行自定义信任校验，不使用公共 CA。
// 禁用会话恢复，确保每次新的传输连接均进行完整双向认证。
func(r *RPC)mutualServerTLS(config *tls.Config)*tls.Config{
 config.ClientAuth=tls.RequireAnyClientCert
 config.SessionTicketsDisabled=true
 config.VerifyConnection=func(state tls.ConnectionState)error{
  if len(state.PeerCertificates)==0{return errors.New("客户端未提供证书")}
  cert:=state.PeerCertificates[0]
  name:=cert.Subject.CommonName
  if name==""{return errors.New("客户端证书缺少服务器名称")}
  ctx,cancel:=context.WithTimeout(context.Background(),r.cfg.SendTimeout);defer cancel()
  info,err:=r.lookupServer(ctx,name);if err!=nil{return fmt.Errorf("客户端注册信息验证失败: %w",err)}
  expected,err:=decodeFingerprint(info.Fingerprint);if err!=nil{return err}
  return verifyPinnedCertificate(cert,name,expected,x509.ExtKeyUsageClientAuth)
 }
 return config
}

// peerCredentials 按目标注册信息建立明文或双向 TLS 连接。
// TLS 目标要求本机提供证书；不允许退回单向 TLS 或明文。
func peerCredentials(name,fingerprint string,requireTLS bool,local *tls.Certificate)(credentials.TransportCredentials,error){
 if fingerprint==""{
  if requireTLS{return nil,errors.New("目标服务器未启用 TLS")}
  return insecure.NewCredentials(),nil
 }
 expected,err:=decodeFingerprint(fingerprint);if err!=nil{return nil,err}
 if local==nil{return nil,errors.New("目标要求双向 TLS，请配置 TLSDir 并启动本机 RPC")}
 config:=&tls.Config{MinVersion:tls.VersionTLS13,Certificates:[]tls.Certificate{*local},InsecureSkipVerify:true,VerifyConnection:func(state tls.ConnectionState)error{
  if len(state.PeerCertificates)==0{return errors.New("目标服务器未提供证书")}
  return verifyPinnedCertificate(state.PeerCertificates[0],name,expected,x509.ExtKeyUsageServerAuth)
 }}
 return credentials.NewTLS(config),nil
}

// verifyTLSCaller 将通过双向 TLS 验证的证书名称绑定到内部 RPC 匹配请求。
// 后续消息仍使用连接级 session 校验，不重复访问注册中心。
func verifyTLSCaller(ctx context.Context,name string)bool{
 p,ok:=peer.FromContext(ctx);if !ok{return false}
 info,ok:=p.AuthInfo.(credentials.TLSInfo)
 return ok&&len(info.State.PeerCertificates)>0&&info.State.PeerCertificates[0].Subject.CommonName==name
}
