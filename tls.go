package zrpc

import (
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
 "errors"
 "fmt"
 "math/big"
 "time"

 "google.golang.org/grpc/credentials"
 "google.golang.org/grpc/credentials/insecure"
 "google.golang.org/grpc/peer"
)

const certLifetime = 365 * 24 * time.Hour

// newTLSIdentity 为本次启动创建独立的内存证书和私钥，不读写文件。
func newTLSIdentity(name string)(*tls.Config,string,error){
 if name==""{return nil,"",errors.New("证书服务器名称不能为空")}
 key,err:=ecdsa.GenerateKey(elliptic.P256(),rand.Reader);if err!=nil{return nil,"",err}
 serial,err:=rand.Int(rand.Reader,new(big.Int).Lsh(big.NewInt(1),128));if err!=nil{return nil,"",err}
 if serial.Sign()==0{serial.SetInt64(1)}
 now:=time.Now()
 tmpl:=&x509.Certificate{
  SerialNumber:serial,Subject:pkix.Name{CommonName:name},
  NotBefore:now.Add(-5*time.Minute),NotAfter:now.Add(certLifetime),
  KeyUsage:x509.KeyUsageDigitalSignature,
  ExtKeyUsage:[]x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth,x509.ExtKeyUsageClientAuth},
  BasicConstraintsValid:true,
 }
 der,err:=x509.CreateCertificate(rand.Reader,tmpl,tmpl,&key.PublicKey,key);if err!=nil{return nil,"",err}
 leaf,err:=x509.ParseCertificate(der);if err!=nil{return nil,"",err}
 pair:=tls.Certificate{Certificate:[][]byte{der},PrivateKey:key,Leaf:leaf}
 fp:=sha256.Sum256(der)
 return &tls.Config{Certificates:[]tls.Certificate{pair},MinVersion:tls.VersionTLS13},hex.EncodeToString(fp[:]),nil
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
 if local==nil{return nil,errors.New("目标要求双向 TLS，请启用 TLS 并启动本机 RPC")}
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
