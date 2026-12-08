package zrpc

import (
 "bytes"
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
  renew=!now.Add(certRenewBefore).Before(leaf.NotAfter)
 }
 if renew{
  serial,err:=rand.Int(rand.Reader,new(big.Int).Lsh(big.NewInt(1),128));if err!=nil{return nil,"",err}
  if serial.Sign()==0{serial.SetInt64(1)}
  tmpl:=&x509.Certificate{SerialNumber:serial,Subject:pkix.Name{CommonName:name},NotBefore:now.Add(-5*time.Minute),NotAfter:now.Add(certLifetime),KeyUsage:x509.KeyUsageDigitalSignature,ExtKeyUsage:[]x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},BasicConstraintsValid:true}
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

// peerCredentials 使用可信注册中心提供的完整证书 SHA-256 指纹验证服务端。
// 这是证书 pinning，不是跳过验证；TLS 握手仍校验证书私钥所有权。
func peerCredentials(fingerprint string,requireTLS bool)(credentials.TransportCredentials,error){
 if fingerprint==""{
  if requireTLS{return nil,errors.New("目标服务器未启用 TLS")}
  return insecure.NewCredentials(),nil
 }
 expected,err:=hex.DecodeString(fingerprint)
 if err!=nil||len(expected)!=sha256.Size{return nil,errors.New("服务器证书指纹格式无效")}
 config:=&tls.Config{MinVersion:tls.VersionTLS13,InsecureSkipVerify:true,VerifyConnection:func(state tls.ConnectionState)error{
  if len(state.PeerCertificates)==0{return errors.New("目标服务器未提供证书")}
  leaf:=state.PeerCertificates[0]
  actual:=sha256.Sum256(leaf.Raw)
  if subtle.ConstantTimeCompare(actual[:],expected)!=1{return errors.New("服务器证书指纹不匹配")}
  now:=time.Now()
  if now.Before(leaf.NotBefore)||!now.Before(leaf.NotAfter){return errors.New("服务器证书不在有效期内")}
  for _,usage:=range leaf.ExtKeyUsage{if usage==x509.ExtKeyUsageServerAuth{return nil}}
  return errors.New("服务器证书不支持 TLS 服务端认证")
 }}
 return credentials.NewTLS(config),nil
}
