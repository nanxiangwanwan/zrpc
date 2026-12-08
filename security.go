package zrpc

import (
 "context"
 "crypto/aes"
 "crypto/cipher"
 "crypto/rand"
 "encoding/base64"
 "encoding/json"
 "errors"
 "io"
 "sync/atomic"
 "time"

 "github.com/nanxiangwanwan/zrpc/pb"
 "google.golang.org/grpc/stats"
)

type session struct { name string; sign string }
type connState struct { closed bool; session atomic.Pointer[session] }
type connKey struct{}

// serverStats 将会话绑定到 gRPC 实际传输连接，而不是 IP 或全局 sign。
type serverStats struct { rpc *RPC }
func(h serverStats)TagConn(ctx context.Context,_ *stats.ConnTagInfo)context.Context{return context.WithValue(ctx,connKey{},&connState{})}
func(h serverStats)HandleConn(ctx context.Context,event stats.ConnStats){
 if _,ok:=event.(*stats.ConnEnd);!ok{return}
 c,_:=ctx.Value(connKey{}).(*connState);if c==nil{return}
 h.rpc.authMu.Lock();defer h.rpc.authMu.Unlock()
 c.closed=true
 if old:=c.session.Swap(nil);old!=nil&&h.rpc.sessions[old.name]==c{delete(h.rpc.sessions,old.name)}
}
func(serverStats)TagRPC(ctx context.Context,_ *stats.RPCTagInfo)context.Context{return ctx}
func(serverStats)HandleRPC(context.Context,stats.RPCStats){}

type clientStats struct { epoch atomic.Uint64 }
func(*clientStats)TagConn(ctx context.Context,_ *stats.ConnTagInfo)context.Context{return ctx}
func(h *clientStats)HandleConn(_ context.Context,e stats.ConnStats){switch e.(type){case *stats.ConnBegin,*stats.ConnEnd:h.epoch.Add(1)}}
func(*clientStats)TagRPC(ctx context.Context,_ *stats.RPCTagInfo)context.Context{return ctx}
func(*clientStats)HandleRPC(context.Context,stats.RPCStats){}

// aad 将来源、事件、时间戳及外部签名绑定到 AES-GCM 密文。
func aad(req *pb.SendMessageRequest, direction string)[]byte{
 v,_:=json.Marshal([]any{direction,req.Server,req.Timestamp,req.Event,req.Sign});return v
}
func newAEAD(key []byte)(cipher.AEAD,error){if len(key)==0{return nil,nil};b,err:=aes.NewCipher(key);if err!=nil{return nil,err};return cipher.NewGCM(b)}
func seal(a cipher.AEAD,data,associated []byte)([]byte,error){
 nonce:=make([]byte,a.NonceSize());if _,err:=io.ReadFull(rand.Reader,nonce);err!=nil{return nil,err};return a.Seal(nonce,nonce,data,associated),nil
}
func open(a cipher.AEAD,data,associated []byte)([]byte,error){
 if len(data)<a.NonceSize()+a.Overhead(){return nil,errors.New("无效密文")};return a.Open(nil,data[:a.NonceSize()],data[a.NonceSize():],associated)
}
func randomSign()(string,error){b:=make([]byte,32);if _,err:=io.ReadFull(rand.Reader,b);err!=nil{return "",err};return base64.RawURLEncoding.EncodeToString(b),nil}
func validTime(ts int64)bool{now:=time.Now().UnixMilli();return ts>=now-60000&&ts<=now+60000}

// 匹配帧首字节标识加密模式；不允许自动降级。
const handshakePlain byte = 0
const handshakeAES byte = 1

func handshakeOverhead(a cipher.AEAD) int {
 if a==nil{return 1}
 return 1+a.NonceSize()+a.Overhead()
}
func packHandshake(a cipher.AEAD,data,associated []byte)([]byte,error){
 if len(data)==0{return nil,errors.New("匹配数据不能为空")}
 if a==nil{return append([]byte{handshakePlain},data...),nil}
 encrypted,err:=seal(a,data,associated);if err!=nil{return nil,err}
 return append([]byte{handshakeAES},encrypted...),nil
}
func unpackHandshake(a cipher.AEAD,data,associated []byte)([]byte,error){
 if len(data)<2{return nil,errors.New("匹配数据不能为空")}
 if a==nil{
  if data[0]!=handshakePlain{return nil,errors.New("匹配加密模式不一致")}
  return data[1:],nil
 }
 if data[0]!=handshakeAES{return nil,errors.New("匹配加密模式不一致")}
 plaintext,err:=open(a,data[1:],associated);if err!=nil{return nil,err}
 if len(plaintext)==0{return nil,errors.New("匹配数据不能为空")}
 return plaintext,nil
}

// 默认匹配消息必须非空。
func defaultConnectAuthHandler(string)[]byte{return []byte("connect")}

// generateConnectAuth 将外部函数异常转换为认证错误，避免业务进程崩溃。
func generateConnectAuth(h ConnectAuthHandler,server string)(data []byte,err error){
 defer func(){if recover()!=nil{data=nil;err=errors.New("生成匹配消息异常")}}()
 return h(server),nil
}
