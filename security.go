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
func newAEAD(key []byte)(cipher.AEAD,error){b,err:=aes.NewCipher(key);if err!=nil{return nil,err};return cipher.NewGCM(b)}
func seal(a cipher.AEAD,data,associated []byte)([]byte,error){
 nonce:=make([]byte,a.NonceSize());if _,err:=io.ReadFull(rand.Reader,nonce);err!=nil{return nil,err};return a.Seal(nonce,nonce,data,associated),nil
}
func open(a cipher.AEAD,data,associated []byte)([]byte,error){
 if len(data)<a.NonceSize()+a.Overhead(){return nil,errors.New("无效密文")};return a.Open(nil,data[:a.NonceSize()],data[a.NonceSize():],associated)
}
func randomSign()(string,error){b:=make([]byte,32);if _,err:=io.ReadFull(rand.Reader,b);err!=nil{return "",err};return base64.RawURLEncoding.EncodeToString(b),nil}
func validTime(ts int64)bool{now:=time.Now().UnixMilli();return ts>=now-60000&&ts<=now+60000}
