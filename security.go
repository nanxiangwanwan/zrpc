package zrpc

import (
 "context"
 "crypto/rand"
 "encoding/base64"
 "errors"
 "io"
 "sync/atomic"
 "time"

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

type clientStats struct { epoch atomic.Uint64; disconnected atomic.Bool }
func(*clientStats)TagConn(ctx context.Context,_ *stats.ConnTagInfo)context.Context{return ctx}
func(h *clientStats)HandleConn(_ context.Context,e stats.ConnStats){switch e.(type){case *stats.ConnBegin:h.epoch.Add(1);case *stats.ConnEnd:h.disconnected.Store(true);h.epoch.Add(1)}}
func(*clientStats)TagRPC(ctx context.Context,_ *stats.RPCTagInfo)context.Context{return ctx}
func(*clientStats)HandleRPC(context.Context,stats.RPCStats){}

func randomSign()(string,error){b:=make([]byte,32);if _,err:=io.ReadFull(rand.Reader,b);err!=nil{return "",err};return base64.RawURLEncoding.EncodeToString(b),nil}
func validTime(ts int64)bool{now:=time.Now().UnixMilli();return ts>=now-60000&&ts<=now+60000}

// validSign 检查匹配响应是否为 32 字节随机令牌的规范编码。
func validSign(sign string)bool{
 b,err:=base64.RawURLEncoding.Strict().DecodeString(sign)
 return err==nil&&len(b)==32&&base64.RawURLEncoding.EncodeToString(b)==sign
}

// 默认匹配消息必须非空。
func defaultConnectAuthHandler(string)[]byte{return []byte("connect")}

// generateConnectAuth 将外部函数异常转换为认证错误，避免业务进程崩溃。
func generateConnectAuth(h ConnectAuthHandler,server string)(data []byte,err error){
 defer func(){if recover()!=nil{data=nil;err=errors.New("生成匹配消息异常")}}()
 return h(server),nil
}
