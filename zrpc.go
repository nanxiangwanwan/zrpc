package zrpc

import (
 "context"
 "crypto/tls"
 "errors"
 "fmt"
 "log/slog"
 "net"
 "sync"
 "time"
 "encoding/json"

 "github.com/nanxiangwanwan/zrpc/pb"
 "github.com/redis/go-redis/v9"
 "google.golang.org/grpc"
 "google.golang.org/grpc/credentials"
 "google.golang.org/grpc/health"
 healthpb "google.golang.org/grpc/health/grpc_health_v1"
 "google.golang.org/grpc/keepalive"
)

// RPC 一个独立的 RPC 实例。启动一次，关闭后不再复用。
type RPC struct {
 cfg Config
 opts options
 registry Registry
 owned redis.UniversalClient
 logger *slog.Logger

 lifeMu sync.Mutex
 started bool
 closed bool
 listener net.Listener
 server *grpc.Server
 health *health.Server
 addr string
 advertised string
 registered ServerInfo
 localCertificate *tls.Certificate // 仅在 lifeMu 保护下发布和读取，证书内容不可变
 done chan struct{}

 handlerMu sync.RWMutex
 handlers map[string]MessageHandler
 auth AuthHandler
 connectAuth ConnectAuthHandler
 pingMu sync.RWMutex
 pingHandlers []PingHandler
 authMu sync.Mutex
 sessions map[string]*connState

 clientMu sync.Mutex
 clients map[string]*clientItem
 flights map[string]*clientFlight
 flightWG sync.WaitGroup
 clientsClosed bool
 registryCancel context.CancelFunc
 registryDone chan struct{}
}

// New 校验配置并构建实例，Start 才实际监听和注册。
func New(c Config,opts ...Option)(*RPC,error){
 c,err:=normalize(c);if err!=nil{return nil,err}
 o:=options{logger:slog.Default()};for _,f:=range opts{if f!=nil{f(&o)}}
 if o.logger==nil{o.logger=slog.Default()}
 n:=0;if o.registry!=nil{n++};if o.redis!=nil{n++};if c.Redis!=nil{n++}
 if n!=1{return nil,errors.New("必须且只能配置一种 Registry、Redis 实例或 Redis 配置")}
 r:=&RPC{cfg:c,opts:o,logger:o.logger,handlers:make(map[string]MessageHandler),sessions:make(map[string]*connState),clients:make(map[string]*clientItem),flights:make(map[string]*clientFlight),done:make(chan struct{}),auth:func(context.Context,*pb.SendMessageRequest)bool{return true},connectAuth:defaultConnectAuthHandler}
 switch {case o.registry!=nil:r.registry=o.registry
 case o.redis!=nil:r.registry=NewRedisRegistry(o.redis,c.RegistryKey)
 default:if c.Redis.Addr==""{return nil,errors.New("Redis.Addr 不能为空")};r.owned=redis.NewClient(&redis.Options{Addr:c.Redis.Addr,Password:c.Redis.Password,DB:c.Redis.DB,MaxRetries:3,MinRetryBackoff:20*time.Millisecond,MaxRetryBackoff:500*time.Millisecond});r.registry=NewRedisRegistry(r.owned,c.RegistryKey)}
 if _,ok:=r.registry.(InfoRegistry);!ok{return nil,errors.New("自定义 Registry 必须实现 InfoRegistry，并原子拒绝同名注册")}
 return r,nil
}

// Start 监听成功后注册实际地址，注册失败时释放监听器。
func(r *RPC)Start()error{
 r.lifeMu.Lock();defer r.lifeMu.Unlock()
 if r.closed||r.started{return errors.New("实例已启动或关闭")}
 l,addr,err:=listen(r.cfg);if err!=nil{return err}
 wire:=r.cfg.MaxDataBytes+64*1024
 opts:=[]grpc.ServerOption{
 grpc.StatsHandler(serverStats{rpc:r}),grpc.MaxRecvMsgSize(wire),grpc.MaxSendMsgSize(wire),
 grpc.KeepaliveParams(keepalive.ServerParameters{Time:30*time.Second,Timeout:10*time.Second}),
 grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime:20*time.Second,PermitWithoutStream:true}),
 }
 fingerprint:=""
 var localCertificate *tls.Certificate
 if r.cfg.TLS{
  tlsConfig,fp,e:=newTLSIdentity(r.cfg.Name)
  if e!=nil{l.Close();return fmt.Errorf("TLS 初始化失败: %w",e)}
  fingerprint=fp
  localCertificate=&tlsConfig.Certificates[0]
  opts=append(opts,grpc.Creds(credentials.NewTLS(r.mutualServerTLS(tlsConfig))))
 }
 s:=grpc.NewServer(opts...);h:=health.NewServer()
 pb.RegisterMessageServiceServer(s,r);healthpb.RegisterHealthServer(s,h)
 h.SetServingStatus("",healthpb.HealthCheckResponse_SERVING)
 ctx,cancel:=context.WithTimeout(context.Background(),r.cfg.SendTimeout);defer cancel()
 instanceID,e:=randomSign();if e!=nil{l.Close();s.Stop();return e}
 info:=ServerInfo{Name:r.cfg.Name,Group:r.cfg.Group,Addr:addr,StartTime:time.Now().UnixMilli(),Fingerprint:fingerprint,InstanceID:instanceID}
 if reg,ok:=r.registry.(InfoRegistry);ok{err=reg.RegisterInfo(ctx,info)}else{err=r.registry.Register(ctx,info.Name,info.Addr)}
 if err!=nil{l.Close();s.Stop();if !errors.Is(err,ErrDuplicateServer){cleanup,cancel:=context.WithTimeout(context.Background(),r.cfg.SendTimeout);_ = r.registry.(InfoRegistry).UnregisterInfo(cleanup,info);cancel()};return fmt.Errorf("注册服务器失败: %w",err)}
 r.registered=info
 r.localCertificate=localCertificate
 r.listener=l;r.server=s;r.health=h;r.addr=l.Addr().String();r.advertised=addr;r.started=true
 if reg,ok:=r.registry.(*redisRegistry);ok{
  watchCtx,stop:=context.WithCancel(context.Background());r.registryCancel=stop;r.registryDone=make(chan struct{})
  go r.watchRegistry(watchCtx,reg,info,r.registryDone)
 }
 go func(){
  defer close(r.done)
  if err:=s.Serve(l);err!=nil&&!errors.Is(err,grpc.ErrServerStopped)&&!errors.Is(err,net.ErrClosed){r.logger.Error("gRPC 服务退出","err",err)}
 }()
 return nil
}

// Addr 返回实际监听地址。
func(r *RPC)Addr()string{r.lifeMu.Lock();defer r.lifeMu.Unlock();return r.addr}
// AdvertiseAddr 返回已注册的可访问地址。
func(r *RPC)AdvertiseAddr()string{r.lifeMu.Lock();defer r.lifeMu.Unlock();return r.advertised}

// Close 注销地址、关闭出站连接和服务。外部 Redis 实例不关闭。
func(r *RPC)Close()error{
 r.lifeMu.Lock()
 if r.closed{r.lifeMu.Unlock();return nil};r.closed=true
 s,h,l,info,started:=r.server,r.health,r.listener,r.registered,r.started
 stop,watchDone:=r.registryCancel,r.registryDone
 r.lifeMu.Unlock()
 if stop!=nil{stop();<-watchDone}
 var out error
 r.clientMu.Lock();r.clientsClosed=true;clients:=r.clients;r.clients=make(map[string]*clientItem);flights:=r.flights;r.flights=make(map[string]*clientFlight);for _,flight:=range flights{flight.cancel()};r.clientMu.Unlock()
 for _,c:=range clients{_ = c.conn.Close()}
 r.flightWG.Wait()
 if h!=nil{h.Shutdown()}
 if s!=nil{
  stopped:=make(chan struct{});go func(){s.GracefulStop();close(stopped)}()
  select{case <-stopped:case <-time.After(5*time.Second):s.Stop();<-stopped}
 }
 if l!=nil{_ = l.Close()}
 if started{<-r.done}
 if started{
  ctx,cancel:=context.WithTimeout(context.Background(),r.cfg.SendTimeout)
  if reg,ok:=r.registry.(InfoRegistry);ok{out=reg.UnregisterInfo(ctx,info)}else{out=r.registry.Unregister(ctx,info.Name,info.Addr)};cancel()
 }
 r.authMu.Lock();for _,c:=range r.sessions{c.session.Store(nil)};clear(r.sessions);r.authMu.Unlock()
 if r.owned!=nil{out=errors.Join(out,r.owned.Close())};return out
}

// On 注册或替换业务事件。系统事件不可覆盖。
func(r *RPC)On(event string,h MessageHandler)error{
 if event==""||event==EventHandshake||event==EventPing||h==nil{return errors.New("无效事件或处理器")}
 r.handlerMu.Lock();r.handlers[event]=h;r.handlerMu.Unlock();return nil
}
func(r *RPC)Off(event string){r.handlerMu.Lock();delete(r.handlers,event);r.handlerMu.Unlock()}
// OnAuth 注册外部身份认证函数；nil 恢复默认允许。
func(r *RPC)OnAuth(h AuthHandler){if h==nil{h=func(context.Context,*pb.SendMessageRequest)bool{return true}};r.handlerMu.Lock();r.auth=h;r.handlerMu.Unlock()}

// OnConnectAuth 注册客户端匹配消息生成函数；nil 恢复默认非空消息。
func(r *RPC)OnConnectAuth(h ConnectAuthHandler){if h==nil{h=defaultConnectAuthHandler};r.handlerMu.Lock();r.connectAuth=h;r.handlerMu.Unlock()}

func(r *RPC)SendMessage(ctx context.Context,req *pb.SendMessageRequest)(resp *pb.SendMessageResponse,err error){
 defer func(){if v:=recover();v!=nil{r.logger.Error("RPC 处理异常","event",req.GetEvent());resp=&pb.SendMessageResponse{Code:CodeFailed,Msg:"处理异常"};err=nil}}()
 if req==nil{return failure(CodeFailed,"请求为空"),nil}
 if len(req.Data)==0{return failure(CodeFailed,"消息体不能为空"),nil}
 if req.Event==EventHandshake{return r.handshake(ctx,req),nil}
 c,_:=ctx.Value(connKey{}).(*connState)
 if c==nil{return failure(CodeUnauthorized,"连接未认证"),nil}
 session:=c.session.Load()
 if session==nil||req.Sign==""||session.sign!=req.Sign||session.name!=req.Server{return failure(CodeUnauthorized,"sign 无效"),nil}
 if len(req.Data)>r.cfg.MaxDataBytes{return failure(CodeFailed,"消息体过大"),nil}
 if req.Event==EventPing{
  return r.handlePing(ctx),nil
 }
 r.handlerMu.RLock();handler:=r.handlers[req.Event];r.handlerMu.RUnlock()
 if handler==nil{return failure(CodeFailed,"未注册事件: "+req.Event),nil}
 out,e:=handler(ctx,req);if e!=nil{if errors.Is(e,context.DeadlineExceeded){return failure(CodeTimeout,"处理超时"),nil};return failure(CodeFailed,e.Error()),nil}
 if out==nil{out=failure(CodeSuccess,"ok")}
 if len(out.Data)>r.cfg.MaxDataBytes{return failure(CodeFailed,"响应数据过大"),nil}
 // 保留认证失败码，保证客户端只重试尚未进入业务处理的请求。
 if out.Code==CodeUnauthorized{return failure(CodeFailed,"业务不能使用保留认证错误码"),nil}
 return out,nil
}
func(r *RPC)handshake(ctx context.Context,req *pb.SendMessageRequest)*pb.SendMessageResponse{
 c,_:=ctx.Value(connKey{}).(*connState)
 if c==nil||req.Server==""||!validTime(req.Timestamp)||req.Sign!=""{return failure(CodeUnauthorized,"无效匹配消息")}
 if len(req.Data)==0||len(req.Data)>r.cfg.MaxDataBytes{return failure(CodeFailed,"匹配消息体为空或过大")}
 if r.cfg.TLS&&!verifyTLSCaller(ctx,req.Server){return failure(CodeUnauthorized,"客户端证书身份与服务器名称不一致")}
 r.handlerMu.RLock();auth:=r.auth;r.handlerMu.RUnlock()
 if !auth(ctx,req){return failure(CodeUnauthorized,"外部认证失败")}
 sign,err:=randomSign();if err!=nil{return failure(CodeFailed,"生成 sign 失败")}
 r.authMu.Lock();defer r.authMu.Unlock()
 if c.closed||ctx.Err()!=nil{return failure(CodeUnauthorized,"连接已关闭")}
 if old:=c.session.Load();old!=nil&&r.sessions[old.name]==c{delete(r.sessions,old.name)}
 if old:=r.sessions[req.Server];old!=nil&&old!=c{old.session.Store(nil)}
 c.session.Store(&session{name:req.Server,sign:sign});r.sessions[req.Server]=c
 return &pb.SendMessageResponse{Code:CodeSuccess,Msg:"ok",Data:[]byte(sign)}
}
func failure(code int32,msg string)*pb.SendMessageResponse{return &pb.SendMessageResponse{Code:code,Msg:msg}}
// ResData 将业务响应编码为 JSON。
func ResData(code int32,msg string,data any)*pb.SendMessageResponse{b,e:=json.Marshal(data);if e!=nil{return failure(CodeFailed,"JSON 编码失败")};return &pb.SendMessageResponse{Code:code,Msg:msg,Data:b}}
