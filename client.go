package zrpc

import (
 "context"
 "encoding/json"
 "errors"
 "fmt"
 "sort"
 "sync"
 "time"

 "github.com/nanxiangwanwan/zrpc/pb"
 "google.golang.org/grpc"
 "google.golang.org/grpc/codes"
 "google.golang.org/grpc/connectivity"
 "google.golang.org/grpc/keepalive"
 "google.golang.org/grpc/status"
)

type clientItem struct {
 addr string
 conn *grpc.ClientConn
 client pb.MessageServiceClient
 stats *clientStats
 mu sync.Mutex
 sign string
 epoch uint64
}

type clientFlight struct{
 done chan struct{}
 cancel context.CancelFunc
 item *clientItem
 err error
}

// getClient 对同一目标合并发现、连接创建和首次认证；不同目标互不阻塞。
// 每个调用者独立等待自己的 ctx，单个等待者取消不关闭共享连接。
func(r *RPC)getClient(ctx context.Context,name string)(*clientItem,error){
 if err:=ctx.Err();err!=nil{return nil,err}
 r.clientMu.Lock()
 if r.clientsClosed{r.clientMu.Unlock();return nil,errors.New("RPC 已关闭")}
 if item:=r.clients[name];item!=nil{
  if !item.stats.disconnected.Load(){r.clientMu.Unlock();return item,nil}
  delete(r.clients,name);_ = item.conn.Close()
 }
 flight:=r.flights[name]
 if flight==nil{
  shared,cancel:=context.WithTimeout(context.Background(),r.cfg.SendTimeout)
  flight=&clientFlight{done:make(chan struct{}),cancel:cancel}
  r.flights[name]=flight
  r.flightWG.Add(1)
  go func(){defer r.flightWG.Done();r.connectClient(shared,name,flight)}()
 }
 r.clientMu.Unlock()
 select{
 case <-ctx.Done():return nil,ctx.Err()
 case <-flight.done:return flight.item,flight.err
 }
}

func(r *RPC)connectClient(ctx context.Context,name string,flight *clientFlight){
 defer flight.cancel()
 item,err:=r.createClient(ctx,name)
 if err==nil{_,err=r.authenticate(ctx,name,item)}
 r.clientMu.Lock()
 defer r.clientMu.Unlock()
 if r.clientsClosed||r.flights[name]!=flight||ctx.Err()!=nil{
  if err==nil{err=errors.New("连接创建已取消")}
 }
 if err!=nil{
  if item!=nil{_ = item.conn.Close()}
  item=nil
 }else{r.clients[name]=item}
 if r.flights[name]==flight{delete(r.flights,name)}
 flight.item,flight.err=item,err
 close(flight.done)
}

func(r *RPC)createClient(ctx context.Context,name string)(*clientItem,error){
 info,err:=r.lookupServer(ctx,name);if err!=nil{return nil,err}
 r.lifeMu.Lock();local:=r.localCertificate;closed,started:=r.closed,r.started;r.lifeMu.Unlock()
 if closed||!started{return nil,errors.New("RPC 未启动或已关闭")}
 creds,err:=peerCredentials(name,info.Fingerprint,r.cfg.TLS,local);if err!=nil{return nil,err}
 statsHandler:=&clientStats{}
 wire:=r.cfg.MaxDataBytes+64*1024
 conn,err:=grpc.NewClient(info.Addr,grpc.WithTransportCredentials(creds),grpc.WithStatsHandler(statsHandler),grpc.WithDisableRetry(),grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(wire),grpc.MaxCallRecvMsgSize(wire)),grpc.WithKeepaliveParams(keepalive.ClientParameters{Time:30*time.Second,Timeout:10*time.Second,PermitWithoutStream:true}))
 if err!=nil{return nil,err}
 return &clientItem{addr:info.Addr,conn:conn,client:pb.NewMessageServiceClient(conn),stats:statsHandler},nil
}
func(r *RPC)dropClient(name string,item *clientItem){
 r.clientMu.Lock();defer r.clientMu.Unlock()
 if r.clients[name]==item{delete(r.clients,name);_ = item.conn.Close()}
}
func waitReady(ctx context.Context,c *grpc.ClientConn)error{
 c.Connect()
 for {s:=c.GetState();switch s{case connectivity.Ready:return nil;case connectivity.Shutdown:return errors.New("连接已关闭");case connectivity.Idle:c.Connect()}
 if !c.WaitForStateChange(ctx,s){return ctx.Err()}
 }
}
func(r *RPC)authenticate(ctx context.Context,server string,item *clientItem)(string,error){
 item.mu.Lock();defer item.mu.Unlock()
 if item.sign!=""&&item.epoch==item.stats.epoch.Load()&&item.conn.GetState()==connectivity.Ready{return item.sign,nil}
 if err:=waitReady(ctx,item.conn);err!=nil{return "",err}
 epoch:=item.stats.epoch.Load()
 r.handlerMu.RLock();handler:=r.connectAuth;r.handlerMu.RUnlock()
 data,err:=generateConnectAuth(handler,server);if err!=nil{return "",err}
 if len(data)==0{return "",errors.New("匹配消息体不能为空")}
 if len(data)>r.cfg.MaxDataBytes{return "",errors.New("匹配消息体过大")}
 req:=&pb.SendMessageRequest{Server:r.cfg.Name,Timestamp:time.Now().UnixMilli(),Event:EventHandshake,Data:data}
 resp,err:=item.client.SendMessage(ctx,req);if err!=nil{return "",err}
 if resp.Code!=CodeSuccess{return "",fmt.Errorf("匹配失败: %s",resp.Msg)}
 sign:=string(resp.Data);if !validSign(sign){return "",errors.New("无效匹配响应")}
 if epoch!=item.stats.epoch.Load(){return "",errors.New("认证期间连接发生变化")}
 item.sign=sign;item.epoch=epoch
 return item.sign,nil
}
func(item *clientItem)invalidate(sign string){item.mu.Lock();if item.sign==sign{item.sign=""};item.mu.Unlock()}

// Send 向目标服务器发送同步消息，自动附带 sign。
func(r *RPC)Send(server,event string,data []byte) *pb.SendMessageResponse{
 ctx,cancel:=context.WithTimeout(context.Background(),r.cfg.SendTimeout);defer cancel()
 resp,err:=r.SendContext(ctx,server,event,data)
 if err!=nil{if errors.Is(err,context.DeadlineExceeded)||status.Code(err)==codes.DeadlineExceeded{return failure(CodeTimeout,err.Error())};return failure(CodeFailed,err.Error())}
 return resp
}
// SendContext 提供调用方取消和超时控制；不会重发执行状态未知的业务请求。
func(r *RPC)SendContext(ctx context.Context,server,event string,data []byte)(*pb.SendMessageResponse,error){
 if server==""||event==""||event==EventHandshake{return nil,errors.New("无效目标服务器或事件")}
 if len(data)==0{return nil,errors.New("消息体不能为空")}
 if len(data)>r.cfg.MaxDataBytes{return nil,errors.New("消息体过大")}
 ctx,cancel:=context.WithTimeout(ctx,r.cfg.SendTimeout);defer cancel()
 item,err:=r.getClient(ctx,server);if err!=nil{return nil,err}
 // 只有认证阶段（尚未发送业务）失败时可以丢弃连接供下次重新发现。
 for attempt:=0;attempt<2;attempt++{
  sign,e:=r.authenticate(ctx,server,item);if e!=nil{if ctx.Err()==nil||item.stats.disconnected.Load(){r.dropClient(server,item)};return nil,e}
  resp,e:=item.client.SendMessage(ctx,&pb.SendMessageRequest{Server:r.cfg.Name,Timestamp:time.Now().UnixMilli(),Event:event,Data:data,Sign:sign})
  if e!=nil{if status.Code(e)==codes.Unavailable{r.dropClient(server,item)};return nil,e}
  if resp.Code!=CodeUnauthorized{return resp,nil}
  // 此错误码仅由认证层返回，保证处理器尚未执行。
  item.invalidate(sign)
  if attempt==1{return resp,nil}
 }
 return nil,errors.New("认证失败")
}

// Disconnect 主动关闭指定服务器的出站连接，下次发送重新认证。
func(r *RPC)Disconnect(server string){
 r.clientMu.Lock()
 item:=r.clients[server];delete(r.clients,server)
 if flight:=r.flights[server];flight!=nil{delete(r.flights,server);flight.cancel()}
 r.clientMu.Unlock()
 if item!=nil{_ = item.conn.Close()}
}
type PingResult struct {ServerName string `json:"serverName"`;Address string `json:"address"`;DurationMS int64 `json:"durationMS"`;Pong *Pong `json:"pong,omitempty"`;Error string `json:"error,omitempty"`}

// GetServers 返回全部已注册的服务器信息，按名称排序。
func(r *RPC)GetServers()([]ServerInfo,error){
 ctx,cancel:=context.WithTimeout(context.Background(),r.cfg.SendTimeout);defer cancel()
 var out []ServerInfo
 if reg,ok:=r.registry.(InfoRegistry);ok{
  infos,err:=reg.ListInfo(ctx);if err!=nil{return nil,err};out=append(make([]ServerInfo,0,len(infos)),infos...)
 }else{
  entries,err:=r.registry.List(ctx);if err!=nil{return nil,err}
  out=make([]ServerInfo,0,len(entries));for name,addr:=range entries{out=append(out,ServerInfo{Name:name,Addr:addr})}
 }
 sort.Slice(out,func(i,j int)bool{return out[i].Name<out[j].Name});return out,nil
}

// GetServerNamesByGroup 精确匹配组名，空组查询未分组服务器。
func(r *RPC)GetServerNamesByGroup(group string)([]string,error){
 infos,err:=r.GetServers();if err!=nil{return nil,err}
 names:=make([]string,0);for _,info:=range infos{if info.Group==group{names=append(names,info.Name)}};return names,nil
}

// GetServerInfo 根据名称查询注册信息。
func(r *RPC)GetServerInfo(name string)(*ServerInfo,error){
 ctx,cancel:=context.WithTimeout(context.Background(),r.cfg.SendTimeout);defer cancel()
 return r.lookupServer(ctx,name)
}

func(r *RPC)lookupServer(ctx context.Context,name string)(*ServerInfo,error){
 if reg,ok:=r.registry.(InfoRegistry);ok{
  info,err:=reg.GetInfo(ctx,name);if err!=nil{return nil,err}
  if info.Name!=name||info.Addr==""{return nil,errors.New("服务器注册信息无效")}
  return &info,nil
 }
 addr,err:=r.registry.Get(ctx,name);if err!=nil{return nil,err};return &ServerInfo{Name:name,Addr:addr},nil
}
func(r *RPC)Ping(server string)(Pong,error){
 out:=r.Send(server,EventPing,[]byte("ping"));if out.Code!=CodeSuccess{return Pong{},errors.New(out.Msg)}
 var p Pong;err:=json.Unmarshal(out.Data,&p);if err==nil&&p.Time==0{return Pong{},errors.New("无效 Ping 响应或对端版本过旧")};return p,err
}
func(r *RPC)PingAll()([]PingResult,error){
 servers,err:=r.GetServers();if err!=nil{return nil,err}
 out:=make([]PingResult,len(servers));var wg sync.WaitGroup;sem:=make(chan struct{},16)
 for i,s:=range servers{sem<-struct{}{};wg.Add(1);go func(i int,s ServerInfo){defer wg.Done();defer func(){<-sem}();start:=time.Now();p,e:=r.Ping(s.Name);v:=PingResult{ServerName:s.Name,Address:s.Addr,DurationMS:time.Since(start).Milliseconds()};if e!=nil{v.Error=e.Error()}else{v.Pong=&p};out[i]=v}(i,s)}
 wg.Wait();return out,nil
}
