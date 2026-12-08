// gRPC bindings for message.proto.
package pb

import (
 "context"
 "google.golang.org/grpc"
 "google.golang.org/grpc/codes"
 "google.golang.org/grpc/status"
)

const MessageService_SendMessage_FullMethodName = "/message.MessageService/SendMessage"
type MessageServiceClient interface {
 SendMessage(context.Context, *SendMessageRequest, ...grpc.CallOption) (*SendMessageResponse,error)
}
type messageClient struct { cc grpc.ClientConnInterface }
func NewMessageServiceClient(cc grpc.ClientConnInterface) MessageServiceClient { return &messageClient{cc:cc} }
func (c *messageClient) SendMessage(ctx context.Context, in *SendMessageRequest, opts ...grpc.CallOption) (*SendMessageResponse,error) {
 out := new(SendMessageResponse)
 if err:=c.cc.Invoke(ctx,MessageService_SendMessage_FullMethodName,in,out,opts...);err!=nil{return nil,err}
 return out,nil
}
type MessageServiceServer interface { SendMessage(context.Context,*SendMessageRequest)(*SendMessageResponse,error) }
type UnimplementedMessageServiceServer struct{}
func (UnimplementedMessageServiceServer) SendMessage(context.Context,*SendMessageRequest)(*SendMessageResponse,error){return nil,status.Error(codes.Unimplemented,"SendMessage")}
func RegisterMessageServiceServer(s grpc.ServiceRegistrar, srv MessageServiceServer){s.RegisterService(&MessageService_ServiceDesc,srv)}
func messageHandler(srv any,ctx context.Context,dec func(any)error,interceptor grpc.UnaryServerInterceptor)(any,error){
 in:=new(SendMessageRequest)
 if err:=dec(in);err!=nil{return nil,err}
 if interceptor==nil{return srv.(MessageServiceServer).SendMessage(ctx,in)}
 info:=&grpc.UnaryServerInfo{Server:srv,FullMethod:MessageService_SendMessage_FullMethodName}
 return interceptor(ctx,in,info,func(ctx context.Context,req any)(any,error){return srv.(MessageServiceServer).SendMessage(ctx,req.(*SendMessageRequest))})
}
var MessageService_ServiceDesc=grpc.ServiceDesc{
 ServiceName:"message.MessageService",HandlerType:(*MessageServiceServer)(nil),
 Methods:[]grpc.MethodDesc{{MethodName:"SendMessage",Handler:messageHandler}},
 Metadata:"pb/message.proto",
}
