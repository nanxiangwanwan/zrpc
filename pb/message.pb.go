// Protocol Buffers reflection bindings for message.proto.
// Regenerate with protoc and protoc-gen-go when changing the schema.
package pb

import (
 "reflect"
 "google.golang.org/protobuf/reflect/protoreflect"
 "google.golang.org/protobuf/runtime/protoimpl"
)

type SendMessageRequest struct {
 state protoimpl.MessageState
 Server string `protobuf:"bytes,1,opt,name=server,proto3" json:"server,omitempty"`
 Timestamp int64 `protobuf:"varint,2,opt,name=timestamp,proto3" json:"timestamp,omitempty"`
 Event string `protobuf:"bytes,3,opt,name=event,proto3" json:"event,omitempty"`
 Data []byte `protobuf:"bytes,4,opt,name=data,proto3" json:"data,omitempty"`
 Sign string `protobuf:"bytes,5,opt,name=sign,proto3" json:"sign,omitempty"`
 unknownFields protoimpl.UnknownFields
 sizeCache protoimpl.SizeCache
}
func (x *SendMessageRequest) Reset() {
 *x = SendMessageRequest{}
 if protoimpl.UnsafeEnabled { protoimpl.X.MessageStateOf(protoimpl.Pointer(x)).StoreMessageInfo(&messageTypes[0]) }
}
func (x *SendMessageRequest) String() string { return protoimpl.X.MessageStringOf(x) }
func (*SendMessageRequest) ProtoMessage() {}
func (x *SendMessageRequest) ProtoReflect() protoreflect.Message {
 mi := &messageTypes[0]
 if protoimpl.UnsafeEnabled && x != nil {
  ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
  if ms.LoadMessageInfo() == nil { ms.StoreMessageInfo(mi) }
  return ms
 }
 return mi.MessageOf(x)
}
func (x *SendMessageRequest) GetServer() string { if x != nil { return x.Server }; return "" }
func (x *SendMessageRequest) GetTimestamp() int64 { if x != nil { return x.Timestamp }; return 0 }
func (x *SendMessageRequest) GetEvent() string { if x != nil { return x.Event }; return "" }
func (x *SendMessageRequest) GetData() []byte { if x != nil { return x.Data }; return nil }
func (x *SendMessageRequest) GetSign() string { if x != nil { return x.Sign }; return "" }

type SendMessageResponse struct {
 state protoimpl.MessageState
 Code int32 `protobuf:"varint,1,opt,name=code,proto3" json:"code,omitempty"`
 Msg string `protobuf:"bytes,2,opt,name=msg,proto3" json:"msg,omitempty"`
 Data []byte `protobuf:"bytes,3,opt,name=data,proto3" json:"data,omitempty"`
 unknownFields protoimpl.UnknownFields
 sizeCache protoimpl.SizeCache
}
func (x *SendMessageResponse) Reset() {
 *x = SendMessageResponse{}
 if protoimpl.UnsafeEnabled { protoimpl.X.MessageStateOf(protoimpl.Pointer(x)).StoreMessageInfo(&messageTypes[1]) }
}
func (x *SendMessageResponse) String() string { return protoimpl.X.MessageStringOf(x) }
func (*SendMessageResponse) ProtoMessage() {}
func (x *SendMessageResponse) ProtoReflect() protoreflect.Message {
 mi := &messageTypes[1]
 if protoimpl.UnsafeEnabled && x != nil {
  ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
  if ms.LoadMessageInfo() == nil { ms.StoreMessageInfo(mi) }
  return ms
 }
 return mi.MessageOf(x)
}
func (x *SendMessageResponse) GetCode() int32 { if x != nil { return x.Code }; return 0 }
func (x *SendMessageResponse) GetMsg() string { if x != nil { return x.Msg }; return "" }
func (x *SendMessageResponse) GetData() []byte { if x != nil { return x.Data }; return nil }

var File_message_proto protoreflect.FileDescriptor
var rawDescriptor = []byte{10,16,112,98,47,109,101,115,115,97,103,101,46,112,114,111,116,111,18,7,109,101,115,115,97,103,101,34,136,1,10,18,83,101,110,100,77,101,115,115,97,103,101,82,101,113,117,101,115,116,18,22,10,6,115,101,114,118,101,114,24,1,32,1,40,9,82,6,115,101,114,118,101,114,18,28,10,9,116,105,109,101,115,116,97,109,112,24,2,32,1,40,3,82,9,116,105,109,101,115,116,97,109,112,18,20,10,5,101,118,101,110,116,24,3,32,1,40,9,82,5,101,118,101,110,116,18,18,10,4,100,97,116,97,24,4,32,1,40,12,82,4,100,97,116,97,18,18,10,4,115,105,103,110,24,5,32,1,40,9,82,4,115,105,103,110,34,79,10,19,83,101,110,100,77,101,115,115,97,103,101,82,101,115,112,111,110,115,101,18,18,10,4,99,111,100,101,24,1,32,1,40,5,82,4,99,111,100,101,18,16,10,3,109,115,103,24,2,32,1,40,9,82,3,109,115,103,18,18,10,4,100,97,116,97,24,3,32,1,40,12,82,4,100,97,116,97,50,90,10,14,77,101,115,115,97,103,101,83,101,114,118,105,99,101,18,72,10,11,83,101,110,100,77,101,115,115,97,103,101,18,27,46,109,101,115,115,97,103,101,46,83,101,110,100,77,101,115,115,97,103,101,82,101,113,117,101,115,116,26,28,46,109,101,115,115,97,103,101,46,83,101,110,100,77,101,115,115,97,103,101,82,101,115,112,111,110,115,101,66,35,90,33,103,105,116,104,117,98,46,99,111,109,47,110,97,110,120,105,97,110,103,119,97,110,119,97,110,47,122,114,112,99,47,112,98,98,6,112,114,111,116,111,51}
var messageTypes = make([]protoimpl.MessageInfo, 2)
func init() {
 if !protoimpl.UnsafeEnabled {
 messageTypes[0].Exporter = func(v any, i int) any { x := v.(*SendMessageRequest); switch i { case 0: return &x.state; case 1: return &x.sizeCache; case 2: return &x.unknownFields; default: return nil } }
 messageTypes[1].Exporter = func(v any, i int) any { x := v.(*SendMessageResponse); switch i { case 0: return &x.state; case 1: return &x.sizeCache; case 2: return &x.unknownFields; default: return nil } }
 }
 type marker struct{}
 out := protoimpl.TypeBuilder{
  File: protoimpl.DescBuilder{GoPackagePath:reflect.TypeOf(marker{}).PkgPath(),RawDescriptor:rawDescriptor,NumMessages:2,NumServices:1},
  GoTypes: []any{(*SendMessageRequest)(nil),(*SendMessageResponse)(nil)},
  DependencyIndexes: []int32{0,1,1,0,0,0,0},
  MessageInfos:messageTypes,
 }.Build()
 File_message_proto = out.File
}
