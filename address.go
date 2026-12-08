package zrpc

import (
 "errors"
 "fmt"
 "net"
 "strconv"
 "strings"
 "syscall"
)

func localIPv4()(string,error){
 interfaces,err:=net.Interfaces();if err!=nil{return "",err}
 for _,i:=range interfaces{
  if i.Flags&net.FlagUp==0||i.Flags&net.FlagLoopback!=0{continue}
  addresses,err:=i.Addrs();if err!=nil{continue}
  for _,a:=range addresses{ip,_,err:=net.ParseCIDR(a.String());if err==nil&&ip.To4()!=nil&&!ip.IsLoopback()&&!ip.IsLinkLocalUnicast()&&!ip.IsUnspecified(){return ip.String(),nil}}
 }
 return "",errors.New("未找到可用的局域网 IPv4 地址，请配置 Addr 或 AdvertiseAddr")
}
func portRange(value string)(int,int,error){
 p:=strings.Split(value,"-");if len(p)!=2{return 0,0,errors.New("PortRange 格式应为 10000-10100")}
 a,e1:=strconv.Atoi(strings.TrimSpace(p[0]));b,e2:=strconv.Atoi(strings.TrimSpace(p[1]))
 if e1!=nil||e2!=nil||a<1||b>65535||a>b{return 0,0,errors.New("PortRange 无效")}
 return a,b,nil
}
func listen(c Config)(net.Listener,string,error){
 var l net.Listener
 var err error
 if c.Addr!=""{l,err=net.Listen("tcp",c.Addr)}else{
  a,b,e:=portRange(c.PortRange);if e!=nil{return nil,"",e}
  ip,e:=localIPv4();if e!=nil{return nil,"",e}
  for p:=a;p<=b;p++{l,err=net.Listen("tcp4",net.JoinHostPort(ip,strconv.Itoa(p)));if err==nil{break};if !errors.Is(err,syscall.EADDRINUSE){return nil,"",err}}
 }
 if err!=nil{return nil,"",err}
 host,port,err:=net.SplitHostPort(l.Addr().String());if err!=nil{l.Close();return nil,"",err}
 if c.AdvertiseAddr!=""{
  h,p,e:=net.SplitHostPort(c.AdvertiseAddr);n,pe:=strconv.Atoi(p)
  if e!=nil||pe!=nil||n<0||n>65535||h==""||(net.ParseIP(h)!=nil&&net.ParseIP(h).IsUnspecified()){l.Close();return nil,"",fmt.Errorf("AdvertiseAddr 无效: %s",c.AdvertiseAddr)}
  if n==0{p=port};return l,net.JoinHostPort(h,p),nil
 }
 if ip:=net.ParseIP(host);host==""||(ip!=nil&&ip.IsUnspecified()){
  host,err=localIPv4();if err!=nil{l.Close();return nil,"",err}
 }
 return l,net.JoinHostPort(host,port),nil
}
