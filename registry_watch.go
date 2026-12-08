package zrpc

import (
 "context"
 "errors"
 "time"
)

// watchRegistry checks ownership and restores a lost registration after Redis recovery.
// No TTL: an outage alone never frees a live node's name for another startup.
func(r *RPC)watchRegistry(ctx context.Context,reg *redisRegistry,info ServerInfo,done chan struct{}){
 defer close(done)
 ticker:=time.NewTicker(5*time.Second);defer ticker.Stop()
 failed:=false
 for{
  select{case <-ctx.Done():return;case <-ticker.C:}
  check,cancel:=context.WithTimeout(ctx,r.cfg.SendTimeout)
  err:=reg.RegisterInfo(check,info)
  cancel()
  if ctx.Err()!=nil{return}
  if errors.Is(err,ErrDuplicateServer){
   r.logger.Error("Redis 注册归属冲突，停止 RPC 服务","server",info.Name,"err",err)
   // Close waits for this watcher; invoke from another goroutine.
   go func(){_ = r.Close()}()
   return
  }
  if err!=nil{
   if !failed{r.logger.Warn("Redis 暂时不可用，自动重试","err",err)}
   failed=true
  }else if failed{
   r.logger.Info("Redis 注册已恢复","server",info.Name)
   failed=false
  }
 }
}
