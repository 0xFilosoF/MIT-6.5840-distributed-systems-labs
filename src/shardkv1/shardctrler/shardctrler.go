package shardctrler

import (
	"6.5840/kvsrv1"
	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
	"6.5840/shardkv1/shardcfg"
	"6.5840/tester1"
)

const configKey = "config"

type ShardCtrler struct {
	clnt *tester.Clnt
	kvtest.IKVClerk
}

func MakeShardCtrler(clnt *tester.Clnt) *ShardCtrler {
	srv := tester.ServerName(tester.GRP0, 0)
	return &ShardCtrler{clnt: clnt, IKVClerk: kvsrv.MakeClerk(clnt, srv)}
}

// The tester calls InitController() before starting a new
// controller. In part A, this method doesn't need to do anything. In
// B and C, this method implements recovery.
func (sck *ShardCtrler) InitController() {
}

// Version zero makes a repeated initialization harmless.
func (sck *ShardCtrler) InitConfig(cfg *shardcfg.ShardConfig) {
	sck.Put(configKey, cfg.String(), 0)
}

// Called by the tester to ask the controller to change the
// configuration from the current one to new.  While the controller
// changes the configuration it may be superseded by another
// controller.
func (sck *ShardCtrler) ChangeConfigTo(new *shardcfg.ShardConfig) {
	// Your code here.
}

// Query returns an independent copy of the last published configuration.
func (sck *ShardCtrler) Query() *shardcfg.ShardConfig {
	value, _, err := sck.Get(configKey)
	if err == rpc.ErrNoKey {
		return nil
	}
	return shardcfg.FromString(value)
}
