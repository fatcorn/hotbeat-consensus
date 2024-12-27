package cmap

import (
	"fmt"
	"github.com/cometbft/cometbft/types"
	"hash/crc32"
	"sync"
	"time"
)

type ShardedMap struct {
	shards     []*sync.Map
	shardCount int
}
type Value struct {
	value interface{}
	time  time.Time
}

func NewShardedMap(shardCount int) *ShardedMap {
	shards := make([]*sync.Map, shardCount)
	for i := range shards {
		shards[i] = &sync.Map{}
	}
	return &ShardedMap{shards: shards, shardCount: shardCount}
}

func (sm *ShardedMap) getShard(key any) int {
	// Serialize the key to a string representation to generate the hash.
	switch v := key.(type) {
	case types.TxKey:
		return int(crc32.ChecksumIEEE(v[:]) % uint32(sm.shardCount))
	default:
		keyStr := fmt.Sprintf("%v", key)
		return int(crc32.ChecksumIEEE([]byte(keyStr)) % uint32(sm.shardCount))
	}
}

func (sm *ShardedMap) Store(key any, value interface{}, call func()) {
	shardIndex := sm.getShard(key)
	sm.shards[shardIndex].Store(key, Value{value: value, time: time.Now()})
	call()
}

func (sm *ShardedMap) StoreIfNotExist(key any, value interface{}, call func()) bool {
	shardIndex := sm.getShard(key)
	_, exists := sm.shards[shardIndex].Load(key)
	if !exists {
		sm.shards[shardIndex].Store(key, Value{value: value, time: time.Now()})
		call()
		return true
	}

	return false
}

func (sm *ShardedMap) Load(key any) (interface{}, bool) {
	shardIndex := sm.getShard(key)
	value, exists := sm.shards[shardIndex].Load(key)
	if exists {
		return value.(Value).value, exists
	}
	return nil, exists
}

func (sm *ShardedMap) Delete(key any, call func(any any)) bool {
	shardIndex := sm.getShard(key)
	data, exists := sm.shards[shardIndex].LoadAndDelete(key)
	if exists {
		call(data.(Value).value)
	}
	return exists
}

// BatchDeleteWithTxKeys method to delete a batch of keys from the ShardedMap
func (sm *ShardedMap) BatchDeleteWithTxKeys(keys []types.TxKey, call func(any any)) {
	t0 := time.Now()

	// Create a map to hold which shards the keys belong to
	shardKeys := make([]map[any]bool, sm.shardCount)
	for i := range shardKeys {
		shardKeys[i] = make(map[any]bool)
	}

	println("BatchDelete->1 use=", time.Since(t0).String())
	t1 := time.Now()
	// Populate the shardKeys map with the keys and their corresponding shards
	for _, key := range keys {
		shardIndex := sm.getShard(key)
		shardKeys[shardIndex][key] = true
	}
	println("BatchDelete->2 use=", time.Since(t1).String())
	t2 := time.Now()
	// Lock each shard, then perform the delete operation for the corresponding keys
	for i := range shardKeys {
		if len(shardKeys[i]) == 0 {
			continue // No keys for this shard, skip it
		}
		for key := range shardKeys[i] {
			if data, exists := sm.shards[i].LoadAndDelete(key); exists {
				call(data.(Value).value)
			}
		}
	}

	println("BatchDelete->3 use=", time.Since(t2).String())
	println("BatchDelete->total use=", time.Since(t0).String())
}

// Clear method to empty the entire ShardedMap
func (sm *ShardedMap) Clear() {
	for i := range sm.shards {
		sm.shards[i] = &sync.Map{}
	}
}

// Range method to iterate over all key-value pairs in the map
func (sm *ShardedMap) Range(call func(key any, value interface{})) {
	// Iterate over all shards
	for i := range sm.shards {
		sm.shards[i].Range(func(key, value any) bool {
			call(key, value.(Value).value)
			return true
		})
	}
}

func (sm *ShardedMap) ExpiredKeys(lifetime time.Duration) []types.TxKey {
	expKeys := make([]types.TxKey, 0)
	for i := range sm.shards {
		sm.shards[i].Range(func(key, value any) bool {
			val := value.(Value)
			if time.Since(val.time) > lifetime {
				expKeys = append(expKeys, key.(types.TxKey))
			}
			return true
		})
	}
	return expKeys
}
