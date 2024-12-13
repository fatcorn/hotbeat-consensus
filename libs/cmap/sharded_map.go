package cmap

import (
	"fmt"
	"github.com/cometbft/cometbft/types"
	"hash/crc32"
	"sync"
	"time"
)

type ShardedMap struct {
	shards     []map[any]interface{}
	locks      []sync.RWMutex
	shardCount int
}

func NewShardedMap(shardCount int) *ShardedMap {
	shards := make([]map[any]interface{}, shardCount)
	locks := make([]sync.RWMutex, shardCount)
	for i := range shards {
		shards[i] = make(map[any]interface{})
	}
	return &ShardedMap{shards: shards, locks: locks, shardCount: shardCount}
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
	sm.locks[shardIndex].Lock()
	defer sm.locks[shardIndex].Unlock()
	sm.shards[shardIndex][key] = value
	call()
}

func (sm *ShardedMap) StoreIfNotExist(key any, value interface{}, call func()) bool {
	shardIndex := sm.getShard(key)
	sm.locks[shardIndex].Lock()
	defer sm.locks[shardIndex].Unlock()
	_, exists := sm.shards[shardIndex][key]
	if !exists {
		sm.shards[shardIndex][key] = value
		call()
		return true
	}

	return false
}

func (sm *ShardedMap) Load(key any) (interface{}, bool) {
	shardIndex := sm.getShard(key)
	sm.locks[shardIndex].RLock()
	defer sm.locks[shardIndex].RUnlock()
	value, exists := sm.shards[shardIndex][key]
	return value, exists
}

func (sm *ShardedMap) Delete(key any, call func(any any)) bool {
	shardIndex := sm.getShard(key)
	sm.locks[shardIndex].Lock()
	defer sm.locks[shardIndex].Unlock()
	data, exists := sm.shards[shardIndex][key]
	if exists {
		delete(sm.shards[shardIndex], key)
		call(data)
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
	//for i := range shardKeys {
	//	if len(shardKeys[i]) == 0 {
	//		continue // No keys for this shard, skip it
	//	}
	//	//这块应该是并发插入的时候，获取不到锁，导致的
	//	sm.locks[i].Lock() // Lock the shard
	//	for key := range shardKeys[i] {
	//		if data, exists := sm.shards[i][key]; exists {
	//			delete(sm.shards[i], key)
	//			call(data)
	//		}
	//	}
	//	sm.locks[i].Unlock() // Unlock the shard after deletion
	//}
	//
	var wg sync.WaitGroup
	for i := range shardKeys {
		if len(shardKeys[i]) == 0 {
			continue // No keys for this shard, skip it
		}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			sm.locks[i].Lock()
			for key := range shardKeys[i] {
				if data, exists := sm.shards[i][key]; exists {
					delete(sm.shards[i], key)
					call(data)
				}
			}
			sm.locks[i].Unlock()
		}(i)
	}
	wg.Wait()
	println("BatchDelete->3 use=", time.Since(t2).String())
	println("BatchDelete->total use=", time.Since(t0).String())
}

// Clear method to empty the entire ShardedMap
func (sm *ShardedMap) Clear() {
	for i := range sm.shards {
		sm.locks[i].Lock()                       // Lock each shard before clearing
		sm.shards[i] = make(map[any]interface{}) // Clear the shard by reinitializing the map
		sm.locks[i].Unlock()                     // Unlock after clearing
	}
}

// Range method to iterate over all key-value pairs in the map
func (sm *ShardedMap) Range(call func(key any, value interface{})) {
	// Iterate over all shards
	for i := range sm.shards {
		sm.locks[i].RLock() // Lock each shard for reading
		// Iterate over each key-value pair in the shard
		for key, value := range sm.shards[i] {
			call(key, value) // Call the provided callback for each pair
		}
		sm.locks[i].RUnlock() // Unlock after reading
	}
}

func (sm *ShardedMap) Count() int {
	total := 0
	for i := range sm.shards {
		sm.locks[i].RLock()
		total += len(sm.shards[i])
		sm.locks[i].RUnlock()
	}
	return total
}
