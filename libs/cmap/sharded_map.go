package cmap

import (
	"fmt"
	"hash/crc32"
	"sync"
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
	keyStr := fmt.Sprintf("%v", key)
	return int(crc32.ChecksumIEEE([]byte(keyStr)) % uint32(sm.shardCount))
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
