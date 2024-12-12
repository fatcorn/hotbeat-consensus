package types

import (
	"reflect"
	"sync"
	"time"
)

// Go lacks a simple and safe way to see if something is a typed nil.
// See:
//   - https://dave.cheney.net/2017/08/09/typed-nils-in-go-2
//   - https://groups.google.com/forum/#!topic/golang-nuts/wnH302gBa4I/discussion
//   - https://github.com/golang/go/issues/21538
func isTypedNil(o interface{}) bool {
	rv := reflect.ValueOf(o)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Ptr, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

// Returns true if it has zero length.
func isEmpty(o interface{}) bool {
	rv := reflect.ValueOf(o)
	switch rv.Kind() {
	case reflect.Array, reflect.Chan, reflect.Map, reflect.Slice, reflect.String:
		return rv.Len() == 0
	default:
		return false
	}
}

type DependModuleStoreType int

const (
	DependModuleStoreTypeKV DependModuleStoreType = iota
	DependModuleStoreTypeTransient
)

type DependModuleStoreInfo struct {
	ModuleName string
	StoreType  DependModuleStoreType
}

func DependModuleStoreInfoNew(moduleName string, storeType DependModuleStoreType) DependModuleStoreInfo {
	return DependModuleStoreInfo{
		ModuleName: moduleName,
		StoreType:  storeType,
	}
}

func NamespaceIdByNsTable(index int, nsTable NamespaceTable) Namespace {
	prefixOffset := 0
	for _, entry := range nsTable.Entries {
		if index < entry.Offset && index >= prefixOffset {
			return entry.NamespaceId
		}
		prefixOffset = entry.Offset
	}
	return Namespace(0)
}

func ListNamespaceTxs(txs []Tx, nsTable NamespaceTable) []NsTxs {
	nsTxs := make([]NsTxs, 0)
	lastOffset := 0
	for _, entry := range nsTable.Entries {
		namespaceTxs := txs[lastOffset:entry.Offset]
		namespaceId := entry.NamespaceId
		nsTxs = append(nsTxs, NsTxs{
			NamespaceId: namespaceId,
			Txs:         namespaceTxs,
		})
		lastOffset = entry.Offset
	}
	return nsTxs
}
func GetRemoveTxsAndKeys(txs []Tx, nsTable NamespaceTable, filter func(int, Tx) bool) ([]Tx, []NsTxKeys) {
	t0 := time.Now()
	txKeys := make([]NsTxKeys, 0)
	nsTxs := ListNamespaceTxs(txs, nsTable)
	cacheTxs := make([]Tx, len(txs))
	i := 0
	for _, nsTx := range nsTxs {
		namespaceId := nsTx.NamespaceId
		keys := make([]TxKey, len(nsTx.Txs))
		var wg sync.WaitGroup
		for idx, tx := range nsTx.Txs {
			if filter(i, tx) {
				cacheTxs = append(cacheTxs, tx)
			}
			wg.Add(1)
			go func(idx int, tx Tx) {
				defer wg.Done()
				keys[idx] = tx.Key()
			}(idx, tx)
			i++
		}
		wg.Wait()
		txKeys = append(txKeys, NsTxKeys{
			NamespaceId: namespaceId,
			Keys:        keys,
		})
	}

	println("GetRemoveTxsAndKeys use=", time.Since(t0).String())
	return cacheTxs, txKeys
}
