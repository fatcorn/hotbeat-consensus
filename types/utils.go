package types

import (
	"reflect"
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
func GetRemoveTxsAndKeys(txs []Tx, nsTable NamespaceTable, filter func(int, Tx) bool) ([]Tx, map[Namespace][]any) {
	t0 := time.Now()
	txKeys := make(map[Namespace][]any, len(txs))
	cacheTxs := make([]Tx, len(txs))
	lastOffset := 0
	i := 0
	for _, entry := range nsTable.Entries {
		namespaceTxs := txs[lastOffset:entry.Offset]
		namespaceId := entry.NamespaceId
		lastOffset = entry.Offset
		for _, tx := range namespaceTxs {
			if filter(i, tx) {
				cacheTxs = append(cacheTxs, tx)
			}
			txKeys[namespaceId] = append(txKeys[namespaceId], tx.Key())
			i++
		}
	}
	println("GetRemoveTxsAndKeys use=", time.Since(t0).String())
	return cacheTxs, txKeys
}
