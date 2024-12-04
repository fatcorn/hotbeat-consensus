package mempool

import (
	"context"
	"encoding/hex"
	"fmt"
	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/config"
	"github.com/cometbft/cometbft/libs/clist"
	"github.com/cometbft/cometbft/libs/log"
	cmtmath "github.com/cometbft/cometbft/libs/math"
	cmtsync "github.com/cometbft/cometbft/libs/sync"
	"github.com/cometbft/cometbft/p2p"
	"github.com/cometbft/cometbft/proto/tendermint/mempool"
	"github.com/cometbft/cometbft/proxy"
	"github.com/cometbft/cometbft/types"
	cmttime "github.com/cometbft/cometbft/types/time"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// NamespaceMempool is an ordered in-memory pool for transactions before they are
// proposed in a consensus round. Transaction validity is checked using the
// CheckTx abci message before the transaction is added to the pool. The
// mempool uses a concurrent list structure for storing transactions that can
// be efficiently accessed by multiple concurrent readers.
type NamespaceMempool struct {
	height atomic.Int64 // the last block Update()'d to

	// notify listeners (ie. consensus) when txs are available
	notifiedTxsAvailable atomic.Bool
	txsAvailable         chan struct{} // fires once for each height, when the mempool is not empty

	config *config.MempoolConfig

	// Exclusive mutex for Update method to prevent concurrent execution of
	// CheckTx or ReapMaxBytesMaxGas(ReapMaxTxs) methods.
	updateMtx cmtsync.RWMutex
	preCheck  PreCheckFunc
	postCheck PostCheckFunc

	proxyAppConn proxy.AppConnMempool

	// Track whether we're rechecking txs.
	// These are not protected by a mutex and are expected to be mutated in
	// serial (ie. by abci responses which are called in serial).
	recheckCursor *clist.CElement // next expected response
	recheckEnd    *clist.CElement // re-checking stops here
	recheckWg     sync.WaitGroup

	// Map for quick access to txs to record sender in CheckTx.
	// txsMap: txKey -> CElement
	txsMap sync.Map

	// Keep a cache of already-seen txs.
	// This reduces the pressure on the proxyApp.
	cache TxCache

	logger  log.Logger
	metrics *Metrics

	txs     map[types.Namespace]*NamespaceTxs
	nsCond  sync.Cond
	nsPeers map[p2p.ID]map[types.Namespace]struct{}

	addMempoolTx chan *mempoolTx
	removeTxCh   chan types.TxKey
}

type NamespaceTxs struct {
	txs      *clist.CList // concurrent linked-list of good
	txsBytes atomic.Int64 // total size of mempool, in bytes
	txsGas   atomic.Int64
}

type NamespaceMempoolTxs struct {
	namespaceId types.Namespace
	txs         []*mempoolTx
}

var _ Mempool = &NamespaceMempool{}

// NamespaceMempoolOption sets an optional parameter on the mempool.
type NamespaceMempoolOption func(*NamespaceMempool)

// NewNamespaceMempool returns a new mempool with the given configuration and
// connection to an application.
func NewNamespaceMempool(
	cfg *config.MempoolConfig,
	proxyAppConn proxy.AppConnMempool,
	height int64,
	options ...NamespaceMempoolOption,
) *NamespaceMempool {

	mp := &NamespaceMempool{
		config:        cfg,
		proxyAppConn:  proxyAppConn,
		txs:           make(map[types.Namespace]*NamespaceTxs),
		recheckCursor: nil,
		recheckEnd:    nil,
		logger:        log.NewNopLogger(),
		metrics:       NopMetrics(),
		addMempoolTx:  make(chan *mempoolTx, cfg.Size),
		removeTxCh:    make(chan types.TxKey, cfg.Size*10),
	}

	mp.height.Store(height)

	if cfg.CacheSize > 0 {
		mp.cache = NewLRUTxCache(cfg.CacheSize)
	} else {
		mp.cache = NopTxCache{}
	}

	proxyAppConn.SetResponseCallback(mp.globalCb)

	for _, option := range options {
		option(mp)
	}
	mp.nsCond.L = &sync.Mutex{}
	mp.nsPeers = make(map[p2p.ID]map[types.Namespace]struct{})
	go mp.loop()

	return mp
}

func (mem *NamespaceMempool) getCElement(txKey types.TxKey) (*clist.CElement, bool) {
	if e, ok := mem.txsMap.Load(txKey); ok {
		return e.(*clist.CElement), true
	}
	return nil, false
}

func (mem *NamespaceMempool) getMemTx(txKey types.TxKey) *mempoolTx {
	if e, ok := mem.getCElement(txKey); ok {
		return e.Value.(*mempoolTx)
	}
	return nil
}

func (mem *NamespaceMempool) removeAllTxs() {
	for _, tx := range mem.txs {
		for e := tx.txs.Front(); e != nil; e = e.Next() {
			tx.txs.Remove(e)
			e.DetachPrev()
		}
	}

	mem.txsMap.Range(func(key, _ interface{}) bool {
		mem.txsMap.Delete(key)
		return true
	})
}

// NOTE: not thread safe - should only be called once, on startup
func (mem *NamespaceMempool) EnableTxsAvailable() {
	mem.txsAvailable = make(chan struct{}, 1)
}

// SetLogger sets the Logger.
func (mem *NamespaceMempool) SetLogger(l log.Logger) {
	mem.logger = l
}

// WithPreCheck sets a filter for the mempool to reject a tx if f(tx) returns
// false. This is ran before CheckTx. Only applies to the first created block.
// After that, Update overwrites the existing value.
func WithPreCheckNamespace(f PreCheckFunc) NamespaceMempoolOption {
	return func(mem *NamespaceMempool) { mem.preCheck = f }
}

// WithPostCheck sets a filter for the mempool to reject a tx if f(tx) returns
// false. This is ran after CheckTx. Only applies to the first created block.
// After that, Update overwrites the existing value.
func WithPostCheckNamespace(f PostCheckFunc) NamespaceMempoolOption {
	return func(mem *NamespaceMempool) { mem.postCheck = f }
}

// WithMetrics sets the metrics.
func WithMetricsNamespace(metrics *Metrics) NamespaceMempoolOption {
	return func(mem *NamespaceMempool) { mem.metrics = metrics }
}

// Safe for concurrent use by multiple goroutines.
func (mem *NamespaceMempool) Lock() {
	println("namespace mempool lock", "now time ", time.Now().String())
	mem.updateMtx.Lock()
}

// Safe for concurrent use by multiple goroutines.
func (mem *NamespaceMempool) Unlock() {
	mem.updateMtx.Unlock()
}

// Safe for concurrent use by multiple goroutines.
func (mem *NamespaceMempool) Size() int {
	//totaLen := 0
	//for _, nsTxs := range mem.txs {
	//	totaLen += nsTxs.txs.Len()
	//}
	totalLen := 0
	for _, nsTxs := range mem.txs {
		for e := nsTxs.txs.Front(); e != nil; e = e.Next() {
			memTx := e.Value.(*mempoolTx)
			if memTx.status == Pending {
				totalLen++
			}
		}
	}
	return totalLen
}

// Safe for concurrent use by multiple goroutines.
func (mem *NamespaceMempool) SizeBytes() int64 {
	totalBytes := int64(0)
	for _, nsTxs := range mem.txs {
		totalBytes += nsTxs.txsBytes.Load()
	}
	return totalBytes
}
func (mem *NamespaceMempool) SizeGas() int64 {
	totalGas := int64(0)
	for _, nsTxs := range mem.txs {
		totalGas += nsTxs.txsGas.Load()
	}
	return totalGas
}

// Lock() must be help by the caller during execution.
func (mem *NamespaceMempool) FlushAppConn() error {
	err := mem.proxyAppConn.Flush(context.TODO())
	if err != nil {
		return ErrFlushAppConn{Err: err}
	}

	return nil
}

// XXX: Unsafe! Calling Flush may leave mempool in inconsistent state.
func (mem *NamespaceMempool) Flush() {
	mem.updateMtx.RLock()
	defer mem.updateMtx.RUnlock()
	for _, tx := range mem.txs {
		tx.txsBytes.Store(0)
		tx.txsGas.Store(0)
	}
	mem.cache.Reset()

	mem.removeAllTxs()
}

// TxsFront returns the first transaction in the ordered list for peer
// goroutines to call .NextWait() on.
// FIXME: leaking implementation details!
//
// Safe for concurrent use by multiple goroutines.
func (mem *NamespaceMempool) TxsFront(namespaceId types.Namespace) *clist.CElement {
	// Retrieve the front transaction from the namespace with the most transactions
	nsTxs, ok := mem.txs[namespaceId]
	if !ok {
		return nil // Return nil if the namespace does not exist or has no transactions
	}
	for {
		elem := nsTxs.txs.Front()
		if elem == nil {
			return elem
		}
		memTx := elem.Value.(*mempoolTx)
		if memTx.status == Pending {
			return elem
		}
	}
}

// TxsWaitChan returns a channel to wait on transactions. It will be closed
// once the mempool is not empty (ie. the internal `mem.txs` has at least one
// element)
//
// Safe for concurrent use by multiple goroutines.
func (mem *NamespaceMempool) TxsWaitChan(namespaceId types.Namespace) <-chan struct{} {
	return mem.txs[namespaceId].txs.WaitChan()
}

// It blocks if we're waiting on Update() or Reap().
// cb: A callback from the CheckTx command.
//
//	It gets called from another goroutine.
//
// CONTRACT: Either cb will get called, or err returned.
//
// Safe for concurrent use by multiple goroutines.
func (mem *NamespaceMempool) CheckTx(
	tx types.Tx,
	cb func(*abci.ResponseCheckTx),
	txInfo TxInfo,
) error {
	//mem.updateMtx.RLock()
	// use defer to unlock mutex because application (*local client*) might panic
	//defer mem.updateMtx.RUnlock()
	return mem.internalCheckTx(tx, cb, txInfo)
}

// Global callback that will be called after every ABCI response.
// Having a single global callback avoids needing to set a callback for each request.
// However, processing the checkTx response requires the peerID (so we can track which txs we heard from who),
// and peerID is not included in the ABCI request, so we have to set request-specific callbacks that
// include this information. If we're not in the midst of a recheck, this function will just return,
// so the request specific callback can do the work.
//
// When rechecking, we don't need the peerID, so the recheck callback happens
// here.
func (mem *NamespaceMempool) globalCb(req *abci.Request, res *abci.Response) {
	if mem.recheckCursor == nil {
		return
	}

	mem.metrics.RecheckTimes.Add(1)
	mem.resCbRecheck(req, res)

	// update metrics
	mem.metrics.Size.Set(float64(mem.Size()))
}

// Request specific callback that should be set on individual reqRes objects
// to incorporate local information when processing the response.
// This allows us to track the peer that sent us this tx, so we can avoid sending it back to them.
// NOTE: alternatively, we could include this information in the ABCI request itself.
//
// External callers of CheckTx, like the RPC, can also pass an externalCb through here that is called
// when all other response processing is complete.
//
// Used in CheckTx to record PeerID who sent us the tx.
func (mem *NamespaceMempool) reqResCb(
	tx []byte,
	txInfo TxInfo,
	externalCb func(*abci.ResponseCheckTx),
) func(res *abci.Response) {
	return func(res *abci.Response) {
		//if mem.recheckCursor != nil {
		//	// this should never happen
		//	panic("recheck cursor is not nil in reqResCb")
		//}

		mem.resCbFirstTime(tx, txInfo, res)

		// update metrics
		mem.metrics.Size.Set(float64(mem.Size()))
		mem.metrics.SizeBytes.Set(float64(mem.SizeBytes()))

		// passed in by the caller of CheckTx, eg. the RPC
		if externalCb != nil {
			externalCb(res.GetCheckTx())
		}
	}
}

// Called from:
//   - resCbFirstTime (lock not held) if tx is valid
func (mem *NamespaceMempool) addTx(memTx *mempoolTx) {
	mem.updateMtx.Lock()
	defer mem.updateMtx.Unlock()
	if _, ok := mem.getCElement(memTx.tx.Key()); ok {
		return
	}
	tx, ok := mem.txs[memTx.namespaceId]
	if !ok {
		mem.logger.Info("addTx add new namespace.", "namespaceId=", memTx.namespaceId)
		// If the namespaceId does not exist, initialize it
		tx = &NamespaceTxs{
			txs: clist.New(),
		}
		mem.txs[memTx.namespaceId] = tx
		go func() {
			mem.nsCond.L.Lock()
			defer mem.nsCond.L.Unlock()
			mem.nsCond.Broadcast()
		}()
	}

	e := tx.txs.PushBack(memTx)
	mem.txsMap.Store(memTx.tx.Key(), e)
	tx.txsBytes.Add(int64(len(memTx.tx)))
	tx.txsGas.Add(memTx.gasWanted)
	mem.metrics.TxSizeBytes.Observe(float64(len(memTx.tx)))
	mem.logger.Info("addTx add mempool", "hash", hex.EncodeToString(memTx.tx.Hash()))
}

// RemoveTxByKey removes a transaction from the mempool by its TxKey index.
// Called from:
//   - Update (lock held) if tx was committed
//   - resCbRecheck (lock not held) if tx was invalidated
func (mem *NamespaceMempool) RemoveTxByKey(txKey types.TxKey) error {
	if elem, ok := mem.getCElement(txKey); ok {
		memTx := elem.Value.(*mempoolTx)
		namespaceId := memTx.namespaceId
		memTx.status = Deleted

		mem.txs[namespaceId].txsBytes.Add(int64(-len(memTx.tx)))
		mem.txs[namespaceId].txsGas.Add(-memTx.gasWanted)

		mem.removeTxCh <- txKey

		return nil
	}
	return ErrTxNotFound
}

func (mem *NamespaceMempool) isFull(txSize int) error {
	var (
		memSize  = mem.Size()
		txsBytes = mem.SizeBytes()
	)

	if memSize >= mem.config.Size || int64(txSize)+txsBytes > mem.config.MaxTxsBytes {
		return ErrMempoolIsFull{
			NumTxs:      memSize,
			MaxTxs:      mem.config.Size,
			TxsBytes:    txsBytes,
			MaxTxsBytes: mem.config.MaxTxsBytes,
		}
	}

	return nil
}

// callback, which is called after the app checked the tx for the first time.
//
// The case where the app checks the tx for the second and subsequent times is
// handled by the resCbRecheck callback.
func (mem *NamespaceMempool) resCbFirstTime(
	tx []byte,
	txInfo TxInfo,
	res *abci.Response,
) {
	switch r := res.Value.(type) {
	case *abci.Response_CheckTx:
		var postCheckErr error
		if mem.postCheck != nil {
			postCheckErr = mem.postCheck(tx, r.CheckTx)
		}
		if (r.CheckTx.Code == abci.CodeTypeOK) && postCheckErr == nil {
			// Check mempool isn't full again to reduce the chance of exceeding the
			// limits.
			if err := mem.isFull(len(tx)); err != nil {
				// remove from cache (mempool might have a space later)
				//mem.cache.Remove(tx)
				mem.logger.Error(err.Error())
				return
			}

			defer func() {
				if r.CheckTx.PacketMsg != nil {
					packetMemTx := &mempoolTx{
						height:      mem.height.Load(),
						gasWanted:   r.CheckTx.GasWanted, // todo use check transfer tx gas wanted ok?
						tx:          r.CheckTx.PacketMsg,
						namespaceId: txInfo.NamespaceId, // use the same namespaceId with the first tx
					}
					packetMemTx.addSender(txInfo.SenderID)
					mem.logger.Info(
						"added good transaction packet msg",
						"tx", hex.EncodeToString(types.Tx(packetMemTx.tx).Hash()),
						"res", r,
						"height", mem.height.Load(),
						"total", mem.Size(),
					)
					mem.addTx(packetMemTx)
					mem.notifyTxsAvailable()
				}
			}()

			// Check transaction not already in the mempool
			if e, ok := mem.txsMap.Load(types.Tx(tx).Key()); ok {
				memTx := e.(*clist.CElement).Value.(*mempoolTx)
				memTx.addSender(txInfo.SenderID)
				mem.logger.Debug(
					"transaction already there, not adding it again",
					"tx", types.Tx(tx).Hash(),
					"res", r,
					"height", mem.height.Load(),
					"total", mem.Size(),
				)
				return
			}

			memTx := &mempoolTx{
				height:      mem.height.Load(),
				gasWanted:   r.CheckTx.GasWanted,
				tx:          tx,
				namespaceId: txInfo.NamespaceId,
			}
			memTx.addSender(txInfo.SenderID)
			mem.addTx(memTx)
			mem.logger.Debug(
				"added good transaction",
				"tx", hex.EncodeToString(types.Tx(tx).Hash()),
				"res", r,
				"height", mem.height.Load(),
				"total", mem.Size(),
			)
			mem.notifyTxsAvailable()
		} else {
			// ignore bad transaction
			mem.logger.Info(
				"rejected bad transaction",
				"tx", hex.EncodeToString(types.Tx(tx).Hash()),
				"peerID", txInfo.SenderP2PID,
				"res", r,
				"err", postCheckErr,
			)
			mem.metrics.FailedTxs.Add(1)

			if !mem.config.KeepInvalidTxsInCache {
				// remove from cache (it might be good later)
				mem.cache.Remove(tx)
			}
		}

	default:
		// ignore other messages
	}
}

// callback, which is called after the app rechecked the tx.
//
// The case where the app checks the tx for the first time is handled by the
// resCbFirstTime callback.
func (mem *NamespaceMempool) resCbRecheck(req *abci.Request, res *abci.Response) {
	switch r := res.Value.(type) {
	case *abci.Response_CheckTx:
		tx := req.GetCheckTx().Tx

		var postCheckErr error
		if mem.postCheck != nil {
			postCheckErr = mem.postCheck(tx, r.CheckTx)
		}

		if (r.CheckTx.Code != abci.CodeTypeOK) || postCheckErr != nil {
			// Tx became invalidated due to newly committed block.
			mem.logger.Info("tx is no longer valid", "tx", hex.EncodeToString(types.Tx(tx).Hash()), "res", r, "err", postCheckErr)
			if err := mem.RemoveTxByKey(types.Tx(tx).Key()); err != nil {
				mem.logger.Debug("Transaction could not be removed from mempool", "err", err)
			}
			// We remove the invalid tx from the cache because it might be good later
			if !mem.config.KeepInvalidTxsInCache {
				mem.cache.Remove(tx)
			}
		}
	default:
		// ignore other messages
	}
}

// Safe for concurrent use by multiple goroutines.
func (mem *NamespaceMempool) TxsAvailable() <-chan struct{} {
	return mem.txsAvailable
}

func (mem *NamespaceMempool) notifyTxsAvailable() {
	if mem.Size() == 0 {
		return
	}
	if mem.txsAvailable != nil && mem.notifiedTxsAvailable.CompareAndSwap(false, true) {
		// channel cap is 1, so this will send once
		select {
		case mem.txsAvailable <- struct{}{}:
		default:
		}
	}
}

// ReapMaxBytesMaxGas Safe for concurrent use by multiple goroutines.
func (mem *NamespaceMempool) ReapMaxBytesMaxGas(maxBytes, maxGas int64) types.Txs {
	return nil
}

// ReapMaxBytesMaxGasNsTable safely handles concurrent use by multiple goroutines.
func (mem *NamespaceMempool) ReapMaxBytesMaxGasNsTable(maxBytes, maxGas int64, txs types.Txs, nsTable *types.NamespaceTable) (types.Txs, types.NamespaceTable) {
	var (
		overflowRatio float64
		totalBytes    int64
		totalGas      int64
		nsMemTxs      []NamespaceMempoolTxs
	)

	// List the transactions in namespaces and their total sizes.
	nsMemTxs, totalBytes, totalGas = mem.ListNamespaceMemTxs(txs, nsTable)

	// Early exit if no overflow conditions are met.
	if (maxBytes == -1 || totalBytes <= maxBytes) && (maxGas == -1 || totalGas <= maxGas) {
		return txs, *nsTable
	}

	// Initialize ratios and compute the overflow ratios only if applicable.
	overflowBytesRatio := 0.0
	overflowGasRatio := 0.0

	if maxBytes > -1 && totalBytes > maxBytes {
		overflowBytesRatio = float64(maxBytes) / float64(totalBytes)
	}

	if maxGas > -1 && totalGas > maxGas {
		overflowGasRatio = float64(maxGas) / float64(totalGas)
	}

	// Choose the larger overflow ratio.
	overflowRatio = math.Max(overflowBytesRatio, overflowGasRatio)

	// Prepare the new list of transactions with the adjusted limits.
	nsTxs := make([]NamespaceMempoolTxs, 0, len(nsMemTxs))

	for _, nsMemTx := range nsMemTxs {
		memTxs := nsMemTx.txs
		namespaceId := nsMemTx.namespaceId

		// Apply the limit based on the overflow ratio.
		limit := len(memTxs)
		if overflowRatio > 0 {
			limit = int(math.Ceil(overflowRatio * float64(len(memTxs))))
		}

		// Limit the number of transactions in the namespace if necessary.
		if limit < len(memTxs) {
			memTxs = memTxs[:limit]
		}

		// Append the adjusted namespace transactions.
		nsTxs = append(nsTxs, NamespaceMempoolTxs{
			namespaceId: namespaceId,
			txs:         memTxs,
		})
	}

	// Reap the transactions and return the result.
	return mem.reapNsTxs(nsTxs, maxBytes, maxGas)
}

func (mem *NamespaceMempool) ListNamespaceMemTxs(txs types.Txs, nsTable *types.NamespaceTable) ([]NamespaceMempoolTxs, int64, int64) {
	nsTxs := make([]NamespaceMempoolTxs, 0)
	lastOffset := 0
	totalBytes := int64(0)
	totalGas := int64(0)
	for _, entry := range nsTable.Entries {
		namespaceTxs := txs[lastOffset:entry.Offset]
		memTxs, memTotalBytes, memTotalGas := mem.ToMemTxs(entry.NamespaceId, namespaceTxs)
		nsTxs = append(nsTxs, NamespaceMempoolTxs{
			namespaceId: entry.NamespaceId,
			txs:         memTxs,
		})
		lastOffset = entry.Offset
		totalBytes += memTotalBytes
		totalGas += memTotalGas
	}
	return nsTxs, totalBytes, totalGas
}

func (mem *NamespaceMempool) ToMemTxs(namespaceId types.Namespace, txs types.Txs) ([]*mempoolTx, int64, int64) {
	nsMemTxs := make([]*mempoolTx, 0)
	totalBytes := int64(0)
	totalGas := int64(0)
	for _, tx := range txs {
		if elem, ok := mem.getCElement(tx.Key()); ok {
			memTx := elem.Value.(*mempoolTx)
			if memTx.namespaceId != namespaceId {
				panic("to mempool txs namespace id not match!")
			}
			nsMemTxs = append(nsMemTxs, memTx)
			totalBytes += int64(len(tx))
			totalGas += memTx.gasWanted
		}
	}
	return nsMemTxs, totalBytes, totalGas
}

func (mem *NamespaceMempool) GetTxsForKeys(txKeys []types.TxKey, oldTxs types.Txs, peerTxs types.Txs) (types.Txs, types.Txs, []types.TxKey) {
	//mem.updateMtx.RLock()
	//defer mem.updateMtx.RUnlock()

	txs := make([]types.Tx, 0, len(txKeys))
	notFindTxs := make([]types.TxKey, 0, len(txKeys))
	for _, txKey := range txKeys {
		if elem, ok := mem.getCElement(txKey); ok {
			tx := elem.Value.(*mempoolTx)
			txs = append(txs, tx.tx)
		} else if elem, ok := mem.cache.Get(txKey); ok {
			mem.logger.Debug("Get tx by hash not find,at mempool cache find", "tx hash", hex.EncodeToString(txKey.ToProto().TxKey), "elem value", elem.Value)
			tx := elem.Value.(types.Tx)
			txs = append(txs, tx)
		} else {
			find := false
			for i, tx := range oldTxs {
				if tx.Key() == txKey {
					txs = append(txs, tx)
					oldTxs[i] = []byte{}
					mem.logger.Debug("Get tx by hash not find,at txs found", "tx hash", hex.EncodeToString(txKey.ToProto().TxKey), "oldTxs length", oldTxs.Len())
					find = true
					break
				}
			}
			if !find {
				for _, tx := range peerTxs {
					if tx.Key() == txKey {
						txs = append(txs, tx)
						mem.logger.Debug("Get tx by hash not find,at peer txs found", "tx hash", hex.EncodeToString(txKey.ToProto().TxKey))
						find = true
						break
					}
				}
			}
			if !find {
				notFindTxs = append(notFindTxs, txKey)
				mem.logger.Debug("Get tx by hash not find", "tx hash", hex.EncodeToString(txKey.ToProto().TxKey), "old txs length", oldTxs.Len(), "peer txs", peerTxs.Len())
			}
		}
	}
	return txs, oldTxs, notFindTxs
}

func (mem *NamespaceMempool) RemoveNotExistTx(txs types.Txs) (types.Txs, types.NamespaceTable) {
	mem.updateMtx.RLock()
	defer mem.updateMtx.RUnlock()
	var nsTable types.NamespaceTable
	nsTable.Entries = make([]types.NamespaceTableEntries, 0)

	var nId types.Namespace
	offset := 0

	var newTxs types.Txs
	for index, tx := range txs {
		if elem, ok := mem.getCElement(tx.Key()); ok {
			mtx := elem.Value.(*mempoolTx)
			if mtx.namespaceId != nId && index > 0 {
				nsTable.Entries = append(nsTable.Entries, types.NamespaceTableEntries{
					NamespaceId: nId,
					Offset:      offset,
				})
			}
			offset++
			nId = mtx.namespaceId
			newTxs = append(newTxs, tx)
		}
	}
	if len(nsTable.Entries) > 0 {
		lastEn := nsTable.Entries[len(nsTable.Entries)-1]
		if lastEn.Offset < offset && lastEn.NamespaceId != nId {
			nsTable.Entries = append(nsTable.Entries, types.NamespaceTableEntries{
				NamespaceId: nId,
				Offset:      offset,
			})
		}
	} else if offset > 0 {
		nsTable.Entries = append(nsTable.Entries, types.NamespaceTableEntries{
			NamespaceId: nId,
			Offset:      offset,
		})
	}
	return newTxs, nsTable
}

// reapNsTxs reap namespace txs result
func (mem *NamespaceMempool) reapNsTxs(nsTxs []NamespaceMempoolTxs, maxBytes, maxGas int64) (types.Txs, types.NamespaceTable) {
	var (
		totalGas    int64
		runningSize int64
		nsTable     types.NamespaceTable
	)
	// TODO: we will get a performance boost if we have a good estimate of avg
	// size per tx, and set the initial capacity based off of that.
	// txs := make([]types.Tx, 0, cmtmath.MinInt(mem.txs.Len(), max/mem.avgTxSize))
	txs := make([]types.Tx, 0)
	// Assuming nsTable.Entries should be a slice of NamespaceTableEntries
	nsTable.Entries = make([]types.NamespaceTableEntries, 0, len(nsTxs))

	offset := 0
	for _, nsTx := range nsTxs {
		memTxs := nsTx.txs
		for _, memTx := range memTxs {
			dataSize := types.ComputeProtoSizeForTxs([]types.Tx{memTx.tx})
			// Check total size requirement
			if maxBytes > -1 && runningSize+dataSize > maxBytes {
				break
			}
			runningSize += dataSize

			// Check total gas requirement.
			// If maxGas is negative, skip this check.
			// Since newTotalGas < masGas, which
			// must be non-negative, it follows that this won't overflow.
			newTotalGas := totalGas + memTx.gasWanted
			if maxGas > -1 && newTotalGas > maxGas {
				break
			}

			txs = append(txs, memTx.tx)
			totalGas = newTotalGas
			offset++
		}
		nsTable.Entries = append(nsTable.Entries, types.NamespaceTableEntries{
			NamespaceId: nsTx.namespaceId,
			Offset:      offset,
		})
	}
	return txs, nsTable
}

// ReapMaxTxs Safe for concurrent use by multiple goroutines.
func (mem *NamespaceMempool) ReapMaxTxs(max int) types.Txs {
	mem.updateMtx.RLock()
	defer mem.updateMtx.RUnlock()

	if max < 0 {
		max = mem.Size()
	}

	txs := make([]types.Tx, 0, cmtmath.MinInt(mem.Size(), max))
	for _, tx := range mem.txs {
		for e := tx.txs.Front(); e != nil; e = e.Next() {
			memTx := e.Value.(*mempoolTx)
			if memTx.status == Pending {
				txs = append(txs, memTx.tx)
			}
		}
	}

	return txs
}

// ReapMaxTxsNsTable Safe for concurrent use by multiple goroutines.
func (mem *NamespaceMempool) ReapMaxTxsNsTable(max int) (types.Txs, types.NamespaceTable) {
	mem.updateMtx.RLock()
	defer mem.updateMtx.RUnlock()

	if max < 0 {
		max = mem.Size()
	}
	var nsTable types.NamespaceTable
	nsTable.Entries = make([]types.NamespaceTableEntries, 0, max)

	txs := make([]types.Tx, 0, cmtmath.MinInt(mem.Size(), max))

	offset := 0
	for namespaceId, tx := range mem.txs {
		for e := tx.txs.Front(); e != nil && len(txs) < max; e = e.Next() {
			memTx := e.Value.(*mempoolTx)
			if memTx.status == Pending {
				txs = append(txs, memTx.tx)
				offset++
			}
		}
		if len(txs) > 0 {
			nsTable.Entries = append(nsTable.Entries, types.NamespaceTableEntries{
				NamespaceId: namespaceId,
				Offset:      offset,
			})
		}
	}
	return txs, nsTable
}

// Lock() must be help by the caller during execution.
func (mem *NamespaceMempool) Update(
	height int64,
	txs types.Txs,
	txResults []*abci.ExecTxResult,
	preCheck PreCheckFunc,
	postCheck PostCheckFunc,
	recheck bool,
	recheckTxs []mempool.Txs,
	sortTx SortTxFunc,
) error {
	startTime := time.Now()

	// Set height
	mem.height.Store(height)
	mem.notifiedTxsAvailable.Store(false)

	if preCheck != nil {
		mem.preCheck = preCheck
	}
	if postCheck != nil {
		mem.postCheck = postCheck
	}
	t1 := time.Now()

	for i, tx := range txs {
		if txResults[i].Code == abci.CodeTypeOK {
			// Add valid committed tx to the cache (if missing).
			_ = mem.cache.Push(tx)
		} else if !mem.config.KeepInvalidTxsInCache {
			// Allow invalid transactions to be resubmitted.
			mem.cache.Remove(tx)
		}

		// Remove committed tx from the mempool.
		//
		// Note an evil proposer can drop valid txs!
		// Mempool before:
		//   100 -> 101 -> 102
		// Block, proposed by an evil proposer:
		//   101 -> 102
		// Mempool after:
		//   100
		// https://github.com/tendermint/tendermint/issues/3322.
		mem.logger.Info("Remove tx by key ", "hash", hex.EncodeToString(tx.Hash()), "height", height, "code", txResults[i].Code)

		if err := mem.RemoveTxByKey(tx.Key()); err != nil {
			mem.logger.Info("Committed transaction not in local mempool (not an error)",
				"key", hex.EncodeToString(tx.Hash()),
				"error", err.Error())

			for namespaceId, ntx := range mem.txs {
				for e := ntx.txs.Front(); e != nil; e = e.Next() {
					memTx := e.Value.(*mempoolTx)
					if memTx.tx.Key() == tx.Key() {
						mem.txs[namespaceId].txs.Remove(e)
						e.DetachPrev()
						mem.txs[namespaceId].txsBytes.Add(int64(-len(memTx.tx)))
						mem.txs[namespaceId].txsGas.Add(-memTx.gasWanted)
					}
					mem.logger.Info("mempool txs", "hash", hex.EncodeToString(memTx.tx.Hash()), "namespaceId", namespaceId)
				}

			}

		}
	}

	t2 := time.Now()

	// Either recheck non-committed txs to see if they became invalid
	// or just notify there're some txs left.
	if mem.config.Recheck && recheck {
		s1 := time.Now()
		mem.recheckTxs(recheckTxs, sortTx)
		mem.logger.Info("recheck txs", "numtxs", mem.Size(), "height", height, "use", time.Since(s1).String())

		// At this point, mem.txs are being rechecked.
		// mem.recheckCursor re-scans mem.txs and possibly removes some txs.
		// Before mem.Reap(), we should wait for mem.recheckCursor to be nil.
	} else {
		if mem.Size() > 0 {
			mem.notifyTxsAvailable()
		}
	}

	// Update metrics
	mem.metrics.Size.Set(float64(mem.Size()))
	mem.metrics.SizeBytes.Set(float64(mem.SizeBytes()))

	t3 := time.Now()

	fmt.Printf("NamespaceMempool Update spend time t1 %v, t2 %v, t3 %v \n", t1.Sub(startTime).String(), t2.Sub(t1).String(), t3.Sub(t2).String())

	return nil
}

func (mem *NamespaceMempool) recheckTxs2(recheckTxs []mempool.Txs, sortTx SortTxFunc) {
	if mem.Size() == 0 {
		return
	}

	for _, tx := range mem.txs {
		mem.recheckCursor = tx.txs.Front()
		mem.recheckEnd = tx.txs.Back()

		// Push txs to proxyAppConn
		// NOTE: globalCb may be called concurrently.
		for e := tx.txs.Front(); e != nil; e = e.Next() {
			memTx := e.Value.(*mempoolTx)
			_, err := mem.proxyAppConn.CheckTxAsync(context.TODO(), &abci.RequestCheckTx{
				Tx:          memTx.tx,
				Type:        abci.CheckTxType_Recheck,
				NamespaceId: uint64(memTx.namespaceId),
			})
			if err != nil {
				mem.logger.Error("recheckTx", err, "err")
				return
			}
		}
	}
}

func (mem *NamespaceMempool) recheckTxs(recheckTxs []mempool.Txs, sortTx SortTxFunc) {
	s1 := cmttime.Now()

	if len(recheckTxs) == 0 {
		return
	}

	recheckTxMap := make(map[types.Namespace][]types.Tx)
	recheckTxNamespace := make(map[string]types.Namespace)
	for _, tx := range recheckTxs {
		txs := recheckTxMap[types.Namespace(tx.Namespace)]
		txs = append(txs, tx.Txs[0])
		recheckTxMap[types.Namespace(tx.Namespace)] = txs
		txHash := hex.EncodeToString(types.Tx(tx.Txs[0]).Hash())
		recheckTxNamespace[txHash] = types.Namespace(tx.Namespace)
	}

	var txs types.Txs

	var mempoolTxs []mempoolTx
	var nsTable types.NamespaceTable
	nsTable.Entries = make([]types.NamespaceTableEntries, 0)

	offset := 0
	memTxNamespace := make(map[string]types.Namespace)
	recheckCursor := &clist.CElement{}
	for namespaceId, tx := range mem.txs {

		// Push txs to proxyAppConn
		// NOTE: globalCb may be called concurrently.
		for e := tx.txs.Front(); e != nil; e = e.Next() {
			recheckCursor = e
			memTx := e.Value.(*mempoolTx)
			mem.logger.Debug("Recheck remove tx by key ", "hash", hex.EncodeToString(memTx.tx.Hash()), "recheckCursor", recheckCursor, "e", e, "tx", hex.EncodeToString(memTx.tx))
			txs = append(txs, memTx.tx)
			mempoolTxs = append(mempoolTxs, *memTx)
			offset++
			txHash := hex.EncodeToString(memTx.tx.Hash())
			memTxNamespace[txHash] = namespaceId
		}
		namespaceTxs := recheckTxMap[namespaceId]
		if len(namespaceTxs) > 0 {
			txs = append(txs, namespaceTxs...)
			offset = offset + len(namespaceTxs)
			delete(recheckTxMap, namespaceId)
		}

		nsTable.Entries = append(nsTable.Entries, types.NamespaceTableEntries{
			NamespaceId: namespaceId,
			Offset:      offset,
		})
	}
	for namespaceId, namespaceTx := range recheckTxMap {
		offset += len(namespaceTx)
		nsTable.Entries = append(nsTable.Entries, types.NamespaceTableEntries{
			NamespaceId: namespaceId,
			Offset:      offset,
		})
	}
	s2 := cmttime.Now()

	tx, err := sortTx(txs, nsTable)
	if err != nil {
		mem.logger.Error("recheckTx sort tx error", "err", err)
		return
	}
	s3 := cmttime.Now()

	for _, memTx := range tx.Txs {

		// Push txs to proxyAppConn
		// NOTE: globalCb may be called concurrently.
		txHash := hex.EncodeToString(types.Tx(memTx).Hash())
		namespace, ok := recheckTxNamespace[txHash]
		if ok {
			mem.logger.Debug("re check internal tx", "tx hash", txHash, "now time", cmttime.Now().String())
			txInfo := TxInfo{NamespaceId: types.Namespace(namespace)}

			err := mem.internalCheckTx(memTx, nil, txInfo)
			if err != nil {
				mem.logger.Error("recheckTx internal check tx ", "err", err)
				return
			}
		}
		namespaceId, memOk := memTxNamespace[txHash]
		if memOk {
			mem.recheckCursor = recheckCursor
			mem.logger.Debug("re check async tx", "tx hash", txHash, "now time", cmttime.Now().String(), "tx", hex.EncodeToString(memTx))
			_, err := mem.proxyAppConn.CheckTxAsync(context.TODO(), &abci.RequestCheckTx{
				Tx:          memTx,
				Type:        abci.CheckTxType_Recheck,
				NamespaceId: uint64(namespaceId),
			})
			if err != nil {
				mem.logger.Error("recheckTx tx async ", "err", err)
				mem.recheckCursor = nil
				return
			}

		}
		mem.recheckCursor = nil
	}

	s4 := cmttime.Now()

	mem.logger.Info("recheck tx =================", "appent txs", s2.Sub(s1).String(), "sort txs ", s3.Sub(s2).String(), "recheck tx", s4.Sub(s3).String(), "mempool txs", len(mempoolTxs), "total txs", len(tx.Txs))

}

func (mem *NamespaceMempool) internalCheckTx(
	tx types.Tx,
	cb func(*abci.ResponseCheckTx),
	txInfo TxInfo,
) error {

	txSize := len(tx)

	if err := mem.isFull(txSize); err != nil {
		return err
	}

	if txSize > mem.config.MaxTxBytes {
		return ErrTxTooLarge{
			Max:    mem.config.MaxTxBytes,
			Actual: txSize,
		}
	}

	if mem.preCheck != nil {
		if err := mem.preCheck(tx); err != nil {
			return ErrPreCheck{Err: err}
		}
	}

	// NOTE: proxyAppConn may error if tx buffer is full
	if err := mem.proxyAppConn.Error(); err != nil {
		return ErrAppConnMempool{Err: err}
	}

	if !mem.cache.Push(tx) { // if the transaction already exists in the cache
		// Record a new sender for a tx we've already seen.
		// Note it's possible a tx is still in the cache but no longer in the mempool
		// (eg. after committing a block, txs are removed from mempool but not cache),
		// so we only record the sender for txs still in the mempool.
		if memTx := mem.getMemTx(tx.Key()); memTx != nil {
			memTx.addSender(txInfo.SenderID)
			// TODO: consider punishing peer for dups,
			// its non-trivial since invalid txs can become valid,
			// but they can spam the same tx with little cost to them atm.
		}
		//return ErrTxInCache
	}

	reqRes, err := mem.proxyAppConn.CheckTxAsync(context.TODO(), &abci.RequestCheckTx{Tx: tx, NamespaceId: uint64(txInfo.NamespaceId), NeedGeneratePacket: cb != nil})
	if err != nil {
		mem.logger.Error("RequestCheckTx", "err", err)
		return ErrCheckTxAsync{Err: err}
	}
	reqRes.SetCallback(mem.reqResCb(tx, txInfo, cb))

	return nil
}

func (mem *NamespaceMempool) loop() {
	deleteCount := 0
	for {
		select {
		case tx := <-mem.addMempoolTx:
			mem.addTx(tx)
		case txKey := <-mem.removeTxCh:
			if elem, ok := mem.getCElement(txKey); ok {
				memTx := elem.Value.(*mempoolTx)
				namespaceId := memTx.namespaceId
				mem.txs[namespaceId].txs.Remove(elem)
				elem.DetachPrev()
				mem.txsMap.Delete(txKey)
				deleteCount++
			}
			if deleteCount%500 == 0 {
				time.Sleep(time.Millisecond * 20)
			}
		}
	}
}
