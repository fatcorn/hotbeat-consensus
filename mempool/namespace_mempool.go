package mempool

import (
	"context"
	"encoding/hex"
	"fmt"
	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/config"
	"github.com/cometbft/cometbft/libs/clist"
	"github.com/cometbft/cometbft/libs/cmap"
	"github.com/cometbft/cometbft/libs/log"
	cmtmath "github.com/cometbft/cometbft/libs/math"
	cmtsync "github.com/cometbft/cometbft/libs/sync"
	"github.com/cometbft/cometbft/p2p"
	"github.com/cometbft/cometbft/proto/tendermint/mempool"
	"github.com/cometbft/cometbft/proxy"
	"github.com/cometbft/cometbft/types"
	cmttime "github.com/cometbft/cometbft/types/time"
	"math"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

var startBlock = false

// NamespaceMempool is an ordered in-memory pool for transactions before they are
// proposed in a consensus round. Transaction validity is checked using the
// CheckTx abci message before the transaction is added to the pool. The
// mempool uses a concurrent list structure for storing transactions that can
// be efficiently accessed by multiple concurrent readers.
type NamespaceMempool struct {
	height atomic.Int64 // the last block Update()'d to

	updateMtx cmtsync.RWMutex

	// notify listeners (ie. consensus) when txs are available
	notifiedTxsAvailable atomic.Bool
	txsAvailable         chan struct{} // fires once for each height, when the mempool is not empty

	config *config.MempoolConfig

	// Exclusive mutex for Update method to prevent concurrent execution of
	// CheckTx or ReapMaxBytesMaxGas(ReapMaxTxs) methods.
	preCheck  PreCheckFunc
	postCheck PostCheckFunc

	proxyAppConn proxy.AppConnMempool

	// Track whether we're rechecking txs.
	// These are not protected by a mutex and are expected to be mutated in
	// serial (ie. by abci responses which are called in serial).
	recheckCursor *clist.CElement // next expected response
	recheckEnd    *clist.CElement // re-checking stops here
	recheckWg     sync.WaitGroup

	// Keep a cache of already-seen txs.
	// This reduces the pressure on the proxyApp.
	cache TxCache

	logger  log.Logger
	metrics *Metrics

	nsTxs       map[types.Namespace]*NamespaceTxs
	replacedTxs *sync.Map

	checkTxChan chan func()
	checkWorker int

	p2pSwitch *p2p.Switch
}

type NamespaceTxs struct {
	txs      *cmap.ShardedMap // concurrent linked-list of good
	txsBytes atomic.Int64     // total size of mempool, in bytes
	txsGas   atomic.Int64
	numTxs   atomic.Int64 // total number of txs in the mempool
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
		nsTxs:         make(map[types.Namespace]*NamespaceTxs),
		replacedTxs:   &sync.Map{},
		recheckCursor: nil,
		recheckEnd:    nil,
		logger:        log.NewNopLogger(),
		metrics:       NopMetrics(),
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

	broadcastTxChan := make(chan func(), cfg.Size)
	broadWorker := os.Getenv("broadWorker")
	if broadWorker != "" {
		worker, err := strconv.Atoi(broadWorker)
		if err != nil {
			panic(err)
		}
		mp.checkWorker = worker
		start(context.TODO(), broadcastTxChan, worker)

	} else {
		mp.checkWorker = 0
	}

	mp.checkTxChan = broadcastTxChan

	go mp.tickerCleanExpirationTxsLoop(context.TODO(), mp.config.LifetimePeriod)

	return mp
}

func start(ctx context.Context, ch chan func(), workers int) {

	for i := 0; i < workers; i++ {
		go func() {
			for {
				select {
				case <-ctx.Done():
				case work := <-ch:
					work()
				}
			}
		}()
	}
}
func (mem *NamespaceMempool) getCElementFromAllNamespace(txKey types.TxKey) (*clist.CElement, bool) {
	for _, nsTx := range mem.nsTxs {
		if e, ok := nsTx.txs.Load(txKey); ok {
			return e.(*clist.CElement), true
		}
	}
	return nil, false
}
func (mem *NamespaceMempool) getCElement(namespaceId types.Namespace, txKey types.TxKey) (*clist.CElement, bool) {
	mem.updateMtx.RLock()
	nsTx, ok := mem.nsTxs[namespaceId]
	mem.updateMtx.RUnlock()
	if ok {
		if e, ok := nsTx.txs.Load(txKey); ok {
			return e.(*clist.CElement), true
		}
	}

	return nil, false
}

func (mem *NamespaceMempool) getMemTx(namespaceId types.Namespace, txKey types.TxKey) *mempoolTx {
	if e, ok := mem.getCElement(namespaceId, txKey); ok {
		return e.Value.(*mempoolTx)
	}
	return nil
}

func (mem *NamespaceMempool) removeAllTxs() {
	for _, nsTx := range mem.nsTxs {
		nsTx.txs.Clear()
	}
	mem.replacedTxs = &sync.Map{}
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
	mem.updateMtx.Lock()
}

// Safe for concurrent use by multiple goroutines.
func (mem *NamespaceMempool) Unlock() {
	mem.updateMtx.Unlock()
}

// Safe for concurrent use by multiple goroutines.
func (mem *NamespaceMempool) Size() int {
	totaLen := 0
	for _, nsTx := range mem.nsTxs {
		totaLen += int(nsTx.numTxs.Load())
	}
	return totaLen
}

// Safe for concurrent use by multiple goroutines.
func (mem *NamespaceMempool) SizeBytes() int64 {
	totalBytes := int64(0)
	for _, nsTx := range mem.nsTxs {
		totalBytes += nsTx.txsBytes.Load()
	}
	return totalBytes
}
func (mem *NamespaceMempool) SizeGas() int64 {
	totalGas := int64(0)
	for _, nsTx := range mem.nsTxs {
		totalGas += nsTx.txsGas.Load()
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
	mem.updateMtx.Lock()
	defer mem.updateMtx.Unlock()
	for _, nsTx := range mem.nsTxs {
		nsTx.txsBytes.Store(0)
		//tx.txsGas.Store(0)
		nsTx.numTxs.Store(0)
	}
	mem.cache.Reset()
	mem.logger.Info("mem cache reset")

	mem.removeAllTxs()
}

// TxsFront returns the first transaction in the ordered list for peer
// goroutines to call .NextWait() on.
// FIXME: leaking implementation details!
//
// Safe for concurrent use by multiple goroutines.
//func (mem *NamespaceMempool) TxsFront(namespaceId types.Namespace) *clist.CElement {
//	// Retrieve the front transaction from the namespace with the most transactions
//	nsTxs, ok := mem.txs[namespaceId]
//	if !ok {
//		return nil // Return nil if the namespace does not exist or has no transactions
//	}
//	for {
//		elem := nsTxs.txs.Front()
//		if elem == nil {
//			return elem
//		}
//		memTx := elem.Value.(*mempoolTx)
//		if memTx.status == Pending {
//			return elem
//		}
//	}
//}

// TxsWaitChan returns a channel to wait on transactions. It will be closed
// once the mempool is not empty (ie. the internal `mem.txs` has at least one
// element)
//
// Safe for concurrent use by multiple goroutines.
//
//	func (mem *NamespaceMempool) TxsWaitChan(peerID p2p.ID) <-chan *clist.CElement {
//		return mem.p2pPeers[peerID]
//	}
//
// SetSwitch set p2p switch
func (mem *NamespaceMempool) SetSwitch(p2pSwitch *p2p.Switch) {
	mem.p2pSwitch = p2pSwitch
}

// TxToPeers send tx to peers
func (mem *NamespaceMempool) TxToPeers(elem *clist.CElement) {
	if mem.p2pSwitch != nil {
		t0 := time.Now()
		p2pPeers := mem.p2pSwitch.Peers().List()
		var wg sync.WaitGroup
		for _, p2pPeer := range p2pPeers {
			wg.Add(1)
			go func(waitCh chan *clist.CElement, e *clist.CElement) {
				defer wg.Done()
				waitCh <- e
			}(p2pPeer.TxsWaitChan(), elem)
		}
		wg.Wait()
		mem.logger.Debug("addTx to p2p peers use", "time", time.Since(t0).String(), "p2pPeers", len(p2pPeers))
	}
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
	return mem.ReceiveTxCheck(tx, cb, txInfo, true)
}
func (mem *NamespaceMempool) ReceiveTxCheck(
	tx types.Tx,
	cb func(*abci.ResponseCheckTx),
	txInfo TxInfo,
	insertCache bool,
) error {
	//txKey := tx.Key()
	//println("receive tx check", "tx key", hex.EncodeToString(txKey.ToProto().TxKey), "now time", time.Now().String())
	var err error
	if mem.checkWorker == 0 {
		return mem.internalCheckTx(tx, cb, txInfo, insertCache)
	}
	wg := &sync.WaitGroup{}
	wg.Add(1)
	mem.DoCheckTx(func() {
		defer wg.Done()
		err = mem.internalCheckTx(tx, cb, txInfo, insertCache)

	})
	wg.Wait()

	//mem.updateMtx.RLock()
	// use defer to unlock mutex because application (*local client*) might panic
	//defer mem.updateMtx.RUnlock()
	return err
}

func (mem *NamespaceMempool) DoCheckTx(work func()) {
	mem.checkTxChan <- work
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
	namespaceId := memTx.namespaceId
	mem.updateMtx.RLock()
	nsTx, ok := mem.nsTxs[namespaceId]
	mem.updateMtx.RUnlock()

	if !ok {
		mem.updateMtx.Lock()
		nsTx, ok = mem.nsTxs[namespaceId]
		if !ok {
			// If the namespaceId does not exist, initialize it
			nsTx = &NamespaceTxs{
				txs: cmap.NewShardedMap(mem.config.Size),
			}
			mem.nsTxs[namespaceId] = nsTx
			mem.logger.Info("addTx add new namespace.", "namespaceId", namespaceId)
		}
		mem.updateMtx.Unlock()
	}

	elem := &clist.CElement{Value: memTx}
	ok = nsTx.txs.StoreIfNotExist(memTx.tx.Key(), elem, func() {
		nsTx.txsBytes.Add(int64(len(memTx.tx)))
		//txMap.txsGas.Add(memTx.gasWanted)
		nsTx.numTxs.Add(1)
		mem.TxToPeers(elem)
	})

	if ok {
		mem.metrics.TxSizeBytes.Observe(float64(len(memTx.tx)))
		mem.logger.Debug("addTx new tx", "hash", hex.EncodeToString(memTx.tx.Hash()))
	}

}

// RemoveTxByKey removes a transaction from the mempool by its TxKey index.
// Called from:
//   - Update (lock held) if tx was committed
//   - resCbRecheck (lock not held) if tx was invalidated
func (mem *NamespaceMempool) RemoveTxByKey(txKey types.TxKey) error {

	for _, nsTx := range mem.nsTxs {
		ok := nsTx.txs.Delete(txKey, func(elem any) {
			memTx := elem.(*clist.CElement).Value.(*mempoolTx)
			nsTx.txsBytes.Add(int64(-len(memTx.tx)))
			//txMap.txsGas.Add(-memTx.gasWanted)
			nsTx.numTxs.Add(-1)
		})
		if ok {
			return nil
		}
	}

	return ErrTxNotFound
}
func (mem *NamespaceMempool) RemoveTxByKeyAndNamespaceId(namespaceId types.Namespace, txKey types.TxKey) error {

	mem.updateMtx.RLock()
	nsTx, ok := mem.nsTxs[namespaceId]
	mem.updateMtx.RUnlock()

	if ok {
		ok = nsTx.txs.Delete(txKey, func(elem any) {
			memTx := elem.(*clist.CElement).Value.(*mempoolTx)
			nsTx.txsBytes.Add(int64(-len(memTx.tx)))
			//txMap.txsGas.Add(-memTx.gasWanted)
			nsTx.numTxs.Add(-1)
		})
		if ok {
			return nil
		}
	}

	return ErrTxNotFound
}

func (mem *NamespaceMempool) RemoveTxs(nsKeys []types.NamespaceTxKeys) {

	var wg sync.WaitGroup
	for _, nsKey := range nsKeys {
		namespaceId := nsKey.NamespaceId
		keys := nsKey.Keys
		wg.Add(1)
		go func(namespaceId types.Namespace, keys []types.TxKey) {
			defer wg.Done()
			mem.updateMtx.RLock()
			nsTx, ok := mem.nsTxs[namespaceId]
			mem.updateMtx.RUnlock()
			if ok {
				nsTx.txs.BatchDeleteWithTxKeys(keys, func(elem any) {
					memTx := elem.(*clist.CElement).Value.(*mempoolTx)
					nsTx.txsBytes.Add(int64(-len(memTx.tx)))
					nsTx.numTxs.Add(-1)
				})
			}

		}(namespaceId, keys)
	}
	wg.Wait()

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
func (mem *NamespaceMempool) isCapacityFull(txSize int) error {
	var (
		memSize  = mem.Size()
		txsBytes = mem.SizeBytes()

		adjustedMaxSize     = int(float64(mem.config.Size) * 1.1)
		adjustedMaxTxsBytes = int64(float64(mem.config.MaxTxsBytes) * 1.1)
	)

	if memSize >= adjustedMaxSize || int64(txSize)+txsBytes > adjustedMaxTxsBytes {
		return ErrMempoolIsFull{
			NumTxs:      memSize,
			MaxTxs:      mem.config.Size,
			TxsBytes:    txsBytes,
			MaxTxsBytes: mem.config.MaxTxsBytes,
		}
	}

	return nil
}

func (mem *NamespaceMempool) cleanExpirationTxs() (bool, int) {
	mem.updateMtx.RLock()
	expKeys := make([]types.NamespaceTxKeys, 0)
	l := 0
	for namespaceId, nsTx := range mem.nsTxs {
		keys := nsTx.txs.ExpiredKeys(mem.config.Lifetime)
		if len(keys) > 0 {
			l += len(keys)
			expKeys = append(expKeys, types.NamespaceTxKeys{
				Keys:        keys,
				NamespaceId: namespaceId,
			})
		}
	}
	mem.updateMtx.RUnlock()
	if len(expKeys) > 0 {
		mem.RemoveTxs(expKeys)
		return true, l
	}
	return false, l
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
			if err := mem.isCapacityFull(len(tx)); err != nil {
				ok, _ := mem.cleanExpirationTxs()
				if !ok {
					txKeys := make([]types.TxKey, 0)
					txs, nsTable := mem.ReapMaxTxsNsTable(-1, txKeys)
					if len(txs) > 0 {
						txsRpp, _ := mem.proxyAppConn.SortTxs(
							context.TODO(),
							&abci.RequestSortTxs{
								Txs:     txs.ToSliceOfBytes(),
								NsTable: nsTable.ToProtoTable(),
							},
						)
						ok = len(txsRpp.ReplacedTxs) > 0
						if ok {
							replacedTxs := types.ToTxs(txsRpp.ReplacedTxs)
							replacedNsTable := types.ToNsTable(txsRpp.ReplacedNsTable)
							replacedKeys := types.ListNamespaceTxKeys(replacedTxs, replacedNsTable)
							mem.RemoveTxs(replacedKeys)
							mem.logger.Info("mempool is capacity full to clean replaced txs.", "replacedSize", len(replacedTxs), "replacedNsTable", replacedNsTable)
						}
					}
					if !ok {
						// remove from cache (mempool might have a space later)
						//mem.cache.Remove(tx)
						mem.logger.Error(err.Error())
						return
					}
				}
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
			if e, ok := mem.getCElement(txInfo.NamespaceId, types.Tx(tx).Key()); ok {
				memTx := e.Value.(*mempoolTx)
				memTx.addSender(txInfo.SenderID)
				mem.logger.Info(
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
			//mem.logger.Debug(
			//	"added good transaction",
			//	"tx", hex.EncodeToString(types.Tx(tx).Hash()),
			//	"res", r,
			//	"height", mem.height.Load(),
			//	"total", mem.Size(),
			//)
			mem.notifyTxsAvailable()
		} else {
			// ignore bad transaction
			mem.logger.Debug(
				"rejected bad transaction",
				"tx", hex.EncodeToString(types.Tx(tx).Hash()),
				"peerID", txInfo.SenderP2PID,
				"res", r,
				"err", postCheckErr,
			)
			mem.metrics.FailedTxs.Add(1)
			//_, b := mem.cache.Get(types.Tx(tx).Key())
			//if !b {
			//	mem.logger.Debug(" rejected bad transaction mem cache not fund", "tx", hex.EncodeToString(types.Tx(tx).Hash()))
			//}

			if !mem.config.KeepInvalidTxsInCache {
				mem.logger.Info("mem cache remove tx", "tx", hex.EncodeToString(types.Tx(tx).Hash()))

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
			if err := mem.RemoveTxByKeyAndNamespaceId(types.Namespace(req.GetCheckTx().NamespaceId), types.Tx(tx).Key()); err != nil {
				mem.logger.Debug("Transaction could not be removed from mempool", "err", err)
			}
			// We remove the invalid tx from the cache because it might be good later
			if !mem.config.KeepInvalidTxsInCache {
				mem.logger.Info("mem cache remove tx", "tx", hex.EncodeToString(types.Tx(tx).Hash()))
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
		if elem, ok := mem.getCElement(namespaceId, tx.Key()); ok {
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

func (mem *NamespaceMempool) GetTxsForKeys(txKeys []types.TxKey, oldTxs types.Txs, peerTxs types.Txs, nsTable *types.NamespaceTable) (types.Txs, types.Txs, []types.TxKey) {
	//mem.updateMtx.RLock()
	//defer mem.updateMtx.RUnlock()

	txs := make([]types.Tx, 0, len(txKeys))
	notFindTxs := make([]types.TxKey, 0, len(txKeys))
	for i, txKey := range txKeys {
		var elem *clist.CElement
		var ok bool
		if nsTable == nil {
			elem, ok = mem.getCElementFromAllNamespace(txKey)
			mem.logger.Info("GetTxsForKeys->getCElementFromAllNamespace nsTable is nil")
		} else {
			namespaceId := types.NamespaceIdByNsTable(i, *nsTable)
			elem, ok = mem.getCElement(namespaceId, txKey)
		}
		if ok {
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

func (mem *NamespaceMempool) RemoveNotExistTx(txs types.Txs, nsTxsTable *types.NamespaceTable) (types.Txs, types.NamespaceTable) {
	//mem.updateMtx.RLock()
	//defer mem.updateMtx.RUnlock()

	var nsTable types.NamespaceTable
	nsTable.Entries = make([]types.NamespaceTableEntries, 0)

	var nId types.Namespace
	offset := 0

	var newTxs types.Txs
	for index, tx := range txs {
		var elem *clist.CElement
		var ok bool
		if nsTxsTable == nil {
			elem, ok = mem.getCElementFromAllNamespace(tx.Key())
			mem.logger.Info("RemoveNotExistTx->getCElementFromAllNamespace nsTable is nil")
		} else {
			namespaceId := types.NamespaceIdByNsTable(index, *nsTxsTable)
			elem, ok = mem.getCElement(namespaceId, tx.Key())
		}

		if ok {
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
	//mem.updateMtx.RLock()
	//defer mem.updateMtx.RUnlock()

	if max < 0 {
		max = mem.Size()
	}

	txs := make([]types.Tx, 0, cmtmath.MinInt(mem.Size(), max))
	for _, nsTx := range mem.nsTxs {
		nsTx.txs.Range(func(key any, value interface{}) {
			memTx := value.(*mempoolTx)
			txs = append(txs, memTx.tx)
		})
	}

	return txs
}

// ReapMaxTxsNsTable Safe for concurrent use by multiple goroutines.
func (mem *NamespaceMempool) ReapMaxTxsNsTable(max int, txKey []types.TxKey) (types.Txs, types.NamespaceTable) {

	if max < 0 {
		max = mem.Size()
	}
	var nsTable types.NamespaceTable
	nsTable.Entries = make([]types.NamespaceTableEntries, 0, max)

	txs := make([]types.Tx, 0, cmtmath.MinInt(mem.Size(), max))

	//if mem.Size() > 20000 && !startBlock {
	//	startBlock = true
	//}

	defaultSize := 20000
	packetSize := os.Getenv("packetSize")
	if packetSize != "" {
		worker, err := strconv.Atoi(packetSize)
		if err != nil {
			panic(err)
		}
		defaultSize = worker
	}

	if mem.Size() < defaultSize {
		return txs, nsTable
	}

	txKeyMap := make(map[types.TxKey]bool)
	for _, key := range txKey {
		txKeyMap[key] = true
	}

	offset := 0
	for namespaceId, nsTx := range mem.nsTxs {
		nsLen := 0
		nsTx.txs.Range(func(key any, value interface{}) {
			memTx := value.(*clist.CElement).Value.(*mempoolTx)
			tx := memTx.tx
			k := tx.Key()
			find, _ := txKeyMap[k]
			if !find {
				_, replaced := mem.replacedTxs.LoadAndDelete(k)
				if replaced {
					err := mem.RemoveTxByKeyAndNamespaceId(namespaceId, k)
					if err != nil {
						mem.logger.Info("ReapMaxTxsNsTable->RemoveTxByKeyAndNamespaceId err", "err", err, "height", mem.height.Load())
					} else {
						mem.logger.Info("ReapMaxTxsNsTable replaced tx success", "hash", log.NewLazySprintf("%X", tx.Hash()), "height", mem.height.Load())
					}
				} else {
					txs = append(txs, tx)
					offset++
					nsLen++
				}
			}
		})
		if nsLen > 0 {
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
	nsTable *types.NamespaceTable,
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
	if nsTable == nil {
		for i, tx := range txs {
			if txResults[i].Code == abci.CodeTypeOK {
				// Add valid committed tx to the cache (if missing).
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
			mem.logger.Debug("Remove tx by key ", "hash", hex.EncodeToString(tx.Hash()), "height", height, "code", txResults[i].Code)

			err := mem.RemoveTxByKey(tx.Key())
			if err != nil {
				mem.logger.Debug("Committed transaction not in local mempool (not an error)",
					"key", hex.EncodeToString(tx.Hash()),
					"error", err.Error())
			}
		}
	} else {
		nsKeys := types.ListNamespaceTxKeys(txs, *nsTable)
		t := time.Now()
		txIdx := 0
		cacheKeys := make([]types.TxKey, 0)
		errCount := 0
		for _, msKey := range nsKeys {
			for _, key := range msKey.Keys {
				if txResults[txIdx].Code == abci.CodeTypeOK {
					cacheKeys = append(cacheKeys, key)
				} else {
					errCount++
				}
				txIdx++
			}
		}
		println("ListNamespaceTxKeys->cacheKeys use=", time.Since(t).String(), "cacheKeys=", len(cacheKeys), "txIdx=", txIdx, "errCount=", errCount)
		mem.cache.RemoveTxs(cacheKeys)
		mem.RemoveTxs(nsKeys)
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

//
//func (mem *NamespaceMempool) recheckTxs2(recheckTxs []mempool.Txs, sortTx SortTxFunc) {
//	if mem.Size() == 0 {
//		return
//	}
//
//	for _, tx := range mem.txs {
//		mem.recheckCursor = tx.txs.Front()
//		mem.recheckEnd = tx.txs.Back()
//
//		// Push txs to proxyAppConn
//		// NOTE: globalCb may be called concurrently.
//		for e := tx.txs.Front(); e != nil; e = e.Next() {
//			memTx := e.Value.(*mempoolTx)
//			_, err := mem.proxyAppConn.CheckTxAsync(context.TODO(), &abci.RequestCheckTx{
//				Tx:          memTx.tx,
//				Type:        abci.CheckTxType_Recheck,
//				NamespaceId: uint64(memTx.namespaceId),
//			})
//			if err != nil {
//				mem.logger.Error("recheckTx", err, "err")
//				return
//			}
//		}
//	}
//}

func (mem *NamespaceMempool) recheckTxs(recheckTxs []mempool.Txs, sortTx SortTxFunc) {
	s1 := cmttime.Now()
	if len(recheckTxs) == 0 {
		return
	}
	for _, tx := range recheckTxs {
		mem.cache.Push(tx.Txs[0])
	}
	s4 := cmttime.Now()

	mem.logger.Info("recheck tx =================", "add cache time", s4.Sub(s1).String(), "total txs", len(recheckTxs))

}

func (mem *NamespaceMempool) internalCheckTx(
	tx types.Tx,
	cb func(*abci.ResponseCheckTx),
	txInfo TxInfo,
	insertCache bool,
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

	if insertCache && !mem.cache.Push(tx) { // if the transaction already exists in the cache
		// Record a new sender for a tx we've already seen.
		// Note it's possible a tx is still in the cache but no longer in the mempool
		// (eg. after committing a block, txs are removed from mempool but not cache),
		// so we only record the sender for txs still in the mempool.
		if memTx := mem.getMemTx(txInfo.NamespaceId, tx.Key()); memTx != nil {
			memTx.addSender(txInfo.SenderID)
			// TODO: consider punishing peer for dups,
			// its non-trivial since invalid txs can become valid,
			// but they can spam the same tx with little cost to them atm.
		}
		mem.logger.Debug("check tx  cache push false", "tx", hex.EncodeToString(tx.Hash()))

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
func (mem *NamespaceMempool) AddReplacedTxs(txs types.Txs, nsTable types.NamespaceTable) {
	nsKeys := types.ListNamespaceTxKeys(txs, nsTable)
	for _, nsKey := range nsKeys {
		for _, key := range nsKey.Keys {
			mem.replacedTxs.Store(key, true)
		}
	}
}

func (mem *NamespaceMempool) tickerCleanExpirationTxsLoop(ctx context.Context, cleanInterval time.Duration) {
	ticker := time.NewTicker(cleanInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			ok, size := mem.cleanExpirationTxs()
			if ok {
				mem.logger.Info("ticker clean expiration txs...", "size", size)
			}
		}
	}
}
