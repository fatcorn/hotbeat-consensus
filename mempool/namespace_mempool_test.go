package mempool

import (
	"github.com/cometbft/cometbft/internal/test"
	"github.com/cometbft/cometbft/libs/log"
	"github.com/cometbft/cometbft/types"
	"github.com/stretchr/testify/assert"
	"os"
	"testing"

	"github.com/cometbft/cometbft/abci/example/kvstore"
	"github.com/cometbft/cometbft/config"
	"github.com/cometbft/cometbft/proxy"
)

func newMempoolWithAppNamespace(cc proxy.ClientCreator) (*NamespaceMempool, cleanupFunc) {
	conf := test.ResetTestRoot("namespace_mempool_test")

	mp, cu := newMempoolWithAppAndConfigNamespace(cc, conf)
	return mp, cu
}

func newMempoolWithAppAndConfigNamespace(cc proxy.ClientCreator, cfg *config.Config) (*NamespaceMempool, cleanupFunc) {
	appConnMem, _ := cc.NewABCIClient()
	appConnMem.SetLogger(log.TestingLogger().With("module", "abci-client", "connection", "mempool"))
	err := appConnMem.Start()
	if err != nil {
		panic(err)
	}

	mp := NewNamespaceMempool(cfg.Mempool, appConnMem, 0)
	mp.SetLogger(log.TestingLogger())

	return mp, func() { os.RemoveAll(cfg.RootDir) }
}

func TestReapMaxBytesMaxGasNsTableNamespace(t *testing.T) {
	app := kvstore.NewInMemoryApplication()
	cc := proxy.NewLocalClientCreator(app)
	mp, cleanup := newMempoolWithAppNamespace(cc)
	defer cleanup()

	// each table driven test creates numTxsToCreate txs with checkTx, and at the end clears all remaining txs.
	// each tx has 20 bytes
	tests := []struct {
		numTxsToCreate int
		maxBytes       int64
		maxGas         int64
		expectedNumTxs int
	}{
		{20, -1, -1, 80},
		{20, -1, 0, 0},
		{20, -1, 50, 50},
		{20, -1, 100, 80},
		{20, 0, -1, 0},
		{20, 0, 10, 0},
		{20, 10, 10, 0},
		{20, 24, 10, 1},
		{20, 6000, 25, 25},
		{20, 240, -1, 10},
		{20, 240, 10, 10},
		{20, 240, 15, 10},
		{20, 20000, -1, 80},
		{20, 20000, 50, 50},
		{20, 20000, 100, 80},
	}
	namespaces := [4]types.Namespace{9001, 9002, 9003, 9004}

	for tcIndex, tt := range tests {
		for _, namespaceId := range namespaces {
			checkTxsNamespace(t, mp, tt.numTxsToCreate, UnknownPeerID, namespaceId)
		}
		mp.logger.Debug(
			"Before mempool state",
			"total", mp.Size(),
		)

		got, nsTable := mp.ReapMaxBytesMaxGasNsTable(tt.maxBytes, tt.maxGas, nil, nil)

		mp.logger.Debug(
			"After mempool state",
			"total", mp.Size(),
			"expected", tt.expectedNumTxs,
			"got", len(got),
		)
		assert.Equal(t, tt.expectedNumTxs, len(got), "Got %d txs, expected %d, tc #%d ,nsTable %d",
			len(got), tt.expectedNumTxs, tcIndex, nsTable)
		mp.Flush()
	}
}

func checkTxsNamespace(t *testing.T, mp Mempool, count int, peerID uint16, namespaceId types.Namespace) types.Txs {
	txs := make(types.Txs, count)
	txInfo := TxInfo{SenderID: peerID, NamespaceId: namespaceId}
	for i := 0; i < count; i++ {
		txBytes := kvstore.NewRandomTx(20)
		txs[i] = txBytes
		if err := mp.CheckTx(txBytes, nil, txInfo); err != nil {
			// Skip invalid txs.
			// TestMempoolFilters will fail otherwise. It asserts a number of txs
			// returned.
			if IsPreCheckError(err) {
				continue
			}
			t.Fatalf("CheckTx failed: %v while checking #%d tx", err, i)
		}
	}
	return txs
}
