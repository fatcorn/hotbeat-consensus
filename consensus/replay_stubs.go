package consensus

import (
	"context"
	"github.com/cometbft/cometbft/p2p"
	"github.com/cometbft/cometbft/proto/tendermint/mempool"

	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/libs/clist"
	mempl "github.com/cometbft/cometbft/mempool"
	"github.com/cometbft/cometbft/proxy"
	"github.com/cometbft/cometbft/types"
)

//-----------------------------------------------------------------------------

type emptyMempool struct{}

func (txmp emptyMempool) RemoveNotExistTx(txs types.Txs, nsTable *types.NamespaceTable) (types.Txs, types.NamespaceTable) {
	//TODO implement me
	panic("implement me")
}

var _ mempl.Mempool = emptyMempool{}

func (emptyMempool) Lock()            {}
func (emptyMempool) Unlock()          {}
func (emptyMempool) Size() int        { return 0 }
func (emptyMempool) SizeBytes() int64 { return 0 }
func (emptyMempool) SizeGas() int64   { return 0 }
func (emptyMempool) CheckTx(types.Tx, func(*abci.ResponseCheckTx), mempl.TxInfo) error {
	return nil
}

func (txmp emptyMempool) RemoveTxByKey(types.TxKey) error {
	return nil
}

func (emptyMempool) ReapMaxBytesMaxGas(int64, int64) types.Txs { return types.Txs{} }
func (emptyMempool) ReapMaxBytesMaxGasNsTable(int64, int64, types.Txs, *types.NamespaceTable) (types.Txs, types.NamespaceTable) {
	return nil, types.NamespaceTable{}
}
func (emptyMempool) GetTxsForKeys(txKeys []types.TxKey, oldTxs types.Txs, peerTxs types.Txs, nsTable *types.NamespaceTable) (types.Txs, types.Txs, []types.TxKey) {
	txs := make([]types.Tx, 0, len(txKeys))
	return txs, txs, nil
}

func (emptyMempool) ReapMaxTxs(int) types.Txs { return types.Txs{} }
func (emptyMempool) ReapMaxTxsNsTable(int, []types.TxKey) (types.Txs, types.NamespaceTable) {
	return types.Txs{}, types.NamespaceTable{}
}
func (emptyMempool) Update(
	int64,
	types.Txs,
	[]*abci.ExecTxResult,
	mempl.PreCheckFunc,
	mempl.PostCheckFunc,
	bool,
	[]mempool.Txs,
	mempl.SortTxFunc,
	*types.NamespaceTable,
) error {
	return nil
}
func (emptyMempool) Flush()                        {}
func (emptyMempool) FlushAppConn() error           { return nil }
func (emptyMempool) TxsAvailable() <-chan struct{} { return make(chan struct{}) }
func (emptyMempool) EnableTxsAvailable()           {}
func (emptyMempool) TxsBytes() int64               { return 0 }

func (emptyMempool) TxsFront() *clist.CElement    { return nil }
func (emptyMempool) TxsWaitChan() <-chan struct{} { return nil }

func (emptyMempool) InitWAL() error { return nil }
func (emptyMempool) CloseWAL()      {}
func (emptyMempool) SetSwitch(p *p2p.Switch) {
}
func (emptyMempool) AddReplacedTxs(txs types.Txs, nsTable types.NamespaceTable) {

}

//-----------------------------------------------------------------------------
// mockProxyApp uses ABCIResponses to give the right results.
//
// Useful because we don't want to call Commit() twice for the same block on
// the real app.

func newMockProxyApp(finalizeBlockResponse *abci.ResponseFinalizeBlock) proxy.AppConnConsensus {
	clientCreator := proxy.NewLocalClientCreator(&mockProxyApp{
		finalizeBlockResponse: finalizeBlockResponse,
	})
	cli, _ := clientCreator.NewABCIClient()
	err := cli.Start()
	if err != nil {
		panic(err)
	}
	return proxy.NewAppConnConsensus(cli, proxy.NopMetrics())
}

type mockProxyApp struct {
	abci.BaseApplication
	finalizeBlockResponse *abci.ResponseFinalizeBlock
}

func (mock *mockProxyApp) FinalizeBlock(context.Context, *abci.RequestFinalizeBlock) (*abci.ResponseFinalizeBlock, error) {
	return mock.finalizeBlockResponse, nil
}
