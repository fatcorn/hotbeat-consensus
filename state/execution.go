package state

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"github.com/cometbft/cometbft/crypto/tmhash"
	cmtbytes "github.com/cometbft/cometbft/libs/bytes"
	cmttime "github.com/cometbft/cometbft/types/time"
	"strings"
	"sync"
	"time"

	abci "github.com/cometbft/cometbft/abci/types"
	cryptoenc "github.com/cometbft/cometbft/crypto/encoding"
	"github.com/cometbft/cometbft/libs/fail"
	"github.com/cometbft/cometbft/libs/log"
	"github.com/cometbft/cometbft/mempool"
	protomempool "github.com/cometbft/cometbft/proto/tendermint/mempool"
	cmtproto "github.com/cometbft/cometbft/proto/tendermint/types"
	"github.com/cometbft/cometbft/proxy"
	"github.com/cometbft/cometbft/types"
)

//-----------------------------------------------------------------------------
// BlockExecutor handles block execution and state updates.
// It exposes ApplyBlock(), which validates & executes the block, updates state w/ ABCI responses,
// then commits and updates the mempool atomically, then saves state.

// BlockExecutor provides the context and accessories for properly executing a block.
type BlockExecutor struct {
	// save state, validators, consensus params, abci responses here
	store Store

	// use blockstore for the pruning functions.
	blockStore BlockStore

	// execute the app against this
	proxyApp proxy.AppConnConsensus

	// events
	eventBus types.BlockEventPublisher

	// manage the mempool lock during commit
	// and update both with block results after commit.
	mempool mempool.Mempool
	evpool  EvidencePool

	logger log.Logger

	metrics *Metrics
}

type BlockExecutorOption func(executor *BlockExecutor)

func BlockExecutorWithMetrics(metrics *Metrics) BlockExecutorOption {
	return func(blockExec *BlockExecutor) {
		blockExec.metrics = metrics
	}
}

// NewBlockExecutor returns a new BlockExecutor with a NopEventBus.
// Call SetEventBus to provide one.
func NewBlockExecutor(
	stateStore Store,
	logger log.Logger,
	proxyApp proxy.AppConnConsensus,
	mempool mempool.Mempool,
	evpool EvidencePool,
	blockStore BlockStore,
	options ...BlockExecutorOption,
) *BlockExecutor {
	res := &BlockExecutor{
		store:      stateStore,
		proxyApp:   proxyApp,
		eventBus:   types.NopEventBus{},
		mempool:    mempool,
		evpool:     evpool,
		logger:     logger,
		metrics:    NopMetrics(),
		blockStore: blockStore,
	}

	for _, option := range options {
		option(res)
	}

	return res
}

func (blockExec *BlockExecutor) Store() Store {
	return blockExec.store
}

// SetEventBus - sets the event bus for publishing block related events.
// If not called, it defaults to types.NopEventBus.
func (blockExec *BlockExecutor) SetEventBus(eventBus types.BlockEventPublisher) {
	blockExec.eventBus = eventBus
}

// CreateProposalBlock calls state.MakeBlock with evidence from the evpool
// and txs from the mempool. The max bytes must be big enough to fit the commit.
// The block space is first allocated to outstanding evidence.
// The rest is given to txs, up to the max gas.
//
// Contract: application will not return more bytes than are sent over the wire.
func (blockExec *BlockExecutor) CreateProposalBlock(
	ctx context.Context,
	height int64,
	state State,
	lastExtCommit *types.ExtendedCommit,
	proposerAddr []byte,
	txs types.Txs, nsTable types.NamespaceTable,
	lastTxKey []types.TxKey,
	orders *cmtproto.Orders,
	createBlock bool,
	dataHash cmtbytes.HexBytes,
) (*types.Block, error) {
	t0 := time.Now()

	maxBytes := state.ConsensusParams.Block.MaxBytes
	emptyMaxBytes := maxBytes == -1
	if emptyMaxBytes {
		maxBytes = int64(types.MaxBlockSizeBytes)
	}

	maxGas := state.ConsensusParams.Block.MaxGas

	evidence, evSize := blockExec.evpool.PendingEvidence(state.ConsensusParams.Evidence.MaxBytes)
	t1 := time.Now()

	// Fetch a limited amount of valid txs
	maxDataBytes := types.MaxDataBytes(maxBytes, evSize, state.Validators.Size())
	maxReapBytes := maxDataBytes
	if emptyMaxBytes {
		maxReapBytes = -1
	}
	var (
		//orders *cmtproto.Orders
		err error
	)

	if txs == nil {
		txs, nsTable, orders, err = blockExec.PendingTxs(ctx, maxReapBytes, maxGas, lastTxKey)
		if err != nil {
			return nil, err
		}
	}
	t2 := time.Now()

	commit := lastExtCommit.ToCommit()
	block := state.MakeBlock(height, txs, commit, evidence, proposerAddr, nsTable, orders, false, dataHash)

	t3 := time.Now()

	validators := &types.ValidatorSet{}
	if state.LastValidators != nil {
		validators = state.LastValidators
	}
	if createBlock {
		_, err = blockExec.proxyApp.PrepareProposal(
			ctx,
			&abci.RequestPrepareProposal{
				MaxTxBytes:         maxDataBytes,
				Txs:                [][]byte{},
				LocalLastCommit:    buildExtendedCommitInfoFromStore(lastExtCommit, blockExec.store, state.InitialHeight, state.ConsensusParams.ABCI, validators),
				Misbehavior:        block.Evidence.Evidence.ToABCI(),
				Height:             block.Height,
				Time:               block.Time,
				NextValidatorsHash: block.NextValidatorsHash,
				ProposerAddress:    block.ProposerAddress,
			},
		)

		if err != nil {
			// The App MUST ensure that only valid (and hence 'processable') transactions
			// enter the mempool. Hence, at this point, we can't have any non-processable
			// transaction causing an error.
			//
			// Also, the App can simply skip any transaction that could cause any kind of trouble.
			// Either way, we cannot recover in a meaningful way, unless we skip proposing
			// this block, repair what caused the error and try again. Hence, we return an
			// error for now (the production code calling this function is expected to panic).
			return nil, err
		}
	}
	t4 := time.Now()

	t5 := time.Now()

	//if createBlock {
	//	return block, nil
	//}
	makeBlock := state.MakeBlock(height, block.Txs, commit, evidence, proposerAddr, nsTable, orders, true, dataHash)
	t6 := time.Now()
	blockExec.logger.Info("execution create block", "PendingEvidence", t1.Sub(t0).String(), "sort tx", t2.Sub(t1).String(), "make block", t3.Sub(t2).String(), "prepare proposal ", t4.Sub(t3).String(), "re sort ", t5.Sub(t4).String(), "state block", t6.Sub(t5).String(), "height", height, "last block id", commit.BlockID.String(), "last height", commit.Height)

	return makeBlock, nil
}

func (blockExec *BlockExecutor) PendingTxs(ctx context.Context, maxBytes, maxGas int64, txKey []types.TxKey) (types.Txs, types.NamespaceTable, *cmtproto.Orders, error) {

	var (
		txs     types.Txs
		nsTable types.NamespaceTable
		orders  *cmtproto.Orders
	)
	txs, nsTable = blockExec.mempool.ReapMaxTxsNsTable(-1, txKey)

	if len(txs) > 0 {
		txsRpp, err := blockExec.proxyApp.SortTxs(
			ctx,
			&abci.RequestSortTxs{
				Txs:        txs.ToSliceOfBytes(),
				NsTable:    nsTable.ToProtoTable(),
				MaxTxBytes: maxBytes,
				SortType:   uint32(types.SortAndSelect),
			},
		)
		if err != nil {
			return txs, nsTable, nil, err
		}
		txs = types.ToTxs(txsRpp.Txs)
		nsTable = types.ToNsTable(txsRpp.NsTable)
		orders = txsRpp.Orders

		if len(txsRpp.ReplacedTxs) > 0 {
			blockExec.mempool.AddReplacedTxs(types.ToTxs(txsRpp.ReplacedTxs), types.ToNsTable(txsRpp.ReplacedNsTable))
		}

		return txs, nsTable, orders, nil

		//maxTxs, maxNsTable := blockExec.mempool.ReapMaxBytesMaxGasNsTable(maxBytes, maxGas, txs, &nsTable)
		//if len(maxTxs) != len(txs) {
		//	txs, nsTable, orders, err = blockExec.SortTxs(ctx, maxBytes, maxTxs, maxNsTable, types.Sort)
		//	if err != nil {
		//		return txs, nsTable, orders, err
		//	}
		//}
	}

	return txs, nsTable, orders, nil
}

func (blockExec *BlockExecutor) GetTxsForKeys(txKeys []types.TxKey, txs types.Txs, peerTxs types.Txs, nsTable *types.NamespaceTable) (types.Txs, types.Txs, []types.TxKey) {
	return blockExec.mempool.GetTxsForKeys(txKeys, txs, peerTxs, nsTable)
}

func (blockExec *BlockExecutor) RemoveNotExistTx(txs types.Txs, nsTable *types.NamespaceTable) (types.Txs, types.NamespaceTable) {
	return blockExec.mempool.RemoveNotExistTx(txs, nsTable)
}

func (blockExec *BlockExecutor) ProcessProposal(
	block *types.Block,
	state State,
) (bool, error) {
	validators := &types.ValidatorSet{}
	if state.LastValidators != nil {
		validators = state.LastValidators
	}
	resp, err := blockExec.proxyApp.ProcessProposal(context.TODO(), &abci.RequestProcessProposal{
		Hash:               block.Header.Hash(),
		Height:             block.Header.Height,
		Time:               block.Header.Time,
		Txs:                [][]byte{},
		ProposedLastCommit: buildLastCommitInfoFromStore(block, blockExec.store, state.InitialHeight, validators),
		Misbehavior:        block.Evidence.Evidence.ToABCI(),
		ProposerAddress:    block.ProposerAddress,
		NextValidatorsHash: block.NextValidatorsHash,
	})
	if err != nil {
		return false, err
	}
	if resp.IsStatusUnknown() {
		panic(fmt.Sprintf("ProcessProposal responded with status %s", resp.Status.String()))
	}

	return resp.IsAccepted(), nil
}

// ValidateBlock validates the given block against the given state.
// If the block is invalid, it returns an error.
// Validation does not mutate state, but does require historical information from the stateDB,
// ie. to verify evidence from a validator at an old height.
func (blockExec *BlockExecutor) ValidateBlock(state State, block *types.Block) error {
	err := validateBlock(state, block)
	if err != nil {
		return err
	}
	return blockExec.evpool.CheckEvidence(block.Evidence.Evidence)
}

func (blockExec *BlockExecutor) ValidateBlockWithFallBack(state State, block *types.Block, fallback func()) error {

	go func() {
		err := validateBlock(state, block)
		if err != nil {
			fallback()
			return
		}
		if len(block.Txs) > 0 {
			rpp, err := blockExec.proxyApp.SortTxs(
				context.TODO(),
				&abci.RequestSortTxs{
					Txs:     block.Txs.ToSliceOfBytes(),
					NsTable: block.NsTable,
				},
			)
			if err != nil {
				blockExec.logger.Error("validate Block.SortTxs error to fallback", "error", err, "height", block.Height)
				fallback()
				return
			}
			beforeHash := tmhash.SumMany(block.Txs.Hash(), types.ToNsTable(block.NsTable).Hash(), types.ToOrdersHash(block.Orders))
			afterHash := tmhash.SumMany(types.ToTxs(rpp.Txs).Hash(), types.ToNsTable(rpp.NsTable).Hash(), types.ToOrdersHash(rpp.Orders))
			blockExec.logger.Info("validate Block.SortTxs Hash ", "height", block.Height, "beforeHash", fmt.Sprintf("%X", beforeHash), "afterHash", fmt.Sprintf("%X", afterHash), "beforeOrdersHash", fmt.Sprintf("%x", types.ToOrdersHash(rpp.Orders)), "afterOrdersHash", fmt.Sprintf("%x", types.ToOrdersHash(block.Orders)))
			if !bytes.Equal(beforeHash, afterHash) {
				afterTxs := types.ToTxs(rpp.Txs)
				for id, tx := range block.Txs {
					if strings.Compare(fmt.Sprintf("%x", tx.Hash()), fmt.Sprintf("%x", afterTxs[id].Hash())) != 0 {
						blockExec.logger.Info("validate Block.SortTxs hash not match", "height", block.Height, "index", id, "beforeHash", fmt.Sprintf("%x", tx.Hash()), "afterHash", fmt.Sprintf("%x", afterTxs[id].Hash()), "total", len(block.Txs))
					}
				}
				blockExec.logger.Error("validate Block.SortTxs hash fail to fallback", "beforeTxs", len(block.Txs), "afterTxs", len(rpp.Txs), "beforeNsTable", block.NsTable, "afterNsTable", rpp.NsTable, "beforeHash", fmt.Sprintf("%X", beforeHash), "afterHash", fmt.Sprintf("%X", afterHash), "beforeOrdersHash", fmt.Sprintf("%x", types.ToOrdersHash(rpp.Orders)), "afterOrdersHash", fmt.Sprintf("%x", types.ToOrdersHash(block.Orders)), "height", block.Height)
				fallback()
				return
			}
		}
	}()
	return blockExec.evpool.CheckEvidence(block.Evidence.Evidence)
}

// ApplyBlock validates the block against the state, executes it against the app,
// fires the relevant events, commits the app, and saves the new state and responses.
// It returns the new state.
// It's the only function that needs to be called
// from outside this package to process and commit an entire block.
// It takes a blockID to avoid recomputing the parts hash.
func (blockExec *BlockExecutor) ApplyBlock(
	state State, blockID types.BlockID, block *types.Block, blockTxKeys *types.BlockTxKeys,
) (State, error) {

	//if err := validateBlock(state, block); err != nil {
	//	return state, ErrInvalidBlock(err)
	//}
	s0 := cmttime.Now()

	validators := &types.ValidatorSet{}
	if state.LastValidators != nil {
		validators = state.LastValidators
	}
	ofBytes := block.Txs.ToSliceOfBytes()
	s01 := cmttime.Now()
	abciResponse, err := blockExec.proxyApp.FinalizeBlock(context.TODO(), &abci.RequestFinalizeBlock{
		Hash:               blockID.Hash,
		NextValidatorsHash: block.NextValidatorsHash,
		ProposerAddress:    block.ProposerAddress,
		Height:             block.Height,
		Time:               block.Time,
		DecidedLastCommit:  buildLastCommitInfoFromStore(block, blockExec.store, state.InitialHeight, validators),
		Misbehavior:        block.Evidence.Evidence.ToABCI(),
		Txs:                ofBytes,
		NsTable:            block.NsTable,
		Orders:             block.Orders,
	})
	endTime := time.Now().UnixNano()
	blockExec.metrics.BlockProcessingTime.Observe(float64(endTime-s0.UnixNano()) / 1000000)
	if err != nil {
		blockExec.logger.Error("error in proxyAppConn.FinalizeBlock", "err", err)
		return state, err
	}

	blockExec.logger.Info(
		"finalized block",
		"height", block.Height,
		"num_txs_res", len(abciResponse.TxResults),
		"num_val_updates", len(abciResponse.ValidatorUpdates),
		"block_app_hash", fmt.Sprintf("%X", abciResponse.AppHash),
		"total Time", time.Since(s0).String(),
		"to slice bytes", s01.Sub(s0).String(),
	)

	// Assert that the application correctly returned tx results for each of the transactions provided in the block
	if len(block.Data.Txs) != len(abciResponse.TxResults) {
		return state, fmt.Errorf("expected tx results length to match size of transactions in block. Expected %d, got %d", len(block.Data.Txs), len(abciResponse.TxResults))
	}

	blockExec.logger.Info("executed block", "height", block.Height, "app_hash", fmt.Sprintf("%X", abciResponse.AppHash))

	fail.Fail() // XXX

	s1 := cmttime.Now()

	funcExeRetChans := make([]chan interface{}, 3)
	for i := 0; i < 3; i++ {
		funcExeRetChans[i] = make(chan interface{}, 1)
	}

	validatorUpdates, err := types.PB2TM.ValidatorUpdates(abciResponse.ValidatorUpdates)

	if err = blockExec.store.SaveCurrentStateHeightMaybe(block.Height); err != nil {
		return state, err
	}

	s2 := cmttime.Now()

	func0 := func() {

		// Save the results before we commit.
		if err := blockExec.store.SaveFinalizeBlockResponse(block.Height, abciResponse); err != nil {
			funcExeRetChans[0] <- err
			return
		}
		s11 := cmttime.Now()

		fail.Fail() // XXX

		blockExec.logger.Info("save finalized block time", "save time", s11.Sub(s1).String())

		funcExeRetChans[0] <- nil
	}

	type func2Ret struct {
		retainHeight int64
		err          error
	}
	// Lock mempool, commit app state, update mempoool.
	func1 := func() {
		t00 := time.Now()
		hashRet := make(chan []byte, 1)
		go func() {
			hashRet <- TxResultsHash(abciResponse.TxResults)
		}()
		retainHeight, appHash, err := blockExec.Commit(state, block, abciResponse)
		if err != nil {
			funcExeRetChans[0] <- fmt.Errorf("error in block exec commit: %v", err)
			return
		}
		state.AppHash = appHash
		blockExec.logger.Info("block exec commit", "retain height", retainHeight, "app hash", hex.EncodeToString(state.AppHash))
		t1 := time.Now()

		// validate the validator updates and convert to CometBFT types
		err = validateValidatorUpdates(abciResponse.ValidatorUpdates, state.ConsensusParams.Validator)
		if err != nil {
			funcExeRetChans[0] <- fmt.Errorf("error in validator updates: %v", err)
			return
		}
		t11 := time.Now()

		if err != nil {
			funcExeRetChans[0] <- err
			return
		}
		if len(validatorUpdates) > 0 {
			blockExec.logger.Info("updates to validators", "updates", types.ValidatorListString(validatorUpdates))
			blockExec.metrics.ValidatorSetUpdates.Add(1)
		}
		if abciResponse.ConsensusParamUpdates != nil {
			blockExec.metrics.ConsensusParamUpdates.Add(1)
		}

		//state.AppHash = abciResponse.AppHash
		t12 := time.Now()

		LastResultsHash := <-hashRet
		t13 := time.Now()

		state.LastResultsHash = LastResultsHash
		// Update the state with the block and responses.
		state, err = updateState(state, blockID, &block.Header, abciResponse, validatorUpdates)
		if err != nil {
			funcExeRetChans[0] <- fmt.Errorf("commit failed for application: %v", err)
			return
		}
		state.AppHash = appHash
		state.LastResultsHash = LastResultsHash

		t14 := time.Now()

		// Update evpool with the latest state.
		blockExec.evpool.Update(state, block.Evidence.Evidence)
		t15 := time.Now()

		blockExec.logger.Info("validator time=======", "validateValidatorUpdates", t11.Sub(t1).String(), "metrics time", t12.Sub(t11).String(), "hash ret time", t13.Sub(t12).String(), "update state", t14.Sub(t13).String(), "evpool time", t15.Sub(t14).String())

		fail.Fail() // XXX
		t2 := time.Now()

		stateSaveRetChan := make(chan error, 1)
		go func() {
			t3 := time.Now()
			// Update the app hash and save the state.
			stateSaveRetChan <- blockExec.store.Save(state)
			fmt.Printf("save state time %v \n", time.Now().Sub(t3).String())
		}()

		t4 := time.Now()

		saveRet := <-stateSaveRetChan
		t5 := time.Now()
		blockExec.logger.Info("commit stage time", "all time", t5.Sub(t00).String(), "update time", t2.Sub(t1).String(), "abci commit time", t1.Sub(t00).String(), "save state ret", t5.Sub(t4).String())
		if saveRet != nil {
			funcExeRetChans[1] <- func2Ret{
				0,
				err,
			}
			return
		}

		fail.Fail() // XXX
		funcExeRetChans[1] <- func2Ret{
			retainHeight,
			err,
		}
	}

	func2 := func() {
		// Events are fired after everything else.
		// NOTE: if we crash between Commit and Save, events wont be fired during replay
		fireEvents(blockExec.logger, blockExec.eventBus, block, blockID, abciResponse, validatorUpdates, blockTxKeys)
		funcExeRetChans[2] <- nil
	}

	s3 := time.Now()
	go func0()
	go func1()
	go func2()

	for i, retChan := range funcExeRetChans {
		ret := <-retChan
		switch i {
		case 0:
			if ret != nil {
				return state, ret.(error)
			}
		case 1:
			ts := time.Now()
			func2Ret := ret.(func2Ret)
			if func2Ret.err != nil {
				return state, func2Ret.err
			}
			if func2Ret.retainHeight > 0 {
				pruned, err := blockExec.pruneBlocks(func2Ret.retainHeight, state)
				if err != nil {
					blockExec.logger.Error("failed to prune blocks", "retain_height", func2Ret.retainHeight, "err", err)
				} else {
					blockExec.logger.Debug("pruned blocks", "pruned", pruned, "retain_height", func2Ret.retainHeight)
				}
			}
			fmt.Printf("save state time %v \n", time.Now().Sub(ts).String())
		case 2:
			if ret != nil {
				return state, ret.(error)
			}
		}
	}
	s4 := time.Now()

	blockExec.logger.Info("block exec ", "FinalizeBlock time", s1.Sub(s0).String(), "ValidatorUpdates", s2.Sub(s1).String(), "step 3", s4.Sub(s1).String(), "len", block.Txs.Len(), "s3-s2", s3.Sub(s2).String(), "s4-s3", s4.Sub(s3).String())
	return state, nil
}

func (blockExec *BlockExecutor) CheckTx(
	tx []byte, namespaceId uint64,
) error {
	info := mempool.TxInfo{NamespaceId: types.Namespace(namespaceId)}
	return blockExec.mempool.CheckTx(tx, nil, info)
}
func (blockExec *BlockExecutor) UpdateMempool(
	blockHeight int64,
	blockTxs types.Txs,
	state State,
	recheck bool,
	txs []protomempool.Txs,
	nsTable *types.NamespaceTable,

) error {
	deliverTxResponses := []*abci.ExecTxResult{}

	for i := 0; i < blockTxs.Len(); i++ {
		res := &abci.ExecTxResult{Code: 1}
		deliverTxResponses = append(deliverTxResponses, res)
	}

	// Update mempool.
	return blockExec.mempool.Update(
		blockHeight,
		blockTxs,
		deliverTxResponses,
		TxPreCheck(state),
		TxPostCheck(state),
		recheck,
		txs,
		nil,
		nsTable,
	)
}

func (blockExec *BlockExecutor) ExtendVote(
	ctx context.Context,
	vote *types.Vote,
	block *types.Block,
	state State,
) ([]byte, error) {
	if !block.HashesTo(vote.BlockID.Hash) {
		panic(fmt.Sprintf("vote's hash does not match the block it is referring to %X!=%X", block.Hash(), vote.BlockID.Hash))
	}
	if vote.Height != block.Height {
		panic(fmt.Sprintf("vote's and block's heights do not match %d!=%d", block.Height, vote.Height))
	}
	validators := &types.ValidatorSet{}
	if state.LastValidators != nil {
		validators = state.LastValidators
	}

	req := abci.RequestExtendVote{
		Hash:               vote.BlockID.Hash,
		Height:             vote.Height,
		Time:               block.Time,
		Txs:                block.Txs.ToSliceOfBytes(),
		ProposedLastCommit: buildLastCommitInfoFromStore(block, blockExec.store, state.InitialHeight, validators),
		Misbehavior:        block.Evidence.Evidence.ToABCI(),
		NextValidatorsHash: block.NextValidatorsHash,
		ProposerAddress:    block.ProposerAddress,
	}

	resp, err := blockExec.proxyApp.ExtendVote(ctx, &req)
	if err != nil {
		panic(fmt.Errorf("ExtendVote call failed: %w", err))
	}
	return resp.VoteExtension, nil
}

func (blockExec *BlockExecutor) VerifyVoteExtension(ctx context.Context, vote *types.Vote) error {
	req := abci.RequestVerifyVoteExtension{
		Hash:             vote.BlockID.Hash,
		ValidatorAddress: vote.ValidatorAddress,
		Height:           vote.Height,
		VoteExtension:    vote.Extension,
	}

	resp, err := blockExec.proxyApp.VerifyVoteExtension(ctx, &req)
	if err != nil {
		panic(fmt.Errorf("VerifyVoteExtension call failed: %w", err))
	}
	if resp.IsStatusUnknown() {
		panic(fmt.Sprintf("VerifyVoteExtension responded with status %s", resp.Status.String()))
	}

	if !resp.IsAccepted() {
		return types.ErrInvalidVoteExtension
	}
	return nil
}

// Commit locks the mempool, runs the ABCI Commit message, and updates the
// mempool.
// It returns the result of calling abci.Commit which is the height to retain (if any)).
// The application is expected to have persisted its state (if any) before returning
// from the ABCI Commit call. This is the only place where the application should
// persist its state.
// The Mempool must be locked during commit and update because state is
// typically reset on Commit and old txs must be replayed against committed
// state before new txs are run in the mempool, lest they be invalid.
func (blockExec *BlockExecutor) Commit(
	state State,
	block *types.Block,
	abciResponse *abci.ResponseFinalizeBlock,
) (int64, []byte, error) {
	s1 := cmttime.Now()

	type commitRet struct {
		res *abci.ResponseCommit
		err error
	}
	commitChan := make(chan commitRet, 1)
	commitEnd := cmttime.Now()

	commitFunc := func() {
		// Commit block, get hash back
		res, err := blockExec.proxyApp.Commit(context.TODO())
		if err != nil {
			blockExec.logger.Error("client error during proxyAppConn.CommitSync", "err", err)
		}
		commitChan <- commitRet{
			res,
			err,
		}
		commitEnd = time.Now()
	}

	go commitFunc()

	s3 := cmttime.Now()
	sortFunc := func(txs types.Txs, nsTable types.NamespaceTable) (*abci.ResponseSortTxs, error) {
		txsRpp, err := blockExec.proxyApp.SortTxs(
			context.TODO(),
			&abci.RequestSortTxs{
				Txs:     txs.ToSliceOfBytes(),
				NsTable: nsTable.ToProtoTable(),
			},
		)
		if err != nil {
			return nil, err
		}
		return txsRpp, err
	}

	// Lock mempool, commit app state, update mempoool.
	//time.Sleep(40 * time.Second)
	// Update mempool.
	nsTable := types.ToNsTable(block.NsTable)
	err := blockExec.mempool.Update(
		block.Height,
		block.Txs,
		abciResponse.TxResults,
		TxPreCheck(state),
		TxPostCheck(state),
		true,
		state.LastBlockTxs,
		sortFunc,
		&nsTable,
	)
	s4 := cmttime.Now()

	ret := <-commitChan
	if ret.err != nil {
		return 0, []byte{}, ret.err
	}
	// ResponseCommit has no error code - just data
	blockExec.logger.Info(
		"committed state",
		"appHash", hex.EncodeToString(ret.res.AppHash),
		"height", block.Height,
		"block_app_hash", fmt.Sprintf("%X", block.AppHash),
		"proxy app commit time", commitEnd.Sub(s1).String(),
		"update mempool time", s4.Sub(s3).String(),
		"total used", time.Since(s1).String(),
		"block.Txs length", block.Txs.Len(),
	)

	return ret.res.RetainHeight, ret.res.AppHash, err
}

//---------------------------------------------------------
// Helper functions for executing blocks and updating state

func buildLastCommitInfoFromStore(block *types.Block, store Store, initialHeight int64, val *types.ValidatorSet) abci.CommitInfo {
	if block.Height == initialHeight { // check for initial height before loading validators
		// there is no last commit for the initial height.
		// return an empty value.
		return abci.CommitInfo{}
	}

	if val != nil {
		return BuildLastCommitInfo(block, val, initialHeight)
	}
	lastValSet, err := store.LoadValidators(block.Height - 1)
	if err != nil {
		panic(fmt.Errorf("failed to load validator set at height %d: %w", block.Height-1, err))
	}

	return BuildLastCommitInfo(block, lastValSet, initialHeight)
}

// BuildLastCommitInfo builds a CommitInfo from the given block and validator set.
// If you want to load the validator set from the store instead of providing it,
// use buildLastCommitInfoFromStore.
func BuildLastCommitInfo(block *types.Block, lastValSet *types.ValidatorSet, initialHeight int64) abci.CommitInfo {
	if block.Height == initialHeight {
		// there is no last commit for the initial height.
		// return an empty value.
		return abci.CommitInfo{}
	}

	var (
		commitSize = block.LastCommit.Size()
		valSetLen  = len(lastValSet.Validators)
	)

	// ensure that the size of the validator set in the last commit matches
	// the size of the validator set in the state store.
	if commitSize != valSetLen {
		panic(fmt.Sprintf(
			"commit size (%d) doesn't match validator set length (%d) at height %d\n\n%v\n\n%v",
			commitSize, valSetLen, block.Height, block.LastCommit.Signatures, lastValSet.Validators,
		))
	}

	votes := make([]abci.VoteInfo, block.LastCommit.Size())
	for i, val := range lastValSet.Validators {
		commitSig := block.LastCommit.Signatures[i]
		votes[i] = abci.VoteInfo{
			Validator:   types.TM2PB.Validator(val),
			BlockIdFlag: cmtproto.BlockIDFlag(commitSig.BlockIDFlag),
		}
	}

	return abci.CommitInfo{
		Round: block.LastCommit.Round,
		Votes: votes,
	}
}

// buildExtendedCommitInfoFromStore populates an ABCI extended commit from the
// corresponding CometBFT extended commit ec, using the stored validator set
// from ec.  It requires ec to include the original precommit votes along with
// the vote extensions from the last commit.
//
// For heights below the initial height, for which we do not have the required
// data, it returns an empty record.
//
// Assumes that the commit signatures are sorted according to validator index.
func buildExtendedCommitInfoFromStore(ec *types.ExtendedCommit, store Store, initialHeight int64, ap types.ABCIParams, val *types.ValidatorSet) abci.ExtendedCommitInfo {
	if ec.Height < initialHeight {
		// There are no extended commits for heights below the initial height.
		return abci.ExtendedCommitInfo{}
	}

	if val != nil {
		return BuildExtendedCommitInfo(ec, val, initialHeight, ap)
	}
	valSet, err := store.LoadValidators(ec.Height)
	if err != nil {
		panic(fmt.Errorf("failed to load validator set at height %d, initial height %d: %w", ec.Height, initialHeight, err))
	}

	return BuildExtendedCommitInfo(ec, valSet, initialHeight, ap)
}

// BuildExtendedCommitInfo builds an ExtendedCommitInfo from the given block and validator set.
// If you want to load the validator set from the store instead of providing it,
// use buildExtendedCommitInfoFromStore.
func BuildExtendedCommitInfo(ec *types.ExtendedCommit, valSet *types.ValidatorSet, initialHeight int64, ap types.ABCIParams) abci.ExtendedCommitInfo {
	if ec.Height < initialHeight {
		// There are no extended commits for heights below the initial height.
		return abci.ExtendedCommitInfo{}
	}

	var (
		ecSize    = ec.Size()
		valSetLen = len(valSet.Validators)
	)

	// Ensure that the size of the validator set in the extended commit matches
	// the size of the validator set in the state store.
	if ecSize != valSetLen {
		panic(fmt.Errorf(
			"extended commit size (%d) does not match validator set length (%d) at height %d\n\n%v\n\n%v",
			ecSize, valSetLen, ec.Height, ec.ExtendedSignatures, valSet.Validators,
		))
	}

	votes := make([]abci.ExtendedVoteInfo, ecSize)
	for i, val := range valSet.Validators {
		ecs := ec.ExtendedSignatures[i]

		// Absent signatures have empty validator addresses, but otherwise we
		// expect the validator addresses to be the same.
		//if ecs.BlockIDFlag != types.BlockIDFlagAbsent && !bytes.Equal(ecs.ValidatorAddress, val.Address) {
		//	panic(fmt.Errorf("validator address of extended commit signature in position %d (%s) does not match the corresponding validator's at height %d (%s)",
		//		i, ecs.ValidatorAddress, ec.Height, val.Address,
		//	))
		//}

		// Check if vote extensions were enabled during the commit's height: ec.Height.
		// ec is the commit from the previous height, so if extensions were enabled
		// during that height, we ensure they are present and deliver the data to
		// the proposer. If they were not enabled during this previous height, we
		// will not deliver extension data.
		if err := ecs.EnsureExtension(ap.VoteExtensionsEnabled(ec.Height)); err != nil {
			panic(fmt.Errorf("commit at height %d has problems with vote extension data; err %w", ec.Height, err))
		}

		votes[i] = abci.ExtendedVoteInfo{
			Validator:          types.TM2PB.Validator(val),
			BlockIdFlag:        cmtproto.BlockIDFlag(ecs.BlockIDFlag),
			VoteExtension:      ecs.Extension,
			ExtensionSignature: ecs.ExtensionSignature,
		}
	}

	return abci.ExtendedCommitInfo{
		Round: ec.Round,
		Votes: votes,
	}
}

func validateValidatorUpdates(abciUpdates []abci.ValidatorUpdate,
	params types.ValidatorParams) error {
	for _, valUpdate := range abciUpdates {
		if valUpdate.GetPower() < 0 {
			return fmt.Errorf("voting power can't be negative %v", valUpdate)
		} else if valUpdate.GetPower() == 0 {
			// continue, since this is deleting the validator, and thus there is no
			// pubkey to check
			continue
		}

		// Check if validator's pubkey matches an ABCI type in the consensus params
		pk, err := cryptoenc.PubKeyFromProto(valUpdate.PubKey)
		if err != nil {
			return err
		}

		if !types.IsValidPubkeyType(params, pk.Type()) {
			return fmt.Errorf("validator %v is using pubkey %s, which is unsupported for consensus",
				valUpdate, pk.Type())
		}
	}
	return nil
}

// updateState returns a new State updated according to the header and responses.
func updateState(
	state State,
	blockID types.BlockID,
	header *types.Header,
	abciResponse *abci.ResponseFinalizeBlock,
	validatorUpdates []*types.Validator,
) (State, error) {

	// Copy the valset so we can apply changes from EndBlock
	// and update s.LastValidators and s.Validators.
	nValSet := state.NextValidators.Copy()

	// Update the validator set with the latest abciResponse.
	lastHeightValsChanged := state.LastHeightValidatorsChanged
	if len(validatorUpdates) > 0 {
		err := nValSet.UpdateWithChangeSet(validatorUpdates)
		if err != nil {
			return state, fmt.Errorf("changing validator set: %w", err)
		}
		// Change results from this height but only applies to the next next height.
		lastHeightValsChanged = header.Height + 1 + 1
	}

	// Update validator proposer priority and set state variables.
	nValSet.IncrementProposerPriority(1)

	// Update the params with the latest abciResponse.
	nextParams := state.ConsensusParams
	lastHeightParamsChanged := state.LastHeightConsensusParamsChanged
	if abciResponse.ConsensusParamUpdates != nil {
		// NOTE: must not mutate state.ConsensusParams
		nextParams = state.ConsensusParams.Update(abciResponse.ConsensusParamUpdates)
		err := nextParams.ValidateBasic()
		if err != nil {
			return state, fmt.Errorf("validating new consensus params: %w", err)
		}

		err = state.ConsensusParams.ValidateUpdate(abciResponse.ConsensusParamUpdates, header.Height)
		if err != nil {
			return state, fmt.Errorf("updating consensus params: %w", err)
		}

		state.Version.Consensus.App = nextParams.Version.App

		// Change results from this height but only applies to the next height.
		lastHeightParamsChanged = header.Height + 1
	}

	nextVersion := state.Version

	// NOTE: the AppHash and the VoteExtension has not been populated.
	// It will be filled on state.Save.
	return State{
		Version:                          nextVersion,
		ChainID:                          state.ChainID,
		InitialHeight:                    state.InitialHeight,
		LastBlockHeight:                  header.Height,
		LastBlockID:                      blockID,
		LastBlockTime:                    header.Time,
		NextValidators:                   nValSet,
		Validators:                       state.NextValidators.Copy(),
		LastValidators:                   state.Validators.Copy(),
		PreValidators:                    state.LastValidators.Copy(),
		LastHeightValidatorsChanged:      lastHeightValsChanged,
		ConsensusParams:                  nextParams,
		LastHeightConsensusParamsChanged: lastHeightParamsChanged,
		//LastResultsHash:                  TxResultsHash(abciResponse.TxResults),
		AppHash:      abciResponse.AppHash,
		LastBlockTxs: state.LastBlockTxs,
	}, nil
}

// Fire NewBlock, NewBlockHeader.
// Fire TxEvent for every tx.
// NOTE: if CometBFT crashes before commit, some or all of these events may be published again.
func fireEvents(
	logger log.Logger,
	eventBus types.BlockEventPublisher,
	block *types.Block,
	blockID types.BlockID,
	abciResponse *abci.ResponseFinalizeBlock,
	validatorUpdates []*types.Validator,
	blockTxKeys *types.BlockTxKeys,
) {
	t1 := time.Now()
	if err := eventBus.PublishEventNewBlock(types.EventDataNewBlock{
		Block:               block,
		BlockID:             blockID,
		ResultFinalizeBlock: *abciResponse,
	}); err != nil {
		logger.Error("failed publishing new block", "err", err)
	}
	t2 := time.Now()

	if err := eventBus.PublishEventNewBlockEvents(types.EventDataNewBlockEvents{
		Height: block.Height,
		Events: abciResponse.Events,
		NumTxs: int64(len(block.Txs)),
	}); err != nil {
		logger.Error("failed publishing new block events", "err", err)
	}
	t3 := time.Now()

	if len(block.Evidence.Evidence) != 0 {
		for _, ev := range block.Evidence.Evidence {
			if err := eventBus.PublishEventNewEvidence(types.EventDataNewEvidence{
				Evidence: ev,
				Height:   block.Height,
			}); err != nil {
				logger.Error("failed publishing new evidence", "err", err)
			}
		}
	}
	t4 := time.Now()
	var wg sync.WaitGroup
	wg.Add(block.Data.Txs.Len())
	for i, tx := range block.Data.Txs {
		var hash []byte
		if blockTxKeys != nil {
			hash = blockTxKeys.TxKeys[i][:]
		}
		go func(index int, newTx types.Tx, hash []byte) {
			defer wg.Done()
			//startTime := time.Now()
			namespaceId, err := block.GetTxNamespaceIdByIndex(int32(index))
			//t1 := time.Now()
			if err != nil {
				logger.Error("failed get tx namespace by index", "err", err)
			}
			if err := eventBus.PublishEventTx(types.EventDataTx{NamespaceId: types.Namespace(namespaceId), TxResult: abci.TxResult{
				Height: block.Height,
				Index:  uint32(index),
				Tx:     newTx,
				Result: *(abciResponse.TxResults[index]),
			}}, hash); err != nil {
				logger.Error("failed publishing event TX", "err", err)
			}
			//t2 := time.Now()
			//fmt.Printf("event tx data get namespaceId use time %v,  PublishEventTx use time %v\n", t1.Sub(startTime).String(), t2.Sub(t1).String())
		}(i, tx, hash)

	}
	wg.Wait()
	t5 := time.Now()

	if err := eventBus.PublishEventNewBlockHeader(types.EventDataNewBlockHeader{
		Header: block.Header,
	}); err != nil {
		logger.Error("failed publishing new block header", "err", err)
	}
	t6 := time.Now()

	if len(validatorUpdates) > 0 {
		if err := eventBus.PublishEventValidatorSetUpdates(
			types.EventDataValidatorSetUpdates{ValidatorUpdates: validatorUpdates}); err != nil {
			logger.Error("failed publishing event", "err", err)
		}
	}
	t7 := time.Now()
	logger.Info("fire event", "publish new block", t2.Sub(t1).String(), "new block event", t3.Sub(t2).String(), "NewEvidence", t4.Sub(t3).String(), "event tx data", t5.Sub(t4).String(), "publish new block header", t6.Sub(t5).String(), "PublishEventValidatorSetUpdates", t7.Sub(t6).String())
}

//----------------------------------------------------------------------------------------------------
// Execute block without state. TODO: eliminate

// ExecCommitBlock executes and commits a block on the proxyApp without validating or mutating the state.
// It returns the application root hash (result of abci.Commit).
func ExecCommitBlock(
	appConnConsensus proxy.AppConnConsensus,
	block *types.Block,
	logger log.Logger,
	store Store,
	initialHeight int64,
) ([]byte, error) {

	commitInfo := buildLastCommitInfoFromStore(block, store, initialHeight, nil)

	resp, err := appConnConsensus.FinalizeBlock(context.TODO(), &abci.RequestFinalizeBlock{
		Hash:               block.Hash(),
		NextValidatorsHash: block.NextValidatorsHash,
		ProposerAddress:    block.ProposerAddress,
		Height:             block.Height,
		Time:               block.Time,
		DecidedLastCommit:  commitInfo,
		Misbehavior:        block.Evidence.Evidence.ToABCI(),
		Txs:                block.Txs.ToSliceOfBytes(),
		NsTable:            block.NsTable,
	})
	if err != nil {
		logger.Error("error in proxyAppConn.FinalizeBlock", "err", err)
		return nil, err
	}

	// Assert that the application correctly returned tx results for each of the transactions provided in the block
	if len(block.Data.Txs) != len(resp.TxResults) {
		return nil, fmt.Errorf("expected tx results length to match size of transactions in block. Expected %d, got %d", len(block.Data.Txs), len(resp.TxResults))
	}

	logger.Info("executed block", "height", block.Height, "app_hash", fmt.Sprintf("%X", resp.AppHash))

	// Commit block
	_, err = appConnConsensus.Commit(context.TODO())
	if err != nil {
		logger.Error("client error during proxyAppConn.Commit", "err", err)
		return nil, err
	}

	// ResponseCommit has no error or log
	return resp.AppHash, nil
}

func (blockExec *BlockExecutor) pruneBlocks(retainHeight int64, state State) (uint64, error) {
	base := blockExec.blockStore.Base()
	if retainHeight <= base {
		return 0, nil
	}

	amountPruned, prunedHeaderHeight, err := blockExec.blockStore.PruneBlocks(retainHeight, state)
	if err != nil {
		return 0, fmt.Errorf("failed to prune block store: %w", err)
	}

	err = blockExec.Store().PruneStates(base, retainHeight, prunedHeaderHeight)
	if err != nil {
		return 0, fmt.Errorf("failed to prune state store: %w", err)
	}
	return amountPruned, nil
}
