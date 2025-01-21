package consensus

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/cometbft/cometbft/crypto/bls12"
	cmtbytes "github.com/cometbft/cometbft/libs/bytes"
	"github.com/cometbft/cometbft/proto/tendermint/mempool"
	"github.com/cometbft/cometbft/state/txindex"
	"io"
	"os"
	"runtime/debug"
	"runtime/trace"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/cosmos/gogoproto/proto"

	cfg "github.com/cometbft/cometbft/config"
	cstypes "github.com/cometbft/cometbft/consensus/types"
	"github.com/cometbft/cometbft/crypto"
	cmtevents "github.com/cometbft/cometbft/libs/events"
	"github.com/cometbft/cometbft/libs/fail"
	cmtjson "github.com/cometbft/cometbft/libs/json"
	"github.com/cometbft/cometbft/libs/log"
	cmtmath "github.com/cometbft/cometbft/libs/math"
	cmtos "github.com/cometbft/cometbft/libs/os"
	"github.com/cometbft/cometbft/libs/service"
	cmtsync "github.com/cometbft/cometbft/libs/sync"
	"github.com/cometbft/cometbft/p2p"
	cmtproto "github.com/cometbft/cometbft/proto/tendermint/types"
	sm "github.com/cometbft/cometbft/state"
	"github.com/cometbft/cometbft/types"
	cmttime "github.com/cometbft/cometbft/types/time"
)

// Consensus sentinel errors
var (
	ErrInvalidProposalSignature   = errors.New("error invalid proposal signature")
	ErrInvalidProposalRound       = errors.New("error invalid proposal round")
	ErrInvalidProposalPOLRound    = errors.New("error invalid proposal POL round")
	ErrAddingVote                 = errors.New("error adding vote")
	ErrSignatureFoundInPastBlocks = errors.New("found signature from the same key")
	ErrProposalTooManyParts       = errors.New("proposal block has too many parts")

	errPubKeyIsNotSet = errors.New("pubkey is not set. Look for \"Can't get private validator pubkey\" errors")
)

var msgQueueSize = 1000

// msgs from the reactor which may update the state
type msgInfo struct {
	Msg    Message `json:"msg"`
	PeerID p2p.ID  `json:"peer_key"`
}

// internally generated messages which may update the state
type timeoutInfo struct {
	Duration time.Duration         `json:"duration"`
	Height   int64                 `json:"height"`
	Round    int32                 `json:"round"`
	Step     cstypes.RoundStepType `json:"step"`
}

func (ti *timeoutInfo) String() string {
	return fmt.Sprintf("%v ; %d/%d %v", ti.Duration, ti.Height, ti.Round, ti.Step)
}

// interface to the mempool
type txNotifier interface {
	TxsAvailable() <-chan struct{}
}

// interface to the evidence pool
type evidencePool interface {
	// reports conflicting votes to the evidence pool to be processed into evidence
	ReportConflictingVotes(voteA, voteB *types.Vote)
}

// State handles execution of the consensus algorithm.
// It processes votes and proposals, and upon reaching agreement,
// commits blocks to the chain and executes them against the application.
// The internal state machine receives input from peers, the internal validator, and from a timer.
type State struct {
	service.BaseService

	// config details
	config        *cfg.ConsensusConfig
	privValidator types.PrivValidator // for signing votes

	// store blocks and commits
	blockStore sm.BlockStore

	// create and execute blocks
	blockExec *sm.BlockExecutor

	// notify us if txs are available
	txNotifier txNotifier

	// add evidence to the pool
	// when it's detected
	evpool evidencePool

	// internal state
	mtx cmtsync.RWMutex
	cstypes.RoundState
	state sm.State // State until height-1.
	// privValidator pubkey, memoized for the duration of one block
	// to avoid extra requests to HSM
	privValidatorPubKey crypto.PubKey

	// state changes may be triggered by: msgs from peers,
	// msgs from ourself, or by timeouts
	peerMsgQueue       chan msgInfo
	peerVoteMsgQueue   chan msgInfo
	requestTxMsgQueue  chan msgInfo
	responseTxMsgQueue chan msgInfo

	peerProposeMsgQueue      chan msgInfo
	internalVoteMsgQueue     chan msgInfo
	internalProposalMsgQueue chan msgInfo
	timeoutTicker            TimeoutTicker

	// information about about added votes and block parts are written on this channel
	// so statistics can be computed by reactor
	statsMsgQueue chan msgInfo

	// we use eventBus to trigger msg broadcasts in the reactor,
	// and to notify external subscribers, eg. through a websocket
	eventBus *types.EventBus

	// a Write-Ahead Log ensures we can recover from any kind of crash
	// and helps us avoid signing conflicting votes
	wal          WAL
	replayMode   bool // so we don't log signing errors during replay
	doWALCatchup bool // determines if we even try to do the catchup

	// for tests where we want to limit the number of transitions the state makes
	nSteps int

	// some functions can be overwritten for testing
	decideProposal func(height int64, round int32, retries int32, createTimeout int64)
	doPrevote      func(height int64, round int32, proposalBlockPart types.ProposalBlockPart, leaderAddress types.Address)
	setProposal    func(proposal *ProposalMessage, peerID p2p.ID) error

	// closed when we finish shutting down
	done chan struct{}

	// synchronous pubsub between consensus state and reactor.
	// state only emits EventNewRoundStep and EventVote
	evsw cmtevents.EventSwitch

	// for reporting metrics
	metrics *Metrics

	// offline state sync height indicating to which height the node synced offline
	offlineStateSyncHeight int64

	txIndexer txindex.TxIndexer
}

// StateOption sets an optional parameter on the State.
type StateOption func(*State)

// NewState returns a new State.
func NewState(
	config *cfg.ConsensusConfig,
	state sm.State,
	blockExec *sm.BlockExecutor,
	blockStore sm.BlockStore,
	txNotifier txNotifier,
	evpool evidencePool,
	txIndexer txindex.TxIndexer,
	options ...StateOption,
) *State {

	cs := &State{
		config:                   config,
		blockExec:                blockExec,
		blockStore:               blockStore,
		txNotifier:               txNotifier,
		peerMsgQueue:             make(chan msgInfo, msgQueueSize),
		peerProposeMsgQueue:      make(chan msgInfo, msgQueueSize),
		peerVoteMsgQueue:         make(chan msgInfo, msgQueueSize),
		requestTxMsgQueue:        make(chan msgInfo, msgQueueSize),
		responseTxMsgQueue:       make(chan msgInfo, msgQueueSize),
		internalProposalMsgQueue: make(chan msgInfo, msgQueueSize),
		internalVoteMsgQueue:     make(chan msgInfo, msgQueueSize),
		timeoutTicker:            NewTimeoutTicker(),
		statsMsgQueue:            make(chan msgInfo, msgQueueSize),
		done:                     make(chan struct{}),
		doWALCatchup:             true,
		wal:                      nilWAL{},
		evpool:                   evpool,
		evsw:                     cmtevents.NewEventSwitch(),
		metrics:                  NopMetrics(),
		txIndexer:                txIndexer,
	}
	for _, option := range options {
		option(cs)
	}
	// set function defaults (may be overwritten before calling Start)
	cs.decideProposal = cs.defaultDecideProposal
	cs.doPrevote = cs.defaultDoPrevote
	cs.setProposal = cs.defaultSetProposal
	cs.VoteMap = make(map[int64]map[string]cstypes.HeightVoteSet)
	// We have no votes, so reconstruct LastCommit from SeenCommit.
	if state.LastBlockHeight > 0 {
		// In case of out of band performed statesync, the state store
		// will have a state but no extended commit (as no block has been downloaded).
		// If the height at which the vote extensions are enabled is lower
		// than the height at which we statesync, consensus will panic because
		// it will try to reconstruct the extended commit here.
		if cs.offlineStateSyncHeight != 0 {
			cs.reconstructSeenCommit(state)
		} else {
			cs.reconstructLastCommit(state)
		}
	}

	// NOTE: we do not call scheduleRound0 yet, we do that upon Start()

	cs.BaseService = *service.NewBaseService(nil, "State", cs)
	cs.updateToState(state)
	cs.PeerTxList = types.Txs{}

	return cs
}

// SetLogger implements Service.
func (cs *State) SetLogger(l log.Logger) {
	cs.BaseService.Logger = l
	cs.timeoutTicker.SetLogger(l)
}

// SetEventBus sets event bus.
func (cs *State) SetEventBus(b *types.EventBus) {
	cs.eventBus = b
	cs.blockExec.SetEventBus(b)
}

// StateMetrics sets the metrics.
func StateMetrics(metrics *Metrics) StateOption {
	return func(cs *State) { cs.metrics = metrics }
}

// OfflineStateSyncHeight indicates the height at which the node
// statesync offline - before booting sets the metrics.
func OfflineStateSyncHeight(height int64) StateOption {
	return func(cs *State) { cs.offlineStateSyncHeight = height }
}

// String returns a string.
func (cs *State) String() string {
	// better not to access shared variables
	return "ConsensusState"
}

// GetState returns a copy of the chain state.
func (cs *State) GetState() sm.State {
	cs.mtx.RLock()
	defer cs.mtx.RUnlock()
	return cs.state.Copy()
}

// GetLastHeight returns the last height committed.
// If there were no blocks, returns 0.
func (cs *State) GetLastHeight() int64 {
	cs.mtx.RLock()
	defer cs.mtx.RUnlock()
	return cs.RoundState.Height - 1
}

// GetRoundState returns a shallow copy of the internal consensus state.
func (cs *State) GetRoundState() *cstypes.RoundState {
	//cs.mtx.RLock()
	rs := cs.RoundState // copy
	//cs.mtx.RUnlock()
	return &rs
}

// GetRoundStateJSON returns a json of RoundState.
func (cs *State) GetRoundStateJSON() ([]byte, error) {
	cs.mtx.RLock()
	defer cs.mtx.RUnlock()
	return cmtjson.Marshal(cs.RoundState)
}

// GetRoundStateSimpleJSON returns a json of RoundStateSimple
func (cs *State) GetRoundStateSimpleJSON() ([]byte, error) {
	cs.mtx.RLock()
	defer cs.mtx.RUnlock()
	return cmtjson.Marshal(cs.RoundState.RoundStateSimple())
}

// GetValidators returns a copy of the current validators.
func (cs *State) GetValidators() (int64, []*types.Validator) {
	cs.mtx.RLock()
	defer cs.mtx.RUnlock()
	return cs.state.LastBlockHeight, cs.state.Validators.Copy().Validators
}

// SetPrivValidator sets the private validator account for signing votes. It
// immediately requests pubkey and caches it.
func (cs *State) SetPrivValidator(priv types.PrivValidator) {
	cs.mtx.Lock()
	defer cs.mtx.Unlock()

	cs.privValidator = priv

	if err := cs.updatePrivValidatorPubKey(); err != nil {
		cs.Logger.Error("failed to get private validator pubkey", "err", err)
	}
}

// SetTimeoutTicker sets the local timer. It may be useful to overwrite for
// testing.
func (cs *State) SetTimeoutTicker(timeoutTicker TimeoutTicker) {
	cs.mtx.Lock()
	cs.timeoutTicker = timeoutTicker
	cs.mtx.Unlock()
}

// LoadCommit loads the commit for a given height.
func (cs *State) LoadCommit(height int64) *types.Commit {
	cs.mtx.RLock()
	defer cs.mtx.RUnlock()

	if height == cs.blockStore.Height() {
		return cs.blockStore.LoadSeenCommit(height)
	}

	return cs.blockStore.LoadBlockCommit(height)
}

// OnStart loads the latest state via the WAL, and starts the timeout and
// receive routines.
func (cs *State) OnStart() error {
	// We may set the WAL in testing before calling Start, so only OpenWAL if its
	// still the nilWAL.
	if _, ok := cs.wal.(nilWAL); ok {
		if err := cs.loadWalFile(); err != nil {
			return err
		}
	}

	// we need the timeoutRoutine for replay so
	// we don't block on the tick chan.
	// NOTE: we will get a build up of garbage go routines
	// firing on the tockChan until the receiveRoutine is started
	// to deal with them (by that point, at most one will be valid)
	if err := cs.timeoutTicker.Start(); err != nil {
		return err
	}

	// We may have lost some votes if the process crashed reload from consensus
	// log to catchup.
	//if cs.doWALCatchup {
	repairAttempted := false

LOOP:
	for {
		err := cs.catchupReplay(cs.Height)
		switch {
		case err == nil:
			break LOOP

		case !IsDataCorruptionError(err):
			cs.Logger.Error("error on catchup replay; proceeding to start state anyway", "err", err)
			break LOOP

		case repairAttempted:
			return err
		}

		cs.Logger.Error("the WAL file is corrupted; attempting repair", "err", err)

		// 1) prep work
		if err := cs.wal.Stop(); err != nil {
			return err
		}

		repairAttempted = true

		// 2) backup original WAL file
		corruptedFile := fmt.Sprintf("%s.CORRUPTED", cs.config.WalFile())
		if err := cmtos.CopyFile(cs.config.WalFile(), corruptedFile); err != nil {
			return err
		}

		cs.Logger.Debug("backed up WAL file", "src", cs.config.WalFile(), "dst", corruptedFile)

		// 3) try to repair (WAL file will be overwritten!)
		if err := repairWalFile(corruptedFile, cs.config.WalFile()); err != nil {
			cs.Logger.Error("the WAL repair failed", "err", err)
			return err
		}

		cs.Logger.Info("successful WAL repair")

		// reload WAL file
		if err := cs.loadWalFile(); err != nil {
			return err
		}
	}
	//}

	if cs.Height > cs.state.InitialHeight {
		cacheHeight := types.ProposalCache
		endBlock := cs.Height - 1
		startBlock := int64(1)
		if cacheHeight < endBlock {
			startBlock = endBlock - cacheHeight + startBlock
		}
		pro, found, err := cs.wal.SearchForProposal(startBlock, endBlock, &WALSearchOptions{IgnoreDataCorruptionErrors: true})
		if err != nil {
			cs.Logger.Error("search proposal error", "err", err)
		}
		if found && len(pro) > 0 {
			for _, msg := range pro {
				proposalBlockPart := types.ProposalBlockPart{Proposal: msg.Proposal}
				cs.RoundState.PushProposalBlock(msg.Proposal.Height, msg.Proposal.Round, proposalBlockPart)
			}
		}
	}

	if err := cs.evsw.Start(); err != nil {
		cs.Logger.Error("Start evsw error", "err", err)
		return err
	}

	// Double Signing Risk Reduction
	if err := cs.checkDoubleSigningRisk(cs.Height); err != nil {
		cs.Logger.Error("Check double signing rist error", "err", err)
		return err
	}

	// now start the receiveRoutine
	go cs.receiveRoutine(0)
	go cs.receiveProposeRoutine(0)
	go cs.receiveRequestTxRoutine(0)

	go cs.receiveVoteRoutine(0)

	// schedule the first round!
	// use GetRoundState so we don't race the receiveRoutine for access
	cs.scheduleRound0(cs.GetRoundState())

	return nil
}

// timeoutRoutine: receive requests for timeouts on tickChan and fire timeouts on tockChan
// receiveRoutine: serializes processing of proposoals, block parts, votes; coordinates state transitions
func (cs *State) startRoutines(maxSteps int) {
	err := cs.timeoutTicker.Start()
	if err != nil {
		cs.Logger.Error("failed to start timeout ticker", "err", err)
		return
	}

	go cs.receiveRoutine(maxSteps)
	go cs.receiveProposeRoutine(maxSteps)
	go cs.receiveVoteRoutine(maxSteps)
}

// loadWalFile loads WAL data from file. It overwrites cs.wal.
func (cs *State) loadWalFile() error {
	wal, err := cs.OpenWAL(cs.config.WalFile())
	if err != nil {
		cs.Logger.Error("failed to load state WAL", "err", err)
		return err
	}

	cs.wal = wal
	return nil
}

// OnStop implements service.Service.
func (cs *State) OnStop() {
	if err := cs.evsw.Stop(); err != nil {
		cs.Logger.Error("failed trying to stop eventSwitch", "error", err)
	}

	if err := cs.timeoutTicker.Stop(); err != nil {
		cs.Logger.Error("failed trying to stop timeoutTicket", "error", err)
	}
	// WAL is stopped in receiveRoutine.
}

// Wait waits for the the main routine to return.
// NOTE: be sure to Stop() the event switch and drain
// any event channels or this may deadlock
func (cs *State) Wait() {
	<-cs.done
}

// OpenWAL opens a file to log all consensus messages and timeouts for
// deterministic accountability.
func (cs *State) OpenWAL(walFile string) (WAL, error) {
	wal, err := NewWAL(walFile)
	if err != nil {
		cs.Logger.Error("failed to open WAL", "file", walFile, "err", err)
		return nil, err
	}

	wal.SetLogger(cs.Logger.With("wal", walFile))

	if err := wal.Start(); err != nil {
		cs.Logger.Error("failed to start WAL", "err", err)
		return nil, err
	}

	return wal, nil
}

//------------------------------------------------------------
// Public interface for passing messages into the consensus state, possibly causing a state transition.
// If peerID == "", the msg is considered internal.
// Messages are added to the appropriate queue (peer or internal).
// If the queue is full, the function may block.
// TODO: should these return anything or let callers just use events?

// AddVote inputs a vote.
func (cs *State) AddVote(vote *types.Vote, peerID p2p.ID) (added bool, err error) {
	if peerID == "" {
		cs.internalVoteMsgQueue <- msgInfo{&VoteMessage{vote}, ""}
	} else {
		cs.peerMsgQueue <- msgInfo{&VoteMessage{vote}, peerID}
	}

	// TODO: wait for event?!
	return false, nil
}

// AddProposalBlockPart inputs a part of the proposal block.
func (cs *State) AddProposalBlockPart(height int64, round int32, part *types.Part, peerID p2p.ID) error {
	if peerID == "" {
		cs.internalProposalMsgQueue <- msgInfo{&BlockPartMessage{height, round, part}, ""}
	} else {
		cs.peerMsgQueue <- msgInfo{&BlockPartMessage{height, round, part}, peerID}
	}

	// TODO: wait for event?!
	return nil
}

// SetProposalAndBlock inputs the proposal and all block parts.
func (cs *State) SetProposalAndBlock(
	proposal *types.Proposal,
	block *types.Block, //nolint:revive
	parts *types.PartSet,
	peerID p2p.ID,
) error {

	return nil
}

//------------------------------------------------------------
// internal functions for managing the state

func (cs *State) updateHeight(height int64) {
	cs.metrics.Height.Set(float64(height))
	cs.Height = height
}

func (cs *State) updateRoundStep(round int32, step cstypes.RoundStepType) {
	if !cs.replayMode {
		if round != cs.Round || round == 0 && step == cstypes.RoundStepNewRound {
			cs.metrics.MarkRound(cs.Round, cs.StartTime)
		}
		if cs.Step != step {
			cs.metrics.MarkStep(cs.Step)
		}
	}
	cs.Round = round
	cs.Step = step
}

// enterNewRound(height, 0) at cs.StartTime.
func (cs *State) scheduleRound0(rs *cstypes.RoundState) {
	// cs.Logger.Info("scheduleRound0", "now", cmttime.Now(), "startTime", cs.StartTime)
	sleepDuration := rs.StartTime.Sub(cmttime.Now())
	cs.Logger.Info("schedule round0", "heigh", rs.Height, "duration", sleepDuration)
	cs.scheduleTimeout(sleepDuration, rs.Height, 0, cstypes.RoundStepNewHeight)
}

// Attempt to schedule a timeout (by sending timeoutInfo on the tickChan)
func (cs *State) scheduleTimeout(duration time.Duration, height int64, round int32, step cstypes.RoundStepType) {
	cs.timeoutTicker.ScheduleTimeout(timeoutInfo{duration, height, round, step})
}

// send a msg into the receiveRoutine regarding our own proposal, block part
func (cs *State) sendInternalProposalMessage(mi msgInfo) {
	select {
	case cs.internalProposalMsgQueue <- mi:
	default:
		// NOTE: using the go-routine means our votes can
		// be processed out of order.
		// TODO: use CList here for strict determinism and
		// attempt push to internalMsgQueue in receiveRoutine
		cs.Logger.Debug("internal proposal msg queue is full; using a go-routine")
		go func() { cs.internalProposalMsgQueue <- mi }()
	}
}

// send a msg into the receiveRoutine regarding our own  vote
func (cs *State) sendInternalVoteMessage(mi msgInfo) {
	select {
	case cs.internalVoteMsgQueue <- mi:
	default:
		// NOTE: using the go-routine means our votes can
		// be processed out of order.
		// TODO: use CList here for strict determinism and
		// attempt push to internalMsgQueue in receiveRoutine
		cs.Logger.Debug("internal vote msg queue is full; using a go-routine")
		go func() { cs.internalVoteMsgQueue <- mi }()
	}
}

// ReconstructSeenCommit reconstructs the seen commit
// This function is meant to be called after statesync
// that was performed offline as to avoid interfering with vote
// extensions.
func (cs *State) reconstructSeenCommit(state sm.State) {
	votes, err := cs.votesFromSeenCommit(state)
	if err != nil {
		panic(fmt.Sprintf("failed to reconstruct last commit; %s", err))
	}
	cs.LastCommit = votes
}

// Reconstruct the LastCommit from either SeenCommit or the ExtendedCommit. SeenCommit
// and ExtendedCommit are saved along with the block. If VoteExtensions are required
// the method will panic on an absent ExtendedCommit or an ExtendedCommit without
// extension data.
func (cs *State) reconstructLastCommit(state sm.State) int32 {
	if state.LastBlockHeight > state.InitialHeight {
		validRound := cs.blockStore.LoadBlock(state.LastBlockHeight).LastCommit.Round

		extensionsEnabled := state.ConsensusParams.ABCI.VoteExtensionsEnabled(state.LastBlockHeight)
		if !extensionsEnabled {
			cs.reconstructSeenCommit(state)
			return validRound
		}
		votes, err := cs.votesFromExtendedCommit(state)
		if err != nil {
			panic(fmt.Sprintf("failed to reconstruct last extended commit; %s", err))
		}
		cs.LastCommit = votes
		return validRound
	}
	return 0
}

func (cs *State) votesFromExtendedCommit(state sm.State) (*types.VoteSet, error) {
	ec := cs.blockStore.LoadBlockExtendedCommit(state.LastBlockHeight)
	if ec == nil {
		return nil, fmt.Errorf("extended commit for height %v not found", state.LastBlockHeight)
	}
	if ec.Height != state.LastBlockHeight {
		return nil, fmt.Errorf("heights don't match in votesFromExtendedCommit %v!=%v",
			ec.Height, state.LastBlockHeight)
	}
	vs := ec.ToExtendedVoteSet(state.ChainID, state.LastValidators)
	if !vs.HasTwoThirdsMajority() {
		return nil, errors.New("extended commit does not have +2/3 majority")
	}
	return vs, nil
}

func (cs *State) votesFromSeenCommit(state sm.State) (*types.VoteSet, error) {
	commit := cs.blockStore.LoadSeenCommit(state.LastBlockHeight)
	if commit == nil {
		commit = cs.blockStore.LoadBlockCommit(state.LastBlockHeight)
	}
	if commit == nil {
		return nil, fmt.Errorf("commit for height %v not found", state.LastBlockHeight)
	}
	if commit.Height != state.LastBlockHeight {
		return nil, fmt.Errorf("heights don't match in votesFromSeenCommit %v!=%v",
			commit.Height, state.LastBlockHeight)
	}
	vs := commit.ToVoteSet(state.ChainID, state.LastValidators)
	return vs, nil
}

// Updates State and increments height to match that of state.
// The round becomes 0 and cs.Step becomes cstypes.RoundStepNewHeight.
func (cs *State) updateToState(state sm.State) {
	if cs.CommitRound > -1 && 0 < cs.Height && cs.Height != state.LastBlockHeight {
		panic(fmt.Sprintf(
			"updateToState() expected state height of %v but found %v",
			cs.Height, state.LastBlockHeight,
		))
	}

	if !cs.state.IsEmpty() {
		if cs.state.LastBlockHeight > 0 && cs.state.LastBlockHeight+1 != cs.Height {
			// This might happen when someone else is mutating cs.state.
			// Someone forgot to pass in state.Copy() somewhere?!
			panic(fmt.Sprintf(
				"inconsistent cs.state.LastBlockHeight+1 %v vs cs.Height %v",
				cs.state.LastBlockHeight+1, cs.Height,
			))
		}
		if cs.state.LastBlockHeight > 0 && cs.Height == cs.state.InitialHeight {
			panic(fmt.Sprintf(
				"inconsistent cs.state.LastBlockHeight %v, expected 0 for initial height %v",
				cs.state.LastBlockHeight, cs.state.InitialHeight,
			))
		}

		// If state isn't further out than cs.state, just ignore.
		// This happens when SwitchToConsensus() is called in the reactor.
		// We don't want to reset e.g. the Votes, but we still want to
		// signal the new round step, because other services (eg. txNotifier)
		// depend on having an up-to-date peer state!
		if state.LastBlockHeight < cs.state.LastBlockHeight {
			cs.Logger.Info(
				"ignoring updateToState()",
				"new_height", state.LastBlockHeight+1,
				"old_height", cs.state.LastBlockHeight+1,
			)
			cs.newStep()
			return
		}
	}

	// Reset fields based on state.
	validators := state.Validators

	switch {
	case state.LastBlockHeight == 0: // Very first commit should be empty.
		cs.LastCommit = (*types.VoteSet)(nil)
	case cs.CommitRound > -1 && cs.Votes != nil: // Otherwise, use cs.Votes
		if !cs.Votes.Precommits(cs.CommitRound).HasTwoThirdsMajority() {
			panic(fmt.Sprintf(
				"wanted to form a commit, but precommits (H/R: %d/%d) didn't have 2/3+: %v",
				state.LastBlockHeight, cs.CommitRound, cs.Votes.Precommits(cs.CommitRound),
			))
		}

		cs.LastCommit = cs.Votes.Precommits(cs.CommitRound)

	case cs.LastCommit == nil:

	}

	// Next desired block height
	height := state.LastBlockHeight + 1
	if height == 1 {
		height = state.InitialHeight
	}

	// RoundState fields
	cs.updateHeight(height)
	cs.updateRoundStep(0, cstypes.RoundStepNewHeight)

	if cs.CommitTime.IsZero() {
		// "Now" makes it easier to sync up dev nodes.
		// We add timeoutCommit to allow transactions
		// to be gathered for the first block.
		// And alternative solution that relies on clocks:
		// cs.StartTime = state.LastBlockTime.Add(timeoutCommit)
		cs.StartTime = cs.config.ProposeTime(cmttime.Now())
	} else {
		cs.StartTime = cs.config.ProposeTime(cs.CommitTime)
	}

	cs.Validators = validators
	//cs.Proposal = nil
	cs.LockedRound = -1
	cs.LockedBlock = nil
	cs.LockedBlockParts = nil
	//cs.ValidRound = -1
	cs.ValidBlockParts = nil
	if state.ConsensusParams.ABCI.VoteExtensionsEnabled(height) {
		cs.Votes = cstypes.NewExtendedHeightVoteSet(state.ChainID, height, validators)
	} else {
		cs.Votes = cstypes.NewHeightVoteSet(state.ChainID, height, validators)
	}
	cs.CommitRound = -1
	cs.LastValidators = state.LastValidators
	cs.TriggeredTimeoutPrecommit = false

	cs.state = state
	cs.Logger.Info("end block update cs validator", "height", cs.Height, "round", cs.ValidRound, "leader", cs.Validators.GetProposer().Address.String(), "cs state leader", cs.state.Validators.GetProposer().Address.String(), "next validator", cs.state.NextValidators.GetProposer().Address.String())
	for i, val := range state.Validators.Validators {
		cs.Logger.Info("end block ===========", "height", cs.Height, "val", val.Address.String(), "index", i)
	}
	// Finally, broadcast RoundState
	cs.newStep()
}

func (cs *State) newStep() {
	rs := cs.RoundStateEvent()
	if err := cs.wal.Write(rs); err != nil {
		cs.Logger.Error("failed writing to WAL", "err", err)
	}

	cs.nSteps++

	// newStep is called by updateToState in NewState before the eventBus is set!
	if cs.eventBus != nil {
		if err := cs.eventBus.PublishEventNewRoundStep(rs); err != nil {
			cs.Logger.Error("failed publishing new round step", "err", err)
		}

		cs.evsw.FireEvent(types.EventNewRoundStep, &cs.RoundState)
	}
}

//-----------------------------------------
// the main go routines

// receiveRoutine handles messages which may cause state transitions.
// it's argument (n) is the number of messages to process before exiting - use 0 to run forever
// It keeps the RoundState and is the only thing that updates it.
// Updates (state transitions) happen on timeouts, complete proposals, and 2/3 majorities.
// State must be locked before any internal state is updated.
func (cs *State) receiveRoutine(maxSteps int) {
	onExit := func(cs *State) {
		// NOTE: the internalMsgQueue may have signed messages from our
		// priv_val that haven't hit the WAL, but its ok because
		// priv_val tracks LastSig

		// close wal now that we're done writing to it
		if err := cs.wal.Stop(); err != nil {
			cs.Logger.Error("failed trying to stop WAL", "error", err)
		}

		cs.wal.Wait()
		close(cs.done)
	}

	defer func() {
		if r := recover(); r != nil {
			cs.Logger.Error("CONSENSUS FAILURE!!!", "err", r, "stack", string(debug.Stack()))
			// stop gracefully
			//
			// NOTE: We most probably shouldn't be running any further when there is
			// some unexpected panic. Some unknown error happened, and so we don't
			// know if that will result in the validator signing an invalid thing. It
			// might be worthwhile to explore a mechanism for manual resuming via
			// some console or secure RPC system, but for now, halting the chain upon
			// unexpected consensus bugs sounds like the better option.
			onExit(cs)
		}
	}()

	for {
		if maxSteps > 0 {
			if cs.nSteps >= maxSteps {
				cs.Logger.Debug("reached max steps; exiting receive routine")
				cs.nSteps = 0
				return
			}
		}

		select {
		case <-cs.txNotifier.TxsAvailable():
			cs.handleTxsAvailable()

		case ti := <-cs.timeoutTicker.Chan(): // tockChan:
			if err := cs.wal.Write(ti); err != nil {
				cs.Logger.Error("failed writing to WAL", "err", err)
			}

			// if the timeout is relevant to the rs
			// go to the next step
			cs.handleTimeout(ti, cs.RoundState)

		case <-cs.Quit():
			onExit(cs)
			return
		}
	}
}

//-----------------------------------------
// the main go routines

// receiveProposeRoutine handles messages which may cause state transitions.
func (cs *State) receiveProposeRoutine(maxSteps int) {
	onExit := func(cs *State) {
		// NOTE: the internalMsgQueue may have signed messages from our
		// priv_val that haven't hit the WAL, but its ok because
		// priv_val tracks LastSig

		// close wal now that we're done writing to it
		if err := cs.wal.Stop(); err != nil {
			cs.Logger.Error("failed trying to stop WAL", "error", err)
		}

		cs.wal.Wait()
		close(cs.done)
	}

	defer func() {
		if r := recover(); r != nil {
			cs.Logger.Error("CONSENSUS FAILURE!!!", "err", r, "stack", string(debug.Stack()))
			// stop gracefully
			//
			// NOTE: We most probably shouldn't be running any further when there is
			// some unexpected panic. Some unknown error happened, and so we don't
			// know if that will result in the validator signing an invalid thing. It
			// might be worthwhile to explore a mechanism for manual resuming via
			// some console or secure RPC system, but for now, halting the chain upon
			// unexpected consensus bugs sounds like the better option.
			onExit(cs)
		}
	}()

	for {
		if maxSteps > 0 {
			if cs.nSteps >= maxSteps {
				cs.Logger.Debug("reached max steps; exiting receive routine")
				cs.nSteps = 0
				return
			}
		}

		var mi msgInfo

		select {
		case mi = <-cs.peerProposeMsgQueue:
			if err := cs.wal.Write(mi); err != nil {
				cs.Logger.Error("failed writing to WAL", "err", err)
			}
			// handles proposals, block parts
			cs.mtx.Lock()
			cs.handleMsg(mi)
			cs.mtx.Unlock()
		case mi = <-cs.internalProposalMsgQueue:
			if err := cs.wal.Write(mi); err != nil {
				cs.Logger.Error("failed writing to WAL", "err", err)
			}
			// handles proposals, block parts
			cs.mtx.Lock()
			cs.handleMsg(mi)
			cs.mtx.Unlock()

		case <-cs.Quit():
			onExit(cs)
			return
		}
	}
}

//-----------------------------------------
// the main go routines

// receiveVoteRoutine handles messages which may cause state transitions.
func (cs *State) receiveRequestTxRoutine(maxSteps int) {
	onExit := func(cs *State) {
		// NOTE: the internalMsgQueue may have signed messages from our
		// priv_val that haven't hit the WAL, but its ok because
		// priv_val tracks LastSig

		// close wal now that we're done writing to it
		if err := cs.wal.Stop(); err != nil {
			cs.Logger.Error("failed trying to stop WAL", "error", err)
		}

		cs.wal.Wait()
		close(cs.done)
	}

	defer func() {
		if r := recover(); r != nil {
			cs.Logger.Error("CONSENSUS FAILURE!!!", "err", r, "stack", string(debug.Stack()))
			// stop gracefully
			//
			// NOTE: We most probably shouldn't be running any further when there is
			// some unexpected panic. Some unknown error happened, and so we don't
			// know if that will result in the validator signing an invalid thing. It
			// might be worthwhile to explore a mechanism for manual resuming via
			// some console or secure RPC system, but for now, halting the chain upon
			// unexpected consensus bugs sounds like the better option.
			onExit(cs)
		}
	}()

	for {
		if maxSteps > 0 {
			if cs.nSteps >= maxSteps {
				cs.Logger.Info("reached max steps; exiting receive routine", "cs.nSteps", cs.nSteps, "max steps", maxSteps)
				cs.nSteps = 0
				return
			}
		}
		var mi msgInfo

		select {
		case mi = <-cs.requestTxMsgQueue:
			switch msg := mi.Msg.(type) {
			case *RequestTxMessage:
				key := msg.TxKey
				cs.Logger.Info("apply request tx message", "tx key", hex.EncodeToString(key))

				fromProto, err := types.TxKeyFromProto(&cmtproto.TxKey{TxKey: key})
				if err != nil {
					cs.Logger.Error("failed tx key from proto", "err", err)
					continue
				}
				keys := []types.TxKey{fromProto}
				forKeys, _, _ := cs.blockExec.GetTxsForKeys(keys, nil, nil, nil)
				var tx []byte
				if forKeys.Len() == 1 {
					tx = forKeys[0]
				} else {
					tsRes, err := cs.txIndexer.Get(key)
					if err != nil {
						cs.Logger.Error("failed find tx", "err", err)
						continue
					}
					if tsRes == nil || tsRes.Tx == nil {
						cs.Logger.Error("failed find tx not find", "key", hex.EncodeToString(key))
						continue
					}
					tx = tsRes.Tx
				}

				responseTx := types.ResponseTx{
					TxKey:  key,
					Tx:     tx,
					PeerId: string(mi.PeerID),
				}
				cs.Logger.Info("apply request tx message,find tx", "tx key", hex.EncodeToString(key), "id", mi.PeerID)

				if err := cs.eventBus.PublishEventResponseTx(responseTx); err != nil {
					cs.Logger.Error("failed publishing event response tx", "err", err)
					continue
				}
				cs.evsw.FireEvent(types.EventResponseTx, responseTx)

			default:
			}
		case mi = <-cs.responseTxMsgQueue:

			cs.Logger.Debug("response tx msg", "id", mi.PeerID)
			switch msg := mi.Msg.(type) {
			case *ResponseTxMessage:
				cs.Logger.Info("response tx msg,check tx", "id", mi.PeerID, "length", cs.PeerTxList.Len(), "key", hex.EncodeToString(msg.TxKey))
				cs.PeerTxList = append(cs.PeerTxList, msg.Tx)
			default:
				cs.Logger.Info("response tx msg,default", "id", mi.PeerID, "msg", msg)

			}
		case <-cs.Quit():
			onExit(cs)
			return
		}
	}
}

//-----------------------------------------
// the main go routines

// receiveVoteRoutine handles messages which may cause state transitions.
func (cs *State) receiveVoteRoutine(maxSteps int) {
	onExit := func(cs *State) {
		// NOTE: the internalMsgQueue may have signed messages from our
		// priv_val that haven't hit the WAL, but its ok because
		// priv_val tracks LastSig

		// close wal now that we're done writing to it
		if err := cs.wal.Stop(); err != nil {
			cs.Logger.Error("failed trying to stop WAL", "error", err)
		}

		cs.wal.Wait()
		close(cs.done)
	}

	defer func() {
		if r := recover(); r != nil {
			cs.Logger.Error("CONSENSUS FAILURE!!!", "err", r, "stack", string(debug.Stack()))
			// stop gracefully
			//
			// NOTE: We most probably shouldn't be running any further when there is
			// some unexpected panic. Some unknown error happened, and so we don't
			// know if that will result in the validator signing an invalid thing. It
			// might be worthwhile to explore a mechanism for manual resuming via
			// some console or secure RPC system, but for now, halting the chain upon
			// unexpected consensus bugs sounds like the better option.
			onExit(cs)
		}
	}()

	for {
		if maxSteps > 0 {
			if cs.nSteps >= maxSteps {
				cs.Logger.Debug("reached max steps; exiting receive routine")
				cs.nSteps = 0
				return
			}
		}

		var mi msgInfo

		select {
		case mi = <-cs.peerVoteMsgQueue:
			if err := cs.wal.Write(mi); err != nil {
				cs.Logger.Error("failed writing to WAL", "err", err)
			}
			// handles proposals, block parts
			cs.handleMsg(mi)
		case mi = <-cs.internalVoteMsgQueue:
			if err := cs.wal.Write(mi); err != nil {
				cs.Logger.Error("failed writing to WAL", "err", err)
			}
			// handles proposals, block parts
			cs.handleMsg(mi)

		case <-cs.Quit():
			onExit(cs)
			return
		}
	}
}

// state transitions on complete-proposal, 2/3-any, 2/3-one
func (cs *State) handleMsg(mi msgInfo) {

	var (
		added bool
		err   error
	)

	msg, peerID := mi.Msg, mi.PeerID

	switch msg := msg.(type) {
	case *ProposalMessage:
		// will not cause transition.
		// once proposal is set, we can receive block parts
		err = cs.setProposal(msg, peerID)

	case *BlockPartMessage:
		// if the proposal is complete, we'll enterPrevote or tryFinalizeCommit
		added, err = cs.addProposalBlockPart(msg, peerID)

		// We unlock here to yield to any routines that need to read the the RoundState.
		// Previously, this code held the lock from the point at which the final block
		// part was received until the block executed against the application.
		// This prevented the reactor from being able to retrieve the most updated
		// version of the RoundState. The reactor needs the updated RoundState to
		// gossip the now completed block.
		//
		// This code can be further improved by either always operating on a copy
		// of RoundState and only locking when switching out State's copy of
		// RoundState with the updated copy or by emitting RoundState events in
		// more places for routines depending on it to listen for.
		if added {
			cs.statsMsgQueue <- mi
		} else {
			cs.Logger.Info(
				"received block part add part false",
				"height", cs.Height,
				"cs_round", cs.Round,
				"block_round", msg.Round,
			)
		}

		if err != nil {
			cs.Logger.Debug(
				"received block part from wrong round",
				"height", cs.Height,
				"cs_round", cs.Round,
				"block_round", msg.Round,
			)
			err = nil
		}

	case *VoteMessage:
		// attempt to add the vote and dupeout the validator if its a duplicate signature
		// if the vote gives us a 2/3-any or 2/3-one, we transition
		added, err = cs.tryAddVote(msg.Vote, peerID)
		if added {
			cs.statsMsgQueue <- mi
		}

		// if err == ErrAddingVote {
		// TODO: punish peer
		// We probably don't want to stop the peer here. The vote does not
		// necessarily comes from a malicious peer but can be just broadcasted by
		// a typical peer.
		// https://github.com/tendermint/tendermint/issues/1281
		// }

		// NOTE: the vote is broadcast to peers by the reactor listening
		// for vote events

		// TODO: If rs.Height == vote.Height && rs.Round < vote.Round,
		// the peer is sending us CatchupCommit precommits.
		// We could make note of this and help filter in broadcastHasVoteMessage().

	default:
		cs.Logger.Error("unknown msg type", "type", fmt.Sprintf("%T", msg))
		return
	}

	if err != nil {
		cs.Logger.Error(
			"failed to process message",
			"height", cs.Height,
			"round", cs.Round,
			"peer", peerID,
			"msg_type", fmt.Sprintf("%T", msg),
			"err", err,
		)
	}
}

func (cs *State) handleTimeout(ti timeoutInfo, rs cstypes.RoundState) {
	cs.mtx.Lock()
	defer cs.mtx.Unlock()
	rs = cs.RoundState
	cs.Logger.Info("received tock", "timeout", ti.Duration, "height", ti.Height, "round", ti.Round, "step", ti.Step, "now time", time.Now().String())
	if ti.Height != rs.Height || ti.Round < rs.Round || (ti.Round == rs.Round && ti.Step < rs.Step) {
		cs.Logger.Info("ignoring tock because we are ahead", "height", rs.Height, "round", rs.Round, "step", rs.Step)
		return
	}
	// timeouts must be for current height, round, step

	// the timeout will now cause a state transition

	switch ti.Step {
	case cstypes.RoundStepNewHeight:
		// NewRound event fired from enterNewRound.
		// XXX: should we fire timeout here (for timeout commit)?
		if cs.privValidatorPubKey == nil {
			return
		}
		address := cs.privValidatorPubKey.Address()

		// if not a validator, we're done
		if !cs.Validators.HasAddress(address) {
			cs.Logger.Debug("node is not a validator", "addr", address, "vals", cs.Validators)
			return
		}
		timeout := (cs.config.TimeoutProposeDelta).Milliseconds()

		if cs.isProposer(address) {
			cs.Logger.Info("propose step; our turn to propose", "proposer", address, "height", ti.Height, "timeout mill", ti.Duration.Milliseconds(), "timeout", timeout)
			if ti.Duration.Milliseconds() < 0 && (ti.Duration.Abs().Milliseconds() > (timeout - 40)) {
				cs.Logger.Info("Exceeding the block time", "block", ti.Height, "timeout", timeout)
			} else {
				createTimeout := timeout - 40 - ti.Duration.Abs().Milliseconds()
				cs.decideProposal(ti.Height, ti.Round, 0, createTimeout)
			}
		} else {
			cs.Logger.Info("propose step; Not proposer", "proposer", cs.Validators.GetProposer().Address.String(), "block", ti.Height)
		}
		scheduleTimeout := cs.config.TimeoutProposeDelta
		if ti.Duration.Milliseconds() < 0 {
			if ti.Duration.Abs().Milliseconds() >= timeout {
				scheduleTimeout = 0
			} else {
				scheduleTimeout = time.Duration((timeout + ti.Duration.Milliseconds()) * 1000000)
			}
		}
		cs.Logger.Info("handler round step new height", "height", ti.Height, "timeout mill", ti.Duration.Milliseconds(), "timeout", timeout, "scheduleTimeout", scheduleTimeout)

		cs.scheduleTimeout(scheduleTimeout, ti.Height, ti.Round, cstypes.RoundStepPropose)

	case cstypes.RoundStepPropose:
		if ti.Height >= cs.Height && cs.Height > 1 {
			round := ti.Round + 1
			timeoutVote, err := cs.signVote(cmtproto.ProposalTimeoutType, cs.state.LastBlockID.Hash, cs.state.LastBlockID.PartSetHeader, nil, round, cs.Height, cs.state.NextValidators.GetProposer().Address)
			if err != nil {
				cs.Logger.Error("failed sign vote ", "err", err)
				cs.scheduleTimeout(cs.config.TimeoutProposeDelta+cs.config.TimeoutPropose, ti.Height, ti.Round, cstypes.RoundStepPropose)
				return
			}
			vls := cs.state.Validators.CopyIncrementProposerPriority(round)
			timeoutVote.LeaderAddress = vls.GetProposer().Address
			cs.Logger.Info("new round message ", "height", ti.Height, "round", round, "leader", timeoutVote.LeaderAddress.String())
			cs.sendInternalVoteMessage(msgInfo{&VoteMessage{timeoutVote}, ""})
			if timeoutVote.LeaderAddress.String() != cs.privValidatorPubKey.Address().String() {
				if err := cs.eventBus.PublishEventVote(types.EventDataVote{Vote: timeoutVote}); err != nil {
					cs.Logger.Error("failed publishing vote timeout wait", "err", err)
				}
				cs.evsw.FireEvent(types.EventVote, timeoutVote)
			}

			cs.scheduleTimeout(cs.config.TimeoutProposeDelta+cs.config.TimeoutPropose+ti.Duration, ti.Height, round, cstypes.RoundStepPropose)
			cs.newStep()

		}

	default:
		panic(fmt.Sprintf("invalid timeout step: %v", ti.Step))
	}
}

func (cs *State) handleTxsAvailable() {
	cs.mtx.Lock()
	defer cs.mtx.Unlock()

	// We only need to do this for round 0.
	if cs.Round != 0 {
		return
	}

	switch cs.Step {
	case cstypes.RoundStepNewHeight: // timeoutCommit phase
		if cs.needProofBlock(cs.Height) {
			// enterPropose will be called by enterNewRound
			return
		}

		// +1ms to ensure RoundStepNewRound timeout always happens after RoundStepNewHeight
		timeoutCommit := cs.StartTime.Sub(cmttime.Now()) + 1*time.Millisecond
		cs.scheduleTimeout(timeoutCommit, cs.Height, 0, cstypes.RoundStepNewRound)

	case cstypes.RoundStepNewRound: // after timeoutCommit
		cs.enterPropose(cs.Height, 0)
	}
}

//-----------------------------------------------------------------------------
// State functions
// Used internally by handleTimeout and handleMsg to make state transitions

// Enter: `timeoutNewHeight` by startTime (commitTime+timeoutCommit),
//
//	or, if SkipTimeoutCommit==true, after receiving all precommits from (height,round-1)
//
// Enter: `timeoutPrecommits` after any +2/3 precommits from (height,round-1)
// Enter: +2/3 precommits for nil at (height,round-1)
// Enter: +2/3 prevotes any or +2/3 precommits for block or any from (height, round)
// NOTE: cs.StartTime was already set for height.
func (cs *State) enterNewRound(height int64, round int32) {
	logger := cs.Logger.With("height", height, "round", round)

	if cs.Height != height || round < cs.Round || (cs.Round == round && cs.Step != cstypes.RoundStepNewHeight) {
		logger.Debug(
			"entering new round with invalid args",
			"current", log.NewLazySprintf("%v/%v/%v", cs.Height, cs.Round, cs.Step),
		)
		return
	}

	if now := cmttime.Now(); cs.StartTime.After(now) {
		logger.Debug("need to set a buffer and log message here for sanity", "start_time", cs.StartTime, "now", now)
	}

	prevHeight, prevRound, prevStep := cs.Height, cs.Round, cs.Step

	// increment validators if necessary
	validators := cs.Validators
	if cs.Round < round {
		validators = validators.Copy()
		validators.IncrementProposerPriority(cmtmath.SafeSubInt32(round, cs.Round))
	}

	// Setup new round
	// we don't fire newStep for this step,
	// but we fire an event, so update the round step first
	cs.updateRoundStep(round, cstypes.RoundStepNewRound)
	cs.Validators = validators
	// If round == 0, we've already reset these upon new height, and meanwhile
	// we might have received a proposal for round 0.
	propAddress := validators.GetProposer().PubKey.Address()
	if round != 0 {
		logger.Info("resetting proposal info", "proposer", propAddress)
		cs.Proposal = nil
		cs.ProposalBlock = nil
		cs.ProposalBlockParts = nil
	}

	logger.Debug("entering new round",
		"previous", log.NewLazySprintf("%v/%v/%v", prevHeight, prevRound, prevStep),
		"proposer", propAddress,
	)

	cs.Votes.SetRound(cmtmath.SafeAddInt32(round, 1)) // also track next round (round+1) to allow round-skipping
	cs.TriggeredTimeoutPrecommit = false

	if err := cs.eventBus.PublishEventNewRound(cs.NewRoundEvent()); err != nil {
		cs.Logger.Error("failed publishing new round", "err", err)
	}
	// Wait for txs to be available in the mempool
	// before we enterPropose in round 0. If the last block changed the app hash,
	// we may need an empty "proof" block, and enterPropose immediately.
	waitForTxs := cs.config.WaitForTxs() && round == 0 && !cs.needProofBlock(height)
	if waitForTxs {
		if cs.config.CreateEmptyBlocksInterval > 0 {
			cs.scheduleTimeout(cs.config.CreateEmptyBlocksInterval, height, round,
				cstypes.RoundStepNewRound)
		}
	} else {
		cs.enterPropose(height, round)
	}
}

// needProofBlock returns true on the first height (so the genesis app hash is signed right away)
// and where the last block (height-1) caused the app hash to change
func (cs *State) needProofBlock(height int64) bool {
	if height == cs.state.InitialHeight {
		return true
	}

	lastBlockMeta := cs.blockStore.LoadBlockMeta(height - 1)
	if lastBlockMeta == nil {
		// See https://github.com/cometbft/cometbft/issues/370
		cs.Logger.Info("short-circuited needProofBlock", "height", height, "InitialHeight", cs.state.InitialHeight)
		return true
	}

	return !bytes.Equal(cs.state.AppHash, lastBlockMeta.Header.AppHash)
}

// Enter (CreateEmptyBlocks): from enterNewRound(height,round)
// Enter (CreateEmptyBlocks, CreateEmptyBlocksInterval > 0 ):
//
//	after enterNewRound(height,round), after timeout of CreateEmptyBlocksInterval
//
// Enter (!CreateEmptyBlocks) : after enterNewRound(height,round), once txs are in the mempool
func (cs *State) enterPropose(height int64, round int32) {
	logger := cs.Logger.With("height", height, "round", round)

	if cs.Height != height || round < cs.Round || (cs.Round == round && cstypes.RoundStepPropose <= cs.Step) {
		logger.Debug(
			"entering propose step with invalid args",
			"current", log.NewLazySprintf("%v/%v/%v", cs.Height, cs.Round, cs.Step),
		)
		return
	}

	logger.Debug("entering propose step", "current", log.NewLazySprintf("%v/%v/%v", cs.Height, cs.Round, cs.Step))

	defer func() {
		// If we have the whole proposal + POL, then goto Prevote now.
		// else, we'll enterPrevote when the rest of the proposal is received (in AddProposalBlockPart),
		// or else after timeoutPropose
		if cs.isProposalComplete() {
			cs.enterPrevote(height, cs.Round, types.ProposalBlockPart{}, cs.state.NextValidators.GetProposer().Address)
		}
	}()

	// Nothing more to do if we're not a validator
	if cs.privValidator == nil {
		logger.Debug("node is not a validator")
		return
	}

	logger.Debug("node is a validator")

	if cs.privValidatorPubKey == nil {
		// If this node is a validator & proposer in the current round, it will
		// miss the opportunity to create a block.
		logger.Error("propose step; empty priv validator public key", "err", errPubKeyIsNotSet)
		return
	}

	address := cs.privValidatorPubKey.Address()

	// if not a validator, we're done
	if !cs.Validators.HasAddress(address) {
		logger.Debug("node is not a validator", "addr", address, "vals", cs.Validators)
		return
	}

	if cs.isProposer(address) {
		logger.Debug("propose step; our turn to propose", "proposer", address, height)
		cs.decideProposal(height, round, 0, (cs.config.TimeoutProposeDelta).Milliseconds())
	} else {
		logger.Debug("propose step; not our turn to propose", "proposer", cs.Validators.GetProposer().Address)
	}
}

func (cs *State) isProposer(address []byte) bool {
	return bytes.Equal(cs.Validators.GetProposer().Address, address)
}

func (cs *State) createPreProposal(height int64, lastTxKey []types.TxKey) {
	proposerAddr := cs.privValidatorPubKey.Address()

	t0 := time.Now()
	ret, err := cs.blockExec.CreateProposalBlock(context.TODO(), height+1, cs.state, &types.ExtendedCommit{}, proposerAddr, nil, types.NamespaceTable{}, lastTxKey, &cmtproto.Orders{}, false, nil)
	if err != nil {
		panic(err)
	}
	blockTxKeys, err := ret.ToTxKeys()
	if err != nil {
		cs.Logger.Error("unable to create block tx keys", "error", err)
		panic(err)
	}

	//cs.Logger.Info("create ", "block ns table", ret.NsTable, "tx ns table", blockTxKeys.NsTable)
	cs.metrics.ProposalCreateCount.Add(1)
	blockParts, err := blockTxKeys.MakePartSet(types.BlockPartSizeBytes)
	if err != nil {
		cs.Logger.Error("unable to create proposal block part set", "error", err)
		panic(err)
	}
	cs.Logger.Info("createPreProposal time", "use=", time.Since(t0).String(), "height=", ret.Height, "txs=", len(ret.Txs), "last tx key", len(lastTxKey))

	cs.ValidBlock = ret
	cs.ValidBlockParts = blockParts

}

func (cs *State) defaultDecideProposal(height int64, round int32, retries int32, createTimeout int64) {
	now := time.Now()
	var block *types.Block
	var blockParts *types.PartSet
	var blockTxKeys *types.BlockTxKeys

	// Decide on block
	var txs types.Txs
	var nsTable types.NamespaceTable
	var orders *cmtproto.Orders
	var dataHash cmtbytes.HexBytes
	if cs.ValidBlock != nil && cs.ValidBlock.Height == height {
		t := time.Now()
		txs = cs.ValidBlock.Txs
		orders = cs.ValidBlock.Orders
		nsTable = types.ToNsTable(cs.ValidBlock.NsTable)
		length := txs.Len()

		if txs.Len() > 0 {
			//nsTxsTable := types.ToNsTable(cs.ValidBlock.NsTable)
			//txs, nsTable = cs.blockExec.RemoveNotExistTx(txs, &nsTxsTable)
		}
		dataHash = cs.ValidBlock.DataHash
		//blockParts = cs.ValidBlockParts

		cs.Logger.Info("default decide proposal create block", "txs", len(txs), "height", height, "all", time.Since(t).String(), "length", length, "after length", txs.Len())

	}
	// Create a new proposal block from state/txs from the mempool.
	var err error
	block, err = cs.createProposalBlock(context.TODO(), txs, nsTable, orders, dataHash)
	if err != nil {
		cs.Logger.Error("unable to create proposal block", "error", err)
		return
	} else if block == nil {
		panic("Method createProposalBlock should not provide a nil block without errors")
	}
	block.Height = height
	if block.Height > cs.state.InitialHeight && block.LastCommit.BlockID.Hash == nil {

		cs.Logger.Error("unable to create proposal block,Last commit block null ", "block", block.Height, "round", block.LastCommit.Round, "block id", block.LastCommit.BlockID.String())
		if retries < 3 {
			time.Sleep(cs.config.TimeoutPropose / 3)
			since := time.Since(now).Milliseconds()
			if since <= createTimeout {
				return
			}
			go cs.decideProposal(height, round, retries+1, createTimeout-since)
		}
		return
	}

	if block.LastCommit.Round != round {
		return
	}
	if cs.ValidBlock != nil && cs.ValidBlock.Height == height {
		cs.ValidBlock = nil
		cs.ValidBlockParts = nil
	}
	cs.metrics.ProposalCreateCount.Add(1)
	if blockParts == nil {
		blockTxKeys, err = block.ToTxKeys()
		if err != nil {
			cs.Logger.Error("unable to create block tx keys", "error", err)
			return
		}

		cs.Logger.Info("create ", "block ns table", block.NsTable, "tx ns table", blockTxKeys.NsTable)
		blockParts, err = blockTxKeys.MakePartSet(types.BlockPartSizeBytes)
		if err != nil {
			cs.Logger.Error("unable to create proposal block part set", "error", err)
			return
		}

	}

	// Flush the WAL. Otherwise, we may not recompute the same proposal to sign,
	// and the privValidator will refuse to sign anything.
	//if err := cs.wal.FlushAndSync(); err != nil {
	//	cs.Logger.Error("failed flushing WAL to disk")
	//}

	// Make proposal
	propBlockID := types.BlockID{Hash: block.Hash(), PartSetHeader: blockParts.Header()}
	proposal := types.NewProposal(height, round, cs.ValidRound, propBlockID)
	vote := cs.RoundState.GetVoteMap(cs.Height-1, cs.state.LastBlockID.Hash.String())

	if vote.Votes(round).Type() == byte(cmtproto.ProposalTimeoutType) {
		proposal.Type = cmtproto.ProposalTimeoutType
	}
	p := proposal.ToProto()
	t2 := time.Now()
	cs.Logger.Info("create proposal block ", "total time", t2.Sub(now).String(), "now time", t2.String())
	if time.Since(now).Milliseconds() >= createTimeout {
		cs.Logger.Info("create proposal timeout", "height", height, "round", round, "create time", time.Since(now).Milliseconds(), "time out", createTimeout)
		return
	}
	if err := cs.privValidator.SignProposal(cs.state.ChainID, p); err == nil {
		proposal.Signature = p.Signature
		proposal.Timestamp = p.Timestamp
		cs.Logger.Info("Sign proposal send message", "sign used", time.Since(t2).String(), "now time", time.Now().String())
		// send proposal and block parts on internal msg queue
		cs.sendInternalProposalMessage(msgInfo{&ProposalMessage{proposal, blockParts.GetPart(0)}, ""})

		for i := 1; i < int(blockParts.Total()); i++ {
			part := blockParts.GetPart(i)
			cs.sendInternalProposalMessage(msgInfo{&BlockPartMessage{cs.Height, round, part}, ""})
		}

		cs.Logger.Debug("signed proposal", "height", height, "round", round, "proposal", proposal)
	} else if !cs.replayMode {
		cs.Logger.Error("propose step; failed signing proposal", "height", height, "round", round, "err", err)
	}
}

// Returns true if the proposal block is complete &&
// (if POLRound was proposed, we have +2/3 prevotes from there).
func (cs *State) isProposalComplete() bool {
	if cs.Proposal == nil || cs.ProposalBlock == nil {
		return false
	}
	// we have the proposal. if there's a POLRound,
	// make sure we have the prevotes from it too
	if cs.Proposal.POLRound < 0 {
		return true
	}
	// if this is false the proposer is lying or we haven't received the POL yet
	return cs.Votes.Prevotes(cs.Proposal.POLRound).HasTwoThirdsMajority()
}

// Create the next block to propose and return it. Returns nil block upon error.
//
// We really only need to return the parts, but the block is returned for
// convenience so we can log the proposal block.
//
// NOTE: keep it side-effect free for clarity.
// CONTRACT: cs.privValidator is not nil.
func (cs *State) createProposalBlock(ctx context.Context, txs types.Txs, nsTable types.NamespaceTable, orders *cmtproto.Orders, dataHash cmtbytes.HexBytes) (*types.Block, error) {
	if cs.privValidator == nil {
		return nil, errors.New("entered createProposalBlock with privValidator being nil")
	}

	// TODO(sergio): wouldn't it be easier if CreateProposalBlock accepted cs.LastCommit directly?
	var lastExtCommit *types.ExtendedCommit
	switch {
	case cs.Height == cs.state.InitialHeight:
		// We're creating a proposal for the first block.
		// The commit is empty, but not nil.
		lastExtCommit = &types.ExtendedCommit{}
	case cs.Height > cs.state.InitialHeight:
		vote := cs.RoundState.GetVoteMap(cs.Height-1, cs.state.LastBlockID.Hash.String())
		if vote.Height() == 0 {
			sprintf := fmt.Sprintf("propose step;The current block does not have any vote. Height: %v Last blockId: %v", cs.Height-1, cs.state.LastBlockID.Hash.String())
			return nil, errors.New(sprintf)
		}
		lastExtCommit = vote.Votes(vote.Round()).MakeExtendedHightQC(cs.state.ConsensusParams.ABCI, cs.state.LastValidators)

	case cs.LastCommit.HasTwoThirdsMajority():
		// Make the commit from LastCommit
		lastExtCommit = cs.LastCommit.MakeExtendedCommit(cs.state.ConsensusParams.ABCI)

	default: // This shouldn't happen.
		return nil, errors.New("propose step; cannot propose anything without commit for the previous block")
	}

	if cs.privValidatorPubKey == nil {
		// If this node is a validator & proposer in the current round, it will
		// miss the opportunity to create a block.
		return nil, fmt.Errorf("propose step; empty priv validator public key, error: %w", errPubKeyIsNotSet)
	}

	proposerAddr := cs.privValidatorPubKey.Address()
	ret, err := cs.blockExec.CreateProposalBlock(ctx, cs.Height, cs.state, lastExtCommit, proposerAddr, txs, nsTable, []types.TxKey{}, orders, true, dataHash)
	if err != nil {
		panic(err)
	}
	return ret, nil
}

// Enter: `timeoutPropose` after entering Propose.
// Enter: proposal block and POL is ready.
// Prevote for LockedBlock if we're locked, or ProposalBlock if valid.
// Otherwise vote nil.
func (cs *State) enterPrevote(height int64, round int32, proposalBlockPart types.ProposalBlockPart, leaderAddress types.Address) {
	logger := cs.Logger.With("height", height, "round", round)

	if round < cs.Round || (cs.Round == round && cstypes.RoundStepPrevote <= cs.Step) {
		logger.Debug(
			"entering prevote step with invalid args",
			"current", log.NewLazySprintf("%v/%v/%v", cs.Height, cs.Round, cs.Step),
		)
		return
	}

	//defer func() {
	//	// Done enterPrevote:
	//	cs.updateRoundStep(round, cstypes.RoundStepPrevote)
	//	cs.newStep()
	//}()

	logger.Debug("entering prevote step", "current", log.NewLazySprintf("%v/%v/%v", cs.Height, cs.Round, cs.Step))

	// Sign and broadcast vote as necessary
	cs.doPrevote(height, round, proposalBlockPart, leaderAddress)

	// Once `addVote` hits any +2/3 prevotes, we will go to PrevoteWait
	// (so we have more time to try and collect +2/3 prevotes for a single block)
}

func (cs *State) defaultDoPrevote(height int64, round int32, proposalBlockPart types.ProposalBlockPart, leaderAddress types.Address) {
	logger := cs.Logger.With("height", height, "round", round)

	// If a block is locked, prevote that.
	if cs.LockedBlock != nil {
		logger.Debug("prevote step; already locked on a block; prevoting locked block")
		cs.signAddVote(cmtproto.PrevoteType, cs.LockedBlock.Hash(), cs.LockedBlockParts.Header(), nil, round, height, leaderAddress)
		return
	}
	if proposalBlockPart.Proposal == nil {
		proposalBlockPart = cs.RoundState.GetProposalBlockPart(height, cs.Round)
	}

	// If ProposalBlock is nil, prevote nil.
	if proposalBlockPart.ProposalBlock == nil {
		logger.Debug("prevote step: ProposalBlock is nil")
		cs.signAddVote(cmtproto.PrevoteType, nil, types.PartSetHeader{}, nil, cs.Round, height, leaderAddress)
		return
	}
	now := time.Now()

	// Validate proposal block, from consensus' perspective
	err := cs.blockExec.ValidateBlock(cs.state, proposalBlockPart.ProposalBlock)
	if err != nil {
		// ProposalBlock is invalid, prevote nil.
		logger.Error("prevote step: consensus deems this block invalid; prevoting nil",
			"err", err)
		//cs.signAddVote(cmtproto.PrevoteType, nil, types.PartSetHeader{}, nil)
		return
	}

	// Prevote cs.ProposalBlock
	// NOTE: the proposal signature is validated when it is received,
	// and the proposal block parts are validated as they are received (against the merkle hash in the proposal)
	logger.Info("prevote step: ProposalBlock is valid", "height", proposalBlockPart.ProposalBlock.Height, "now time", time.Now().String(), "validator time", time.Since(now).String())
	voteType := cmtproto.PrevoteType

	cs.signAddVote(voteType, proposalBlockPart.ProposalBlock.Hash(), proposalBlockPart.ProposalBlockParts.Header(), nil, round, height, leaderAddress)
}

// Enter: any +2/3 prevotes at next round.
func (cs *State) enterPrevoteWait(height int64, round int32) {
	logger := cs.Logger.With("height", height, "round", round)

	if round < cs.Round || (cs.Round == round) {
		logger.Debug(
			"entering prevote wait step with invalid args",
			"current", log.NewLazySprintf("%v/%v/%v", cs.Height, cs.Round, cs.Step),
		)
		return
	}
	voteHeight := cs.RoundState.GetVoteMap(height, cs.state.LastBlockID.Hash.String())
	if !voteHeight.Timeouts(round).HasTwoThirdsAny() {
		return
	}
	if cs.Height == height && cs.state.Validators.Proposer.Address.String() == cs.privValidatorPubKey.Address().String() {
		//blockHeight := height
		cs.Round = cs.Round + 1
		cs.newStep()
		logger.Info("enter prevote other node timeout", "next validator", cs.state.NextValidators.Proposer.Address.String())
		cs.decideProposal(height+1, round+1, 0, (cs.config.TimeoutProposeDelta).Milliseconds())
	}

	vls := cs.state.Validators.CopyIncrementProposerPriority(round)

	if cs.Height == height+1 && vls.GetProposer().Address.String() == cs.privValidatorPubKey.Address().String() {
		//blockHeight := height
		logger.Info("enter prevote other node timeout", "next validator", vls.GetProposer().Address.String())
		cs.Round = cs.Round + 1
		cs.newStep()
		cs.decideProposal(height+1, round, 0, (cs.config.TimeoutProposeDelta).Milliseconds())
	}

}

// If we have the block AND +2/3 commits for it, finalize.
func (cs *State) tryFinalizeCommit(height int64) {
	logger := cs.Logger.With("height", height)

	if cs.Height != height {
		panic(fmt.Sprintf("tryFinalizeCommit() cs.Height: %v vs height: %v", cs.Height, height))
	}

	blockID, ok := cs.Votes.Precommits(cs.CommitRound).TwoThirdsMajority()
	if !ok || len(blockID.Hash) == 0 {
		logger.Error("failed attempt to finalize commit; there was no +2/3 majority or +2/3 was for nil")
		return
	}

	if !cs.ProposalBlock.HashesTo(blockID.Hash) {
		// TODO: this happens every time if we're not a validator (ugly logs)
		// TODO: ^^ wait, why does it matter that we're a validator?
		logger.Debug(
			"failed attempt to finalize commit; we do not have the commit block",
			"proposal_block", log.NewLazyBlockHash(cs.ProposalBlock),
			"commit_block", blockID.Hash,
		)
		return
	}

	cs.finalizeCommit(height)
}

// Increment height and goto cstypes.RoundStepNewHeight
func (cs *State) finalizeCommit(height int64) {
	logger := cs.Logger.With("height", height)

	if cs.Height != height || cs.Step != cstypes.RoundStepCommit {
		logger.Debug(
			"entering finalize commit step",
			"current", log.NewLazySprintf("%v/%v/%v", cs.Height, cs.Round, cs.Step),
		)
		return
	}

	cs.calculatePrevoteMessageDelayMetrics()

	blockID, ok := cs.Votes.Precommits(cs.CommitRound).TwoThirdsMajority()
	block, blockParts := cs.ProposalBlock, cs.ProposalBlockParts

	if !ok {
		panic("cannot finalize commit; commit does not have 2/3 majority")
	}
	if !blockParts.HasHeader(blockID.PartSetHeader) {
		panic("expected ProposalBlockParts header to be commit header")
	}
	if !block.HashesTo(blockID.Hash) {
		panic("cannot finalize commit; proposal block does not hash to commit hash")
	}

	if err := cs.blockExec.ValidateBlock(cs.state, block); err != nil {
		panic(fmt.Errorf("+2/3 committed an invalid block: %w", err))
	}

	logger.Info(
		"finalizing commit of block",
		"hash", log.NewLazyBlockHash(block),
		"root", block.AppHash,
		"num_txs", len(block.Txs),
	)
	logger.Debug("committed block", "block", log.NewLazySprintf("%v", block))

	fail.Fail() // XXX

	// Save to blockStore.
	if cs.blockStore.Height() < block.Height {
		// NOTE: the seenCommit is local justification to commit this block,
		// but may differ from the LastCommit included in the next block
		seenExtendedCommit := cs.Votes.Precommits(cs.CommitRound).MakeExtendedCommit(cs.state.ConsensusParams.ABCI)
		if cs.state.ConsensusParams.ABCI.VoteExtensionsEnabled(block.Height) {
			cs.blockStore.SaveBlockWithExtendedCommit(block, blockParts, seenExtendedCommit)
		} else {
			cs.blockStore.SaveBlock(block, blockParts, seenExtendedCommit.ToCommit())
		}
	} else {
		// Happens during replay if we already saved the block but didn't commit
		logger.Debug("calling finalizeCommit on already stored block", "height", block.Height)
	}

	fail.Fail() // XXX

	// Write EndHeightMessage{} for this height, implying that the blockstore
	// has saved the block.
	//
	// If we crash before writing this EndHeightMessage{}, we will recover by
	// running ApplyBlock during the ABCI handshake when we restart.  If we
	// didn't save the block to the blockstore before writing
	// EndHeightMessage{}, we'd have to change WAL replay -- currently it
	// complains about replaying for heights where an #ENDHEIGHT entry already
	// exists.
	//
	// Either way, the State should not be resumed until we
	// successfully call ApplyBlock (ie. later here, or in Handshake after
	// restart).
	endMsg := EndHeightMessage{height}
	if err := cs.wal.WriteSync(endMsg); err != nil { // NOTE: fsync
		panic(fmt.Sprintf(
			"failed to write %v msg to consensus WAL due to %v; check your file system and restart the node",
			endMsg, err,
		))
	}

	fail.Fail() // XXX

	// Create a copy of the state for staging and an event cache for txs.
	stateCopy := cs.state.Copy()

	proposalBlockPart := cs.RoundState.GetProposalBlockPart(height, cs.Round)

	// Execute and commit the block, update and save the state, and update the mempool.
	// NOTE The block.AppHash wont reflect these txs until the next block.
	stateCopy, err := cs.blockExec.ApplyBlock(
		stateCopy,
		types.BlockID{
			Hash:          block.Hash(),
			PartSetHeader: blockParts.Header(),
		},
		block,
		proposalBlockPart.BlockTxKeys,
	)
	if err != nil {
		panic(fmt.Sprintf("failed to apply block; error %v", err))
	}

	fail.Fail() // XXX

	// must be called before we update state
	cs.recordMetrics(height, block)

	// NewHeightStep!
	cs.updateToState(stateCopy)

	fail.Fail() // XXX

	// Private validator might have changed it's key pair => refetch pubkey.
	if err := cs.updatePrivValidatorPubKey(); err != nil {
		logger.Error("failed to get private validator pubkey", "err", err)
	}

	// cs.StartTime is already set.
	// Schedule Round0 to start soon.
	cs.scheduleRound0(&cs.RoundState)

	// By here,
	// * cs.Height has been increment to height+1
	// * cs.Step is now cstypes.RoundStepNewHeight
	// * cs.StartTime is set to when we will start round0.
}

func (cs *State) recordMetrics(height int64, block *types.Block) {
	cs.metrics.Validators.Set(float64(cs.Validators.Size()))
	cs.metrics.ValidatorsPower.Set(float64(cs.Validators.TotalVotingPower()))

	var (
		missingValidators      int
		missingValidatorsPower int64
	)
	// height=0 -> MissingValidators and MissingValidatorsPower are both 0.
	// Remember that the first LastCommit is intentionally empty, so it's not
	// fair to increment missing validators number.
	if height > cs.state.InitialHeight {
		// Sanity check that commit size matches validator set size - only applies
		// after first block.
		var (
			commitSize = block.LastCommit.Size()
			valSetLen  = len(cs.LastValidators.Validators)
			address    types.Address
		)
		if commitSize != valSetLen {
			panic(fmt.Sprintf("commit size (%d) doesn't match valset length (%d) at height %d\n\n%v\n\n%v",
				commitSize, valSetLen, block.Height, block.LastCommit.Signatures, cs.LastValidators.Validators))
		}

		if cs.privValidator != nil {
			if cs.privValidatorPubKey == nil {
				// Metrics won't be updated, but it's not critical.
				cs.Logger.Error(fmt.Sprintf("recordMetrics: %v", errPubKeyIsNotSet))
			} else {
				address = cs.privValidatorPubKey.Address()
			}
		}

		for i, val := range cs.LastValidators.Validators {
			commitSig := block.LastCommit.Signatures[i]
			if commitSig.BlockIDFlag == types.BlockIDFlagAbsent {
				missingValidators++
				missingValidatorsPower += val.VotingPower
			}

			if bytes.Equal(val.Address, address) {
				label := []string{
					"validator_address", val.Address.String(),
				}
				cs.metrics.ValidatorPower.With(label...).Set(float64(val.VotingPower))
				if commitSig.BlockIDFlag == types.BlockIDFlagCommit {
					cs.metrics.ValidatorLastSignedHeight.With(label...).Set(float64(height))
				} else {
					cs.metrics.ValidatorMissedBlocks.With(label...).Add(float64(1))
				}
			}

		}
	}
	cs.metrics.MissingValidators.Set(float64(missingValidators))
	cs.metrics.MissingValidatorsPower.Set(float64(missingValidatorsPower))

	// NOTE: byzantine validators power and count is only for consensus evidence i.e. duplicate vote
	var (
		byzantineValidatorsPower = int64(0)
		byzantineValidatorsCount = int64(0)
	)
	for _, ev := range block.Evidence.Evidence {
		if dve, ok := ev.(*types.DuplicateVoteEvidence); ok {
			if _, val := cs.Validators.GetByAddress(dve.VoteA.ValidatorAddress); val != nil {
				byzantineValidatorsCount++
				byzantineValidatorsPower += val.VotingPower
			}
		}
	}
	cs.metrics.ByzantineValidators.Set(float64(byzantineValidatorsCount))
	cs.metrics.ByzantineValidatorsPower.Set(float64(byzantineValidatorsPower))

	if height > 1 {
		lastBlockMeta := cs.blockStore.LoadBlockMeta(height - 1)
		if lastBlockMeta != nil {
			cs.metrics.BlockIntervalSeconds.Observe(
				block.Time.Sub(lastBlockMeta.Header.Time).Seconds(),
			)
		}
	}

	cs.metrics.NumTxs.Set(float64(len(block.Data.Txs)))
	cs.metrics.TotalTxs.Add(float64(len(block.Data.Txs)))
	cs.metrics.BlockSizeBytes.Set(float64(block.Size()))
	cs.metrics.ChainSizeBytes.Add(float64(block.Size()))
	cs.metrics.CommittedHeight.Set(float64(block.Height))
}

func (cs *State) verifyProposalSignature(proposalMsg *ProposalMessage, peerID p2p.ID) error {
	proposal := proposalMsg.Proposal
	p := proposal.ToProto()
	if cs.Height == proposal.Height {

		if cs.ValidRound >= 0 && proposal.POLRound != cs.ValidRound {
			// The execution status of the previous block is different from that of the current node

			totalRound := proposal.POLRound + proposal.Round + 2
			if cs.state.PreValidators == nil {
				return ErrInvalidProposalSignature
			}
			vls := cs.state.PreValidators.CopyIncrementProposerPriority(totalRound)

			pubKey := vls.GetProposer().PubKey
			if !pubKey.VerifySignature(
				types.ProposalSignBytes(cs.state.ChainID, p), proposal.Signature,
			) {
				cs.Logger.Error("received proposal,check sign error", " pre proposal", proposal, " pre proposer addr", pubKey.Address(), "proposal.POLRound", proposal.POLRound, "proposal.Round", proposal.Round, "Pre leader", cs.state.PreValidators.Proposer.Address.String(), "valid round", cs.ValidRound)
				return ErrInvalidProposalSignature
			}
			if pubKey.Address().String() == cs.privValidatorPubKey.Address().String() {
				cs.Logger.Error("received last not round proposal", " pre proposal", proposal, "proposal.POLRound", proposal.POLRound, "proposal.Round", proposal.Round)
				return ErrInvalidProposalSignature
			}

			proposalBlockPart := cs.RoundState.GetProposalBlockPart(proposal.Height-1, proposal.POLRound)
			cs.Validators = cs.state.PreValidators.CopyIncrementProposerPriority(1)
			cs.state.Validators = cs.state.PreValidators.CopyIncrementProposerPriority(1)

			cs.state.NextValidators = cs.state.PreValidators.CopyIncrementProposerPriority(2)

			if proposalBlockPart.Proposal == nil || proposalBlockPart.ProposalBlock == nil {
				cs.Logger.Info(" proposal is null ", "height", proposal.Height-1, "round", proposal.POLRound)
				cs.Height = proposal.Height - 1
				cs.Round = proposal.POLRound
				cs.ValidRound = -1
				cs.newStep()
				//cs.Height = proposal.Height
				return ErrInvalidProposalSignature
			}
			cs.handleCompleteProposal(proposal.Height-1, proposal.POLRound)
			cs.Validators = vls
			cs.state.Validators = vls
			validatorUpdates := []*types.Validator{}
			for _, nextVal := range cs.state.NextValidators.Validators {
				index, _ := cs.state.Validators.GetByAddress(nextVal.Address)
				if index == -1 {
					validatorUpdates = append(validatorUpdates, nextVal)
				}
			}

			cs.state.NextValidators = vls.CopyIncrementProposerPriority(1)
			if len(validatorUpdates) > 0 {
				err := cs.state.NextValidators.UpdateWithChangeSet(validatorUpdates)
				if err != nil {
					return fmt.Errorf("changing validator set: %w", err)
				}
			}

			cs.Logger.Info("verify proposal sign pol round ", "height", proposal.Height, "round", proposal.Round, "pol round", proposal.POLRound, "cs leader", cs.Validators.GetProposer().Address.String(), "Pre leader", cs.state.PreValidators.Proposer.Address.String())
			return nil
		} else {
			// Verify signature
			vls := cs.state.Validators
			if proposal.Round > 0 {
				vls = cs.state.Validators.CopyIncrementProposerPriority(proposal.Round)
			}

			pubKey := vls.GetProposer().PubKey
			if !pubKey.VerifySignature(
				types.ProposalSignBytes(cs.state.ChainID, p), proposal.Signature,
			) {
				cs.Logger.Error("received  proposal,check sign error", "proposal", proposal, "leader addr", pubKey.Address())
				return ErrInvalidProposalSignature
			}
			if proposal.Round > 0 {
				cs.Round = proposal.Round
				cs.Validators = vls
				cs.state.Validators = vls
				var validatorUpdates []*types.Validator
				for _, nextVal := range cs.state.NextValidators.Validators {
					index, _ := cs.state.Validators.GetByAddress(nextVal.Address)
					if index == -1 {
						validatorUpdates = append(validatorUpdates, nextVal)
					}
				}

				cs.state.NextValidators = vls.CopyIncrementProposerPriority(1)
				if len(validatorUpdates) > 0 {
					err := cs.state.NextValidators.UpdateWithChangeSet(validatorUpdates)
					if err != nil {
						return fmt.Errorf("changing validator set: %w", err)
					}
				}
				cs.newStep()
			}
			cs.Logger.Info("verify proposal sign ", "height", proposal.Height, "round", proposal.Round, "cs leader", cs.Validators.GetProposer().Address.String(), "next val", cs.state.NextValidators.GetProposer().Address.String())

			return nil
		}
	} else if cs.Height > proposal.Height {
		// Verify signature
		if cs.ValidRound >= proposal.Round {
			cs.Logger.Info("received less block", "proposal round", proposal.Round, "round", cs.ValidRound)
			return ErrInvalidProposalRound
		}
		if peerID == "" {
			cs.Logger.Info("received self block", "proposal round", proposal.Round, "round", cs.ValidRound)
			return ErrInvalidProposalRound
		}

		vls := cs.state.LastValidators.CopyIncrementProposerPriority(proposal.Round - cs.ValidRound)
		if proposal.Round == cs.ValidRound+1 {
			vls = cs.state.Validators
		}
		pubKey := vls.GetProposer().PubKey
		if !pubKey.VerifySignature(
			types.ProposalSignBytes(cs.state.ChainID, p), proposal.Signature,
		) {
			cs.Logger.Error("received different block proposal ,check sign error", " next proposal", proposal, " next proposer addr", pubKey.Address(), "proposal.Round ", proposal.Round, "valid round", cs.ValidRound)
			return ErrInvalidProposalSignature
		}

		if proposal.Round > 0 {
			cs.Validators = vls
			cs.state.Validators = vls
			var validatorUpdates []*types.Validator
			for _, nextVal := range cs.state.NextValidators.Validators {
				index, _ := cs.state.Validators.GetByAddress(nextVal.Address)
				if index == -1 {
					validatorUpdates = append(validatorUpdates, nextVal)
				}
			}

			cs.state.NextValidators = vls.CopyIncrementProposerPriority(1)
			if len(validatorUpdates) > 0 {
				err := cs.state.NextValidators.UpdateWithChangeSet(validatorUpdates)
				if err != nil {
					return fmt.Errorf("changing validator set: %w", err)
				}
			}
			if cs.state.PreValidators != nil && len(cs.state.PreValidators.Validators) > 0 {
				cs.state.LastValidators = cs.state.PreValidators.Copy()
			}
			cs.Round = proposal.Round
			cs.newStep()
		}
		cs.Logger.Info("update  validator ", "leader address", cs.state.Validators.Proposer.Address.String(), "height", cs.Height, "next leader address", cs.state.NextValidators.Proposer.Address.String())
		return nil
	}
	return ErrInvalidProposalSignature

}

//-----------------------------------------------------------------------------

func (cs *State) defaultSetProposal(proposalMsg *ProposalMessage, peerID p2p.ID) error {

	proposal := proposalMsg.Proposal
	cs.Logger.Info("received proposal", "proposal", proposal, "proposer", cs.Validators.GetProposer().PubKey.Address(), "cs height", cs.Height, "now time", cmttime.Now().String())

	if cs.Height > proposal.Height {
		proposalBlockPart := cs.RoundState.GetProposalBlockPart(proposal.Height, proposal.Round)
		if proposalBlockPart.Proposal != nil {
			cs.Logger.Info("received less block", "block execute.")
			return nil
		}
	}
	p := proposal.ToProto()
	if cs.Height < proposal.Height {
		return nil
	}
	err := cs.verifyProposalSignature(proposalMsg, peerID)
	if err != nil {
		return err
	}

	// Validate the proposed block size, derived from its PartSetHeader
	maxBytes := cs.state.ConsensusParams.Block.MaxBytes
	if maxBytes == -1 {
		maxBytes = int64(types.MaxBlockSizeBytes)
	}
	if int64(proposal.BlockID.PartSetHeader.Total) > (maxBytes-1)/int64(types.BlockPartSizeBytes)+1 {
		return ErrProposalTooManyParts
	}

	proposal.Signature = p.Signature
	//cs.Proposal = proposal
	proposalBlockPart := cs.RoundState.GetProposalBlockPart(proposal.Height, proposal.Round)

	proposalBlockPart.Proposal = proposal
	// We don't update cs.ProposalBlockParts if it is already set.
	// This happens if we're already in cstypes.RoundStepCommit or if there is a valid block in the current round.
	// TODO: We can check if Proposal is for a different block as this is a sign of misbehavior!
	if proposalBlockPart.ProposalBlockParts == nil {
		proposalBlockPart.ProposalBlockParts = types.NewPartSetFromHeader(proposal.BlockID.PartSetHeader)
	}
	cs.RoundState.SetProposalBlockPart(proposal.Height, proposal.Round, proposalBlockPart)
	cs.Proposal = proposal
	cs.ProposalBlockParts = nil
	cs.ProposalBlockTxsParts = nil

	partMessage := BlockPartMessage{
		proposal.Height, proposal.Round, proposalMsg.BlockPart,
	}

	_, err = cs.addProposalBlockPart(&partMessage, peerID)
	if err != nil {
		cs.Logger.Error(
			"received block part from wrong round",
			"height", cs.Height,
			"cs_round", cs.Round,
			"proposal_round", proposal.Round,
		)
		err = nil
	}

	return nil
}

// NOTE: block is not necessarily valid.
// Asynchronously triggers either enterPrevote (before we timeout of propose) or tryFinalizeCommit,
// once we have the full block.
func (cs *State) addProposalBlockPart(msg *BlockPartMessage, peerID p2p.ID) (added bool, err error) {
	height, round, part := msg.Height, msg.Round, msg.Part
	cs.Logger.Debug("received block part from height", "height", height, "round", round)

	if cs.ValidRound > msg.Round && cs.Height-1 > height {
		cs.Logger.Error(
			"received a block part when round is less",
			"height", height,
			"round", round,
			"index", part.Index,
			"validRound", cs.ValidRound,
			"cs height", cs.Height,
			"cs round", cs.Round,
			"peer", peerID,
		)
		return false, nil

	}
	proposalBlockPart := cs.RoundState.GetProposalBlockPart(msg.Height, msg.Round)

	// We're not expecting a block part.
	if proposalBlockPart.ProposalBlockParts == nil {
		cs.metrics.BlockGossipPartsReceived.With("matches_current", "false").Add(1)
		// NOTE: this can happen when we've gone to a higher round and
		// then receive parts from the previous round - not necessarily a bad peer.
		cs.Logger.Error(
			"received a block part when we are not expecting any",
			"height", height,
			"round", round,
			"index", part.Index,
			"peer", peerID,
		)
		return false, nil
	}

	added, err = proposalBlockPart.ProposalBlockParts.AddPart(part)
	if err != nil {
		cs.Logger.Error(
			"received a block part add part error",
			"height", height,
			"round", round,
			"index", part.Index,
			"peer", peerID,
			"err", err,
		)
		if errors.Is(err, types.ErrPartSetInvalidProof) || errors.Is(err, types.ErrPartSetUnexpectedIndex) {
			cs.metrics.BlockGossipPartsReceived.With("matches_current", "false").Add(1)
		}
		return added, err
	}

	cs.metrics.BlockGossipPartsReceived.With("matches_current", "true").Add(1)
	if !added {
		// NOTE: we are disregarding possible duplicates above where heights dont match or we're not expecting block parts yet
		// but between the matches_current = true and false, we have all the info.
		cs.metrics.DuplicateBlockPart.Add(1)
		cs.Logger.Error(
			"received a block part add part not error,but added is false",
			"height", height,
			"round", round,
			"index", part.Index,
			"peer", peerID,
		)
	}

	maxBytes := cs.state.ConsensusParams.Block.MaxBytes
	if maxBytes == -1 {
		maxBytes = int64(types.MaxBlockSizeBytes)
	}
	cs.RoundState.SetProposalBlockPart(msg.Height, msg.Round, proposalBlockPart)
	cs.Proposal = proposalBlockPart.Proposal
	cs.ProposalBlock = proposalBlockPart.ProposalBlock
	cs.ProposalBlockParts = proposalBlockPart.ProposalBlockParts
	cs.ProposalBlockTxsParts = proposalBlockPart.ProposalBlockTxsParts
	if proposalBlockPart.ProposalBlockParts.ByteSize() > maxBytes {
		return added, fmt.Errorf("total size of proposal block parts exceeds maximum block bytes (%d > %d)",
			proposalBlockPart.ProposalBlockParts.ByteSize(), maxBytes,
		)
	}
	if proposalBlockPart.ProposalBlock != nil {
		cs.Logger.Info("addProposalBlockPart=========3333", "height", proposalBlockPart.ProposalBlock.Height, "hash", proposalBlockPart.ProposalBlock.Hash(), "txs", len(proposalBlockPart.ProposalBlock.Txs), "nsTable", proposalBlockPart.ProposalBlock.NsTable)
	}

	if proposalBlockPart.ProposalBlockParts.IsComplete() {
		bz, err := io.ReadAll(proposalBlockPart.ProposalBlockParts.GetReader())
		if err != nil {
			return added, err
		}

		pbb := new(cmtproto.BlockTxKeys)
		err = proto.Unmarshal(bz, pbb)
		if err != nil {
			return added, err
		}

		blockTxKeys, err := types.BlockTxKeysFromProto(pbb)
		cs.Logger.Info("block tx keys", "ns table", blockTxKeys.NsTable, "height", blockTxKeys.Height, "now time", time.Now().String())
		if err != nil {
			return added, err
		}
		var lastBlockTxs types.Txs
		var nsTable []*cmtproto.NamespaceTableEntries
		var reCheckTxs []mempool.Txs
		cs.Logger.Info("add part to block", "last block height", cs.state.LastBlockHeight, "height", height, "block id", proposalBlockPart.Proposal.BlockID.String(), "last block id", cs.state.LastBlockID.String(), "now time", time.Now().String())
		if height < cs.state.LastBlockHeight {
			return added, nil
		}
		if height == cs.state.LastBlockHeight {
			loadBlock := cs.blockStore.LoadBlock(height)
			lastBlockTxs = loadBlock.Txs
			nsTable = loadBlock.NsTable
			cs.Logger.Info("addProposalBlockPart=========loadBlock->4444", "height", height, "hash", loadBlock.Hash(), "txs", len(loadBlock.Txs), "nsTable", loadBlock.NsTable)

		}
		sendTime := 0
		if proposalBlockPart.Proposal.BlockID.String() == cs.state.LastBlockID.String() {
			return added, nil
		}
		for {
			t1 := time.Now()
			txsCopy := make(types.Txs, len(lastBlockTxs))
			copy(txsCopy, lastBlockTxs)
			t2 := time.Now()

			nsKeysTable := types.ToNsTable(blockTxKeys.NsTable)
			txs, oldCheckTxs, notFindTx := cs.blockExec.GetTxsForKeys(blockTxKeys.TxKeys, txsCopy, cs.PeerTxList, &nsKeysTable)
			for i, oldTx := range oldCheckTxs {
				if len(oldTx) > 0 {
					namespaceId := cs.findTxNamespaceId(int32(i), nsTable)
					reCheckTxs = append(reCheckTxs, mempool.Txs{[][]byte{oldTx}, namespaceId})
				}
			}
			t3 := time.Now()

			cs.state.LastBlockTxs = reCheckTxs

			if txs.Len() == len(blockTxKeys.TxKeys) {
				data := types.Data{
					Txs: txs,
				}
				proposalBlockPart.ProposalBlock = blockTxKeys.ToBlock(data)
				//blockParts, err := proposalBlockPart.ProposalBlock.MakePartSet(types.BlockPartSizeBytes)
				t4 := time.Now()

				if err != nil {
					cs.Logger.Error("unable to create proposal block tx part set", "error", err)
					return false, err
				}
				//proposalBlockPart.ProposalBlockTxsParts = blockParts
				if len(proposalBlockPart.ProposalBlock.NsTable) > 1 {
					cs.Logger.Info("received complete proposal block", "height", proposalBlockPart.ProposalBlock.Height, "hash", proposalBlockPart.ProposalBlock.Hash(), "ns table", proposalBlockPart.ProposalBlock.NsTable, "last block id", proposalBlockPart.ProposalBlock.LastBlockID.String())

				}
				proposalBlockPart.BlockTxKeys = blockTxKeys
				// NOTE: it's possible to receive complete proposal blocks for future rounds without having the proposal
				cs.Logger.Info("received complete proposal block", "height", proposalBlockPart.ProposalBlock.Height, "hash", proposalBlockPart.ProposalBlock.Hash(), "last block id", proposalBlockPart.ProposalBlock.LastBlockID.String())
				cs.RoundState.SetProposalBlockPart(msg.Height, msg.Round, proposalBlockPart)
				cs.Proposal = proposalBlockPart.Proposal
				cs.ProposalBlock = proposalBlockPart.ProposalBlock
				cs.ProposalBlockParts = proposalBlockPart.ProposalBlockParts
				cs.ProposalBlockTxsParts = proposalBlockPart.ProposalBlockTxsParts

				if err := cs.eventBus.PublishEventCompleteProposal(cs.CompleteProposalEvent()); err != nil {
					cs.Logger.Error("failed publishing event complete proposal", "err", err)
				}
				t5 := time.Now()
				cs.Logger.Info("block get txs", "copy txs time", t2.Sub(t1).String(), "get tx by key time", t3.Sub(t2).String(), "make part ", t4.Sub(t3).String(), "set proposal ", t5.Sub(t4).String())
				break
			}
			cs.Logger.Info("received complete proposal block,but block tx not find", "height", proposalBlockPart.Proposal.Height, "find tx ", txs.Len(), "total length ", len(blockTxKeys.TxKeys), "notFindTx", len(notFindTx), "cs.PeerTxList", cs.PeerTxList.Len())
			if sendTime == 0 || sendTime%5 == 0 {
				for _, notFindKey := range notFindTx {
					if err := cs.eventBus.PublishEventRequestTx(notFindKey.ToProto().TxKey); err != nil {
						cs.Logger.Error("failed publishing event request tx", "err", err)
						return added, err
					}
					cs.evsw.FireEvent(types.EventRequestTx, notFindKey.ToProto().TxKey)
				}

			}
			sendTime += 1
			if sendTime == 20 {
				for _, notFindKey := range notFindTx {
					cs.Logger.Info("send time 20,not fine key", "key", hex.EncodeToString(notFindKey.ToProto().TxKey))
				}
			}
			duration := time.Duration(sendTime)
			time.Sleep(cs.config.TransactionNotExistSleepTime * duration)
		}
		if cs.ValidRound < 0 {
			cs.Height = cs.Height + 1
		}

		cs.PeerTxList = types.Txs{}
		cs.handleCompleteProposal(msg.Height, msg.Round)

	}
	return added, nil
}

func (cs *State) findTxNamespaceId(txIndex int32, nsTable []*cmtproto.NamespaceTableEntries) uint64 {
	startIndex := int32(0)
	for _, table := range nsTable {
		if txIndex >= startIndex && txIndex < table.Offset {
			return table.Namespace
		}
		startIndex = table.Offset
	}
	return 0
}

func (cs *State) handleCompleteProposal(blockHeight int64, round int32) {

	proposalBlockPart := cs.RoundState.GetProposalBlockPart(blockHeight, round)
	// Save to blockStore.
	if cs.blockStore.Height() <= blockHeight {
		block, _ := proposalBlockPart.ProposalBlock, proposalBlockPart.ProposalBlockParts

		cs.Logger.Info("execute block", "height", blockHeight, "round", round, "cs block id", cs.state.LastBlockID.String(), "block last id", block.LastBlockID.String(), "proposal block id", proposalBlockPart.Proposal.BlockID.String(), "now time", cmttime.Now().String())
		if cs.state.LastBlockID.String() == proposalBlockPart.Proposal.BlockID.String() {
			cs.Logger.Info("The block has been executed", "height", proposalBlockPart.Proposal.Height)
			return
		}

		// Create a copy of the state for staging and an event cache for txs.
		stateCopy := cs.state.Copy()
		// Execute and commit the block, update and save the state, and update the mempool.
		// NOTE The block.AppHash wont reflect these txs until the next block.
		lastBlockHeight := cs.state.LastBlockHeight
		csHeight := cs.Height
		lastBlockId := cs.state.LastBlockID
		appHash := cs.state.AppHash
		lastResultsHash := cs.state.LastResultsHash
		lastBlockTime := cs.state.LastBlockTime
		deplicateBlock := false
		if block.Height == stateCopy.LastBlockHeight {
			loadBlock := cs.blockStore.LoadBlock(block.Height)
			preLoadBlock := cs.blockStore.LoadBlock(block.Height - 1)
			blockTxKeys, err := preLoadBlock.ToTxKeys()
			if err != nil {
				cs.Logger.Error("Could not load block", "err", err)
				return
			}
			txPart, err := blockTxKeys.MakePartSet(types.BlockPartSizeBytes)
			id := types.BlockID{Hash: preLoadBlock.Hash(), PartSetHeader: txPart.Header()}
			stateCopy.LastBlockHeight = stateCopy.LastBlockHeight - 1

			stateCopy.LastBlockID = id
			stateCopy.AppHash = loadBlock.Header.AppHash
			stateCopy.LastResultsHash = loadBlock.Header.LastResultsHash

			cs.state.LastBlockHeight = cs.state.LastBlockHeight - 1
			cs.Height = cs.Height - 1
			cs.state.LastBlockID = id
			cs.state.AppHash = loadBlock.Header.AppHash
			cs.state.LastResultsHash = loadBlock.Header.LastResultsHash

			cs.state.LastBlockTime = preLoadBlock.Time
			stateCopy.LastBlockTime = preLoadBlock.Time
			cs.RoundState.PushProposalBlock(blockHeight, round, proposalBlockPart)
			deplicateBlock = true
		} else {
			cs.RoundState.PushProposalBlock(blockHeight, round, proposalBlockPart)
		}
		go cs.enterPrevote(blockHeight, round, proposalBlockPart, cs.state.NextValidators.GetProposer().Address)

		for index, vv := range cs.state.LastValidators.Validators {
			cs.Logger.Debug("Last validators ", "index", index, "val", vv.Address.String())
		}

		// set trace store file
		tracePathEnv := os.Getenv("tracePath")
		if tracePathEnv != "" && len(block.Txs) > 0 {
			height := strconv.Itoa(int(block.Height))
			round := strconv.Itoa(int(block.LastCommit.Round))
			tracePath := "trace" + height + "-" + round + ".out"
			tracePath = tracePathEnv + tracePath
			f, err := os.Create(tracePath)

			if err != nil {
				println("err", "err", err.Error())
			}
			// start trace
			if err := trace.Start(f); err != nil {
				panic(err)
			}
		}

		var wg sync.WaitGroup
		defer wg.Wait()
		// Validate proposal block, from consensus' perspective
		t0 := time.Now()
		err := cs.blockExec.ValidateBlockWithFallBack(cs.state, proposalBlockPart.ProposalBlock, func() {
			wg.Add(1)
			defer wg.Done()
			voteType := cmtproto.ProposalTimeoutType
			//meta := cs.blockStore.LoadBlockMeta(block.Height - 1)

			prsBlock := cs.blockStore.LoadBlock(block.Height - 1)

			blockTxKeys, err := prsBlock.ToTxKeys()
			if err != nil {
				cs.Logger.Error("Could not load block", "err", err)
				return
			}
			txPart, err := blockTxKeys.MakePartSet(types.BlockPartSizeBytes)
			lastRound := block.LastCommit.Round + 1
			go cs.signAddVote(voteType, prsBlock.Hash(), txPart.Header(), nil, lastRound, block.Height-1, cs.state.NextValidators.GetProposer().Address)
		})
		if err != nil {
			// ProposalBlock is invalid
			cs.Logger.Error("handle complete proposal : consensus deems this block invalid;",
				"err", err)
			if deplicateBlock {
				cs.state.LastBlockHeight = lastBlockHeight
				cs.Height = csHeight
				cs.state.LastBlockID = lastBlockId
				cs.state.AppHash = appHash
				cs.state.LastResultsHash = lastResultsHash
				cs.state.LastBlockTime = lastBlockTime
			}
			if tracePathEnv != "" && block.Txs.Len() > 0 {
				t7 := time.Now()
				trace.Stop()
				println("trace time===============", "sub", time.Now().Sub(t7).String())
			}
			return
		}

		/*
			Before prevoting on the block received from the proposer for the current round and height,
			we request the Application, via `ProcessProposal` ABCI call, to confirm that the block is
			valid. If the Application does not accept the block, consensus prevotes `nil`.

			WARNING: misuse of block rejection by the Application can seriously compromise
			the liveness properties of consensus.
			Please see `PrepareProosal`-`ProcessProposal` coherence and determinism properties
			in the ABCI++ specification.
		*/
		t1 := time.Now()
		isAppValid, err := cs.blockExec.ProcessProposal(proposalBlockPart.ProposalBlock, cs.state)
		if err != nil {
			panic(fmt.Sprintf(
				"state machine returned an error (%v) when calling ProcessProposal", err,
			))
		}
		cs.metrics.MarkProposalProcessed(isAppValid)
		cs.Logger.Info("process proposal !", "height", blockHeight, "round", round, "process proposal time", time.Since(t1).String(), "ValidateBlockWithFallBack time", t1.Sub(t0).String())
		// Vote nil if the Application rejected the block
		if !isAppValid {
			cs.Height = cs.Height + 1
			cs.state.LastBlockHeight = cs.state.LastBlockHeight + 1
			cs.Logger.Error("prevote step: state machine rejected a proposed block; this should not happen:"+
				"the proposer may be misbehaving; prevoting nil", "err", err)
			cs.signAddVote(cmtproto.PrevoteType, nil, types.PartSetHeader{}, nil, cs.Round, blockHeight, cs.state.NextValidators.GetProposer().Address)
			if tracePathEnv != "" && len(block.Txs) > 0 {
				t7 := time.Now()
				trace.Stop()
				println("trace time===============", "sub", time.Now().Sub(t7).String())
			}
			return
		}
		if cs.state.NextValidators != nil && cs.privValidatorPubKey != nil && cs.state.NextValidators.Proposer.Address.String() == cs.privValidatorPubKey.Address().String() {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cs.Logger.Info("Create the next block in advance", "height", blockHeight+1, "now time", time.Now().String(), "next leader", cs.state.NextValidators.Proposer.Address.String())
				txKeys := []types.TxKey{}
				if proposalBlockPart.BlockTxKeys != nil {
					txKeys = proposalBlockPart.BlockTxKeys.TxKeys
				}
				cs.createPreProposal(blockHeight, txKeys)
			}()

		}

		// NOTE: the seenCommit is local justification to commit this block,
		// but may differ from the LastCommit included in the next block

		seenExtendedCommit := proposalBlockPart.ProposalBlock.LastCommit.WrappedExtendedCommit()
		seenExtendedCommit.BlockID = cs.state.LastBlockID
		seenExtendedCommit.Height = proposalBlockPart.ProposalBlock.Height

		wg.Add(1)
		go func() {
			defer wg.Done()
			t2 := time.Now()
			blockParts, err := proposalBlockPart.ProposalBlock.MakePartSet(types.BlockPartSizeBytes)
			if err != nil {
				panic(fmt.Sprintf(
					"failed to make part set %v",
					err,
				))
			}

			cs.ProposalBlockTxsParts = blockParts
			if cs.state.ConsensusParams.ABCI.VoteExtensionsEnabled(blockHeight) {
				cs.blockStore.SaveBlockWithExtendedCommit(proposalBlockPart.ProposalBlock, blockParts, seenExtendedCommit)
			} else {
				cs.blockStore.SaveBlock(proposalBlockPart.ProposalBlock, blockParts, seenExtendedCommit.ToCommit())
			}
			cs.Logger.Info("save block !", "height", blockHeight, "save block time", time.Since(t2).String())

			if cs.state.ConsensusParams.ABCI.VoteExtensionsEnabled(blockHeight + 1) {
				cs.Votes = cstypes.NewExtendedHeightVoteSet(cs.state.ChainID, blockHeight+1, cs.state.Validators)
			} else {
				cs.Votes = cstypes.NewHeightVoteSet(cs.state.ChainID, blockHeight+1, cs.state.Validators)
			}
		}()

		////Update mempool.
		//err = cs.blockExec.UpdateMempool(
		//	block.Height,
		//	block.Txs,
		//	stateCopy,
		//	false,
		//	[]mempool.Txs{},
		//)
		//if err != nil {
		//	panic(fmt.Sprintf("failed to update mempool; error %v", err))
		//}
		//cs.Logger.Info("update mempool !", "height", blockHeight, "round", round, "now time", cmttime.Now().String())

		// Write EndHeightMessage{} for this height, implying that the blockstore
		// has saved the block.
		//
		// If we crash before writing this EndHeightMessage{}, we will recover by
		// running ApplyBlock during the ABCI handshake when we restart.  If we
		// didn't save the block to the blockstore before writing
		// EndHeightMessage{}, we'd have to change WAL replay -- currently it
		// complains about replaying for heights where an #ENDHEIGHT entry already
		// exists.
		//
		// Either way, the State should not be resumed until we
		// successfully call ApplyBlock (ie. later here, or in Handshake after
		// restart).
		go func() {
			endMsg := EndHeightMessage{blockHeight}
			if err := cs.wal.WriteSync(endMsg); err != nil { // NOTE: fsync
				panic(fmt.Sprintf(
					"failed to write %v msg to consensus WAL due to %v; check your file system and restart the node",
					endMsg, err,
				))
			}
		}()

		//go cs.createPreProposal(blockHeight)
		cs.Logger.Info("apply block start !", "height", blockHeight, "round", round, "last block txs", len(cs.state.LastBlockTxs), " copy", len(stateCopy.LastBlockTxs), "now time", cmttime.Now().String())

		wg.Add(1)
		go func() {
			defer wg.Done()
			s := cmttime.Now()
			blockId := proposalBlockPart.Proposal.BlockID
			now := time.Now()
			stateCopy, err = cs.blockExec.ApplyBlock(
				stateCopy,
				blockId,
				block,
				proposalBlockPart.BlockTxKeys,
			)
			if len(cs.state.LastBlockTxs) > 0 {
				cs.state.LastBlockTxs = []mempool.Txs{}
			}

			if err != nil {
				panic(fmt.Sprintf("failed to apply block; error %v", err))
			}
			cs.Logger.Info("apply block end !", "height", blockHeight, "round", round, "now time", cmttime.Now().String(), "ss", s.String(), "total", time.Since(s).String(), "block id time", now.Sub(s).String(), "block id", blockId.String(), "proposal block id", proposalBlockPart.Proposal.BlockID.String())
			cs.ValidRound = round

			cs.updateToState(stateCopy)
			cs.Logger.Info("entering prevote wait step", "current", log.NewLazySprintf("%v/%v/%v", cs.Height, cs.Round, cs.Step), "execute height", blockHeight, "round", round, "now time", cmttime.Now().String())

			if cs.CommitTime.IsZero() {
				// "Now" makes it easier to sync up dev nodes.
				// We add timeoutCommit to allow transactions
				// to be gathered for the first block.
				// And alternative solution that relies on clocks:
				//cs.StartTime = cs.state.LastBlockTime.Add(timeoutCommit)

				cs.StartTime = cs.config.ProposeTime(proposalBlockPart.Proposal.Timestamp)
			} else {
				cs.StartTime = cs.config.ProposeTime(cs.config.ProposeTime(cs.CommitTime))
			}
			sleepDuration := cs.StartTime.Sub(cmttime.Now())

			cs.scheduleTimeout(sleepDuration, blockHeight+1, cs.Round, cstypes.RoundStepNewHeight)
			if tracePathEnv != "" && len(block.Txs) > 0 {
				t7 := time.Now()
				trace.Stop()
				println("trace time===============", "sub", time.Now().Sub(t7).String())
			}
		}()

	} else {
		// Happens during replay if we already saved the block but didn't commit
		cs.Logger.Info("calling finalizeCommit on already stored block", "height", blockHeight, "cs.blockStore.Height()", cs.blockStore.Height())
	}
}

// Attempt to add the vote. if its a duplicate signature, dupeout the validator
func (cs *State) tryAddVote(vote *types.Vote, peerID p2p.ID) (bool, error) {
	added, err := cs.addVote(vote, peerID)
	if err != nil {
		// If the vote height is off, we'll just ignore it,
		// But if it's a conflicting sig, add it to the cs.evpool.
		// If it's otherwise invalid, punish peer.
		//nolint: gocritic
		if voteErr, ok := err.(*types.ErrVoteConflictingVotes); ok {
			if cs.privValidatorPubKey == nil {
				return false, errPubKeyIsNotSet
			}

			if bytes.Equal(vote.ValidatorAddress, cs.privValidatorPubKey.Address()) {
				cs.Logger.Error(
					"found conflicting vote from ourselves; did you unsafe_reset a validator?",
					"height", vote.Height,
					"round", vote.Round,
					"type", vote.Type,
				)

				return added, err
			}

			// report conflicting votes to the evidence pool
			cs.evpool.ReportConflictingVotes(voteErr.VoteA, voteErr.VoteB)
			cs.Logger.Debug(
				"found and sent conflicting votes to the evidence pool",
				"vote_a", voteErr.VoteA,
				"vote_b", voteErr.VoteB,
			)

			return added, err
		} else if errors.Is(err, types.ErrVoteNonDeterministicSignature) {
			cs.Logger.Debug("vote has non-deterministic signature", "err", err)
		} else if errors.Is(err, types.ErrInvalidVoteExtension) {
			cs.Logger.Debug("vote has invalid extension")
		} else {
			// Either
			// 1) bad peer OR
			// 2) not a bad peer? this can also err sometimes with "Unexpected step" OR
			// 3) tmkms use with multiple validators connecting to a single tmkms instance
			// 		(https://github.com/tendermint/tendermint/issues/3839).
			cs.Logger.Info("failed attempting to add vote", "err", err)
			return added, ErrAddingVote
		}
	}

	return added, nil
}

func (cs *State) addVote(vote *types.Vote, peerID p2p.ID) (added bool, err error) {
	cs.Logger.Info(
		"adding vote",
		"vote_height", vote.Height,
		"vote_type", vote.Type,
		"val_index", vote.ValidatorIndex,
		"val_address", vote.ValidatorAddress.String(),
		"cs_height", cs.Height,
		"extLen", len(vote.Extension),
		"round", vote.Round,
		"vote_time", vote.Timestamp.String(),
		"now time", cmttime.Now().String(),
		"extSigLen", len(vote.ExtensionSignature),
		"block id", vote.BlockID.String(),
		"peerID", peerID,
	)

	if vote.Height < cs.Height-1 || (vote.Height == cs.Height-1 && vote.Round < cs.Round) {
		cs.metrics.MarkLateVote(vote.Type)
	}

	//// Height mismatch is ignored.
	//// Not necessarily a bad peer, but not favorable behavior.
	//if vote.Height != cs.Height-1 {
	//	cs.Logger.Debug("vote ignored and not added", "vote_height", vote.Height, "cs_height", cs.Height-1, "peer", peerID)
	//	return added, err
	//}

	// Check to see if the chain is configured to extend votes.
	extEnabled := cs.state.ConsensusParams.ABCI.VoteExtensionsEnabled(vote.Height)
	if extEnabled {
		// The chain is configured to extend votes, check that the vote is
		// not for a nil block and verify the extensions signature against the
		// corresponding public key.

		var myAddr []byte
		if cs.privValidatorPubKey != nil {
			myAddr = cs.privValidatorPubKey.Address()
		}
		// Verify VoteExtension if precommit and not nil
		// https://github.com/tendermint/tendermint/issues/8487
		if !vote.BlockID.IsZero() &&
			!bytes.Equal(vote.ValidatorAddress, myAddr) { // Skip the VerifyVoteExtension call if the vote was issued by this validator.

			// The core fields of the vote message were already validated in the
			// consensus reactor when the vote was received.
			// Here, we verify the signature of the vote extension included in the vote
			// message.
			_, val := cs.state.Validators.GetByIndex(vote.ValidatorIndex)
			if err := vote.VerifyExtension(cs.state.ChainID, val.PubKey); err != nil {
				return false, err
			}

			err := cs.blockExec.VerifyVoteExtension(context.TODO(), vote)
			cs.metrics.MarkVoteExtensionReceived(err == nil)
			if err != nil {
				return false, err
			}
		}
	} else {
		// Vote extensions are not enabled on the network.
		// Reject the vote, as it is malformed
		//
		// TODO punish a peer if it sent a vote with an extension when the feature
		// is disabled on the network.
		// https://github.com/tendermint/tendermint/issues/8565
		if len(vote.Extension) > 0 || len(vote.ExtensionSignature) > 0 {
			return false, fmt.Errorf("received vote with vote extension for height %v (extensions disabled) from peer ID %s", vote.Height, peerID)
		}
	}

	votes := cs.RoundState.GetVoteMap(vote.Height, vote.BlockID.Hash.String())
	if votes.Height() == 0 {
		votes = *cstypes.NewHeightVoteSet(cs.state.ChainID, vote.Height, cs.state.Validators)
	}
	bls := bls12.New()
	si, err := bls12.RestoreAggregateSignatureByte(vote.Signature)
	if err != nil {
		return false, err
	}
	signPubKey := []byte{}
	for _, val := range cs.Validators.Validators {
		if val.Address.String() == vote.ValidatorAddress.String() {
			signPubKey = val.SignPubKey.Bytes()
			break
		}
	}
	if len(signPubKey) == 0 {
		for _, val := range cs.state.NextValidators.Validators {
			if val.Address.String() == vote.ValidatorAddress.String() {
				signPubKey = val.SignPubKey.Bytes()
				break
			}
		}
	}
	if len(signPubKey) == 0 {
		cs.Logger.Error("Add vote not find sign pubkey", "vote", vote.ToProto().String())
	}

	publicKeyList := [][]byte{}
	publicKeyList = append(publicKeyList, signPubKey)
	if !bls.VerifyOne(*si, types.VoteSignBytes(cs.state.ChainID, vote.ToProto()), publicKeyList) {
		cs.Logger.Error("Add vote verify sign error", "vote", vote.ToProto().String(), "sign", hex.EncodeToString(vote.Signature))
		return false, types.ErrVoteInvalidSignature
	}
	added, err = votes.AddVote(vote, peerID, extEnabled)
	if !added {
		// Either duplicate, or error upon cs.Votes.AddByIndex()

		// If the vote wasnt added but there's no error, its a duplicate vote
		if err == nil {
			cs.metrics.DuplicateVote.Add(1)
		}
		return added, err
	}

	cs.RoundState.SetVoteMap(vote.Height, vote.BlockID.Hash.String(), votes)
	if vote.Round == cs.Round {
		vals := cs.state.Validators
		_, val := vals.GetByIndex(vote.ValidatorIndex)
		cs.metrics.MarkVoteReceived(vote.Type, val.VotingPower, vals.TotalVotingPower())
	}
	if vote.LeaderAddress == nil {
		if cs.Height == vote.Height {
			if vote.Round == 0 {
				vote.LeaderAddress = cs.state.NextValidators.GetProposer().Address
			} else {
				vote.LeaderAddress = cs.state.NextValidators.CopyIncrementProposerPriority(vote.Round).GetProposer().Address
			}
		} else if cs.Height == vote.Height+int64(1) {
			if vote.Round == 0 {
				vote.LeaderAddress = cs.Validators.GetProposer().Address
			} else {
				vote.LeaderAddress = cs.Validators.CopyIncrementProposerPriority(vote.Round).GetProposer().Address
			}

		}

	}
	if vote.LeaderAddress == nil || vote.LeaderAddress.String() != cs.privValidatorPubKey.Address().String() {
		if err := cs.eventBus.PublishEventVote(types.EventDataVote{Vote: vote}); err != nil {
			return added, err
		}
		cs.evsw.FireEvent(types.EventVote, vote)
	}

	switch vote.Type {
	case cmtproto.ProposalTimeoutType:
		cs.enterPrevoteWait(vote.Height, vote.Round)

	default:
	}

	return added, err
}

// CONTRACT: cs.privValidator is not nil.
func (cs *State) signVote(
	msgType cmtproto.SignedMsgType,
	hash []byte,
	header types.PartSetHeader,
	block *types.Block,
	timeRound int32,
	height int64,
	leaderAddress types.Address,
) (*types.Vote, error) {

	if cs.privValidatorPubKey == nil {
		return nil, errPubKeyIsNotSet
	}

	addr := cs.privValidatorPubKey.Address()
	valIdx, _ := cs.Validators.GetByAddress(addr)
	voteHeigh := height
	round := int32(0)
	if msgType == cmtproto.ProposalTimeoutType {
		voteHeigh = voteHeigh - 1
		round = timeRound
	}
	vote := &types.Vote{
		ValidatorAddress: addr,
		ValidatorIndex:   valIdx,
		Height:           voteHeigh,
		Round:            round,
		Timestamp:        cs.voteTime(),
		Type:             msgType,
		BlockID:          types.BlockID{Hash: hash, PartSetHeader: header},
		LeaderAddress:    leaderAddress,
	}
	// Flush the WAL. Otherwise, we may not recompute the same vote to sign,
	// and the privValidator will refuse to sign anything.
	//if err := cs.wal.FlushAndSync(); err != nil {
	//	return nil, err
	//}
	extEnabled := cs.state.ConsensusParams.ABCI.VoteExtensionsEnabled(vote.Height)
	if !vote.BlockID.IsZero() {
		// if the signedMessage type is for a non-nil precommit, add
		// VoteExtension
		if extEnabled {
			ext, err := cs.blockExec.ExtendVote(context.TODO(), vote, block, cs.state)
			if err != nil {
				return nil, err
			}
			vote.Extension = ext
		}
	}
	v := vote.ToProto()
	err := cs.privValidator.SignVote(cs.state.ChainID, v)
	if err != nil {
		panic(fmt.Sprintf("non-recoverable error when signing vote %v: %v", vote, err))
	}
	vote.Signature = v.Signature
	return vote, err
}

func (cs *State) voteTime() time.Time {
	now := cmttime.Now()
	minVoteTime := now
	// Minimum time increment between blocks
	const timeIota = time.Millisecond
	// TODO: We should remove next line in case we don't vote for v in case cs.ProposalBlock == nil,
	// even if cs.LockedBlock != nil. See https://github.com/cometbft/cometbft/tree/v0.38.x/spec/.
	if cs.LockedBlock != nil {
		// See the BFT time spec
		// https://github.com/cometbft/cometbft/blob/v0.38.x/spec/consensus/bft-time.md
		minVoteTime = cs.LockedBlock.Time.Add(timeIota)
	} else if cs.ProposalBlock != nil {
		minVoteTime = cs.ProposalBlock.Time.Add(timeIota)
	}

	if now.After(minVoteTime) {
		return now
	}
	return minVoteTime
}

// sign the vote and publish on internalMsgQueue
// block information is only used to extend votes (precommit only); should be nil in all other cases
func (cs *State) signAddVote(
	msgType cmtproto.SignedMsgType,
	hash []byte,
	header types.PartSetHeader,
	block *types.Block,
	round int32,
	height int64,
	leaderAddress types.Address,
) {
	if cs.privValidator == nil { // the node does not have a key
		return
	}

	if cs.privValidatorPubKey == nil {
		// Vote won't be signed, but it's not critical.
		cs.Logger.Error(fmt.Sprintf("signAddVote: %v", errPubKeyIsNotSet))
		return
	}
	t0 := time.Now()

	// If the node not in the validator set, do nothing.
	if !cs.Validators.HasAddress(cs.privValidatorPubKey.Address()) {
		return
	}
	t1 := time.Now()

	// TODO: pass pubKey to signVote
	vote, err := cs.signVote(msgType, hash, header, block, round, height, leaderAddress)
	if err != nil {
		cs.Logger.Error("failed signing vote", "height", cs.Height, "round", cs.Round, "vote", vote, "err", err)
		return
	}
	t2 := time.Now()

	hasExt := len(vote.ExtensionSignature) > 0
	extEnabled := cs.state.ConsensusParams.ABCI.VoteExtensionsEnabled(vote.Height)
	if vote.Type == cmtproto.PrecommitType && !vote.BlockID.IsZero() && hasExt != extEnabled {
		panic(fmt.Errorf("vote extension absence/presence does not match extensions enabled %t!=%t, height %d, type %v",
			hasExt, extEnabled, vote.Height, vote.Type))
	}
	t3 := time.Now()

	cs.sendInternalVoteMessage(msgInfo{&VoteMessage{vote}, ""})
	if vote.LeaderAddress.String() != cs.privValidatorPubKey.Address().String() {
		if err := cs.eventBus.PublishEventVote(types.EventDataVote{Vote: vote}); err != nil {
			cs.Logger.Error("signed and pushed vote error", "height", cs.Height, "round", cs.Round, "vote", vote, "publish error", err.Error())
			return
		}
		cs.evsw.FireEvent(types.EventVote, vote)
	}
	t4 := time.Now()

	cs.Logger.Info("signed and pushed vote", "height", cs.Height, "round", cs.Round, "vote", vote, "now time", cmttime.Now().String(), " vote.LeaderAddress", vote.LeaderAddress.String(), "has address", t1.Sub(t0).String(), "sign vote", t2.Sub(t1).String(), "abci vote", t3.Sub(t2).String(), "send message", t4.Sub(t3).String())
}

// updatePrivValidatorPubKey get's the private validator public key and
// memoizes it. This func returns an error if the private validator is not
// responding or responds with an error.
func (cs *State) updatePrivValidatorPubKey() error {
	if cs.privValidator == nil {
		return nil
	}

	pubKey, err := cs.privValidator.GetPubKey()
	if err != nil {
		return err
	}
	cs.privValidatorPubKey = pubKey
	return nil
}

// look back to check existence of the node's consensus votes before joining consensus
func (cs *State) checkDoubleSigningRisk(height int64) error {
	if cs.privValidator != nil && cs.privValidatorPubKey != nil && cs.config.DoubleSignCheckHeight > 0 && height > 0 {
		valAddr := cs.privValidatorPubKey.Address()
		doubleSignCheckHeight := cs.config.DoubleSignCheckHeight
		if doubleSignCheckHeight > height {
			doubleSignCheckHeight = height
		}

		for i := int64(1); i < doubleSignCheckHeight; i++ {
			lastCommit := cs.blockStore.LoadSeenCommit(height - i)
			if lastCommit != nil {
				for sigIdx, s := range lastCommit.Signatures {
					if s.BlockIDFlag == types.BlockIDFlagCommit && bytes.Equal(s.ValidatorAddress, valAddr) {
						cs.Logger.Info("found signature from the same key", "sig", s, "idx", sigIdx, "height", height-i)
						return ErrSignatureFoundInPastBlocks
					}
				}
			}
		}
	}

	return nil
}

func (cs *State) calculatePrevoteMessageDelayMetrics() {
	if cs.Proposal == nil {
		return
	}

	ps := cs.Votes.Prevotes(cs.Round)
	pl := ps.List()

	sort.Slice(pl, func(i, j int) bool {
		return pl[i].Timestamp.Before(pl[j].Timestamp)
	})

	var votingPowerSeen int64
	for _, v := range pl {
		_, val := cs.Validators.GetByAddress(v.ValidatorAddress)
		votingPowerSeen += val.VotingPower
		if votingPowerSeen >= cs.Validators.TotalVotingPower()*2/3+1 {
			cs.metrics.QuorumPrevoteDelay.With("proposer_address", cs.Validators.GetProposer().Address.String()).Set(v.Timestamp.Sub(cs.Proposal.Timestamp).Seconds())
			break
		}
	}
	if ps.HasAll() {
		cs.metrics.FullPrevoteDelay.With("proposer_address", cs.Validators.GetProposer().Address.String()).Set(pl[len(pl)-1].Timestamp.Sub(cs.Proposal.Timestamp).Seconds())
	}
}

//---------------------------------------------------------

func CompareHRS(h1 int64, r1 int32, s1 cstypes.RoundStepType, h2 int64, r2 int32, s2 cstypes.RoundStepType) int {
	if h1 < h2 {
		return -1
	} else if h1 > h2 {
		return 1
	}
	if r1 < r2 {
		return -1
	} else if r1 > r2 {
		return 1
	}
	if s1 < s2 {
		return -1
	} else if s1 > s2 {
		return 1
	}
	return 0
}

// repairWalFile decodes messages from src (until the decoder errors) and
// writes them to dst.
func repairWalFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer out.Close()

	var (
		dec = NewWALDecoder(in)
		enc = NewWALEncoder(out)
	)

	// best-case repair (until first error is encountered)
	for {
		msg, err := dec.Decode()
		if err != nil {
			break
		}

		err = enc.Encode(msg)
		if err != nil {
			return fmt.Errorf("failed to encode msg: %w", err)
		}
	}

	return nil
}
