package types

import (
	"encoding/json"
	"fmt"
	cmtsync "github.com/cometbft/cometbft/libs/sync"
	"time"

	"github.com/cometbft/cometbft/libs/bytes"
	"github.com/cometbft/cometbft/types"
	"github.com/cosmos/gogoproto/proto"
)

//-----------------------------------------------------------------------------
// RoundStepType enum type

// RoundStepType enumerates the state of the consensus state machine
type RoundStepType uint8 // These must be numeric, ordered.

// RoundStepType
const (
	RoundStepNewHeight     = RoundStepType(0x01) // Wait til CommitTime + timeoutCommit
	RoundStepNewRound      = RoundStepType(0x02) // Setup new round and go to RoundStepPropose
	RoundStepPropose       = RoundStepType(0x03) // Did propose, gossip proposal
	RoundStepPrevote       = RoundStepType(0x04) // Did prevote, gossip prevotes
	RoundStepPrevoteWait   = RoundStepType(0x05) // Did receive any +2/3 prevotes, start timeout
	RoundStepPrecommit     = RoundStepType(0x06) // Did precommit, gossip precommits
	RoundStepPrecommitWait = RoundStepType(0x07) // Did receive any +2/3 precommits, start timeout
	RoundStepCommit        = RoundStepType(0x08) // Entered commit state machine
	// NOTE: RoundStepNewHeight acts as RoundStepCommitWait.

	// NOTE: Update IsValid method if you change this!
)

// IsValid returns true if the step is valid, false if unknown/undefined.
func (rs RoundStepType) IsValid() bool {
	return uint8(rs) >= 0x01 && uint8(rs) <= 0x08
}

// String returns a string
func (rs RoundStepType) String() string {
	switch rs {
	case RoundStepNewHeight:
		return "RoundStepNewHeight"
	case RoundStepNewRound:
		return "RoundStepNewRound"
	case RoundStepPropose:
		return "RoundStepPropose"
	case RoundStepPrevote:
		return "RoundStepPrevote"
	case RoundStepPrevoteWait:
		return "RoundStepPrevoteWait"
	case RoundStepPrecommit:
		return "RoundStepPrecommit"
	case RoundStepPrecommitWait:
		return "RoundStepPrecommitWait"
	case RoundStepCommit:
		return "RoundStepCommit"
	default:
		return "RoundStepUnknown" // Cannot panic.
	}
}

// ResponseTx is send tx key request tx
type ResponseTx struct {
	Tx          []byte
	TxKey       []byte
	NamespaceId uint64
	PeerId      string
}

//-----------------------------------------------------------------------------

// RoundState defines the internal consensus state.
// NOTE: Not thread safe. Should only be manipulated by functions downstream
// of the cs.receiveRoutine
type RoundState struct {
	Height    int64         `json:"height" :"height"` // Height we are working on
	Round     int32         `json:"round" :"round"`
	Step      RoundStepType `json:"step" :"step"`
	StartTime time.Time     `json:"start_time" :"start_time"`

	// Subjective time when +2/3 precommits for Block at Round were found
	CommitTime            time.Time           `json:"commit_time" :"commit_time"`
	Validators            *types.ValidatorSet `json:"validators" :"validators"`
	Proposal              *types.Proposal     `json:"proposal" :"proposal"`
	BlockTxKeys           *types.BlockTxKeys  `json:"block_tx_keys" :"block_tx_keys"`
	ProposalBlock         *types.Block        `json:"proposal_block" :"proposal_block"`
	ProposalBlockParts    *types.PartSet      `json:"proposal_block_parts" :"proposal_block_parts"`
	ProposalBlockTxsParts *types.PartSet      `json:"proposal_block_txs_parts" :"proposal_block_txs_parts"`

	LockedRound      int32          `json:"locked_round" :"locked_round"`
	LockedBlock      *types.Block   `json:"locked_block" :"locked_block"`
	LockedBlockParts *types.PartSet `json:"locked_block_parts" :"locked_block_parts"`

	// The variables below starting with "Valid..." derive their name from
	// the algorithm presented in this paper:
	// [The latest gossip on BFT consensus](https://arxiv.org/abs/1807.04938).
	// Therefore, "Valid...":
	//   * means that the block or round that the variable refers to has
	//     received 2/3+ non-`nil` prevotes (a.k.a. a *polka*)
	//   * has nothing to do with whether the Application returned "Accept" in its
	//     response to `ProcessProposal`, or "Reject"

	// Last known round with POL for non-nil valid block.
	ValidRound int32        `json:"valid_round" :"valid_round"`
	ValidBlock *types.Block `json:"valid_block" :"valid_block"` // Last known block of POL mentioned above.

	// Last known block parts of POL mentioned above.
	ValidBlockParts           *types.PartSet                              `json:"valid_block_parts" :"valid_block_parts"`
	Votes                     *HeightVoteSet                              `json:"votes" :"votes"`
	CommitRound               int32                                       `json:"commit_round" :"commit_round"` //
	LastCommit                *types.VoteSet                              `json:"last_commit" :"last_commit"`   // Last precommits at Height-1
	LastValidators            *types.ValidatorSet                         `json:"last_validators" :"last_validators"`
	TriggeredTimeoutPrecommit bool                                        `json:"triggered_timeout_precommit" :"triggered_timeout_precommit"`
	ProtoMsg                  proto.Message                               `json:"proto_msg" :"proto_msg"`
	VoteMap                   map[int64]map[string]HeightVoteSet          `json:"votes" :"vote_map"`
	Proposals                 map[int64]map[int32]types.ProposalBlockPart `json:"votes" :"proposals"`
	ProposalBlocks            []types.ProposalRoundBlock                  `json:"votes" :"proposal_blocks"`
	ptx                       cmtsync.Mutex                               `:"ptx"`
	vmx                       cmtsync.Mutex                               `:"vmx"`
	PeerTxList                types.Txs                                   `json:"peer_tx_list" :"peer_tx_list"`
}

// Compressed version of the RoundState for use in RPC
type RoundStateSimple struct {
	HeightRoundStep   string              `json:"height/round/step"`
	StartTime         time.Time           `json:"start_time"`
	ProposalBlockHash bytes.HexBytes      `json:"proposal_block_hash"`
	LockedBlockHash   bytes.HexBytes      `json:"locked_block_hash"`
	ValidBlockHash    bytes.HexBytes      `json:"valid_block_hash"`
	Votes             json.RawMessage     `json:"height_vote_set"`
	Proposer          types.ValidatorInfo `json:"proposer"`
}

// Compress the RoundState to RoundStateSimple
func (rs *RoundState) RoundStateSimple() RoundStateSimple {
	votesJSON, err := rs.Votes.MarshalJSON()
	if err != nil {
		panic(err)
	}

	addr := rs.Validators.GetProposer().Address
	idx, _ := rs.Validators.GetByAddress(addr)

	return RoundStateSimple{
		HeightRoundStep:   fmt.Sprintf("%d/%d/%d", rs.Height, rs.Round, rs.Step),
		StartTime:         rs.StartTime,
		ProposalBlockHash: rs.ProposalBlock.Hash(),
		LockedBlockHash:   rs.LockedBlock.Hash(),
		ValidBlockHash:    rs.ValidBlock.Hash(),
		Votes:             votesJSON,
		Proposer: types.ValidatorInfo{
			Address: addr,
			Index:   idx,
		},
	}
}

// NewRoundEvent returns the RoundState with proposer information as an event.
func (rs *RoundState) NewRoundEvent() types.EventDataNewRound {
	addr := rs.Validators.GetProposer().Address
	idx, _ := rs.Validators.GetByAddress(addr)

	return types.EventDataNewRound{
		Height: rs.Height,
		Round:  rs.Round,
		Step:   rs.Step.String(),
		Proposer: types.ValidatorInfo{
			Address: addr,
			Index:   idx,
		},
	}
}

// CompleteProposalEvent returns information about a proposed block as an event.
func (rs *RoundState) CompleteProposalEvent() types.EventDataCompleteProposal {
	// We must construct BlockID from ProposalBlock and ProposalBlockParts
	// cs.Proposal is not guaranteed to be set when this function is called
	blockID := types.BlockID{
		Hash:          rs.ProposalBlock.Hash(),
		PartSetHeader: rs.ProposalBlockParts.Header(),
	}

	return types.EventDataCompleteProposal{
		Height:  rs.Height,
		Round:   rs.Round,
		Step:    rs.Step.String(),
		BlockID: blockID,
	}
}

// RoundStateEvent returns the H/R/S of the RoundState as an event.
func (rs *RoundState) RoundStateEvent() types.EventDataRoundState {
	return types.EventDataRoundState{
		Height: rs.Height,
		Round:  rs.Round,
		Step:   rs.Step.String(),
	}
}

// String returns a string
func (rs *RoundState) String() string {
	return rs.StringIndented("")
}

// StringIndented returns a string
func (rs *RoundState) StringIndented(indent string) string {
	return fmt.Sprintf(`RoundState{
%s  H:%v R:%v S:%v
%s  StartTime:     %v
%s  CommitTime:    %v
%s  Validators:    %v
%s  Proposal:      %v
%s  ProposalBlock: %v %v
%s  LockedRound:   %v
%s  LockedBlock:   %v %v
%s  ValidRound:    %v
%s  ValidBlock:    %v %v
%s  Votes:         %v
%s  LastCommit:    %v
%s  LastValidators:%v
%s}`,
		indent, rs.Height, rs.Round, rs.Step,
		indent, rs.StartTime,
		indent, rs.CommitTime,
		indent, rs.Validators.StringIndented(indent+"  "),
		indent, rs.Proposal,
		indent, rs.ProposalBlockParts.StringShort(), rs.ProposalBlock.StringShort(),
		indent, rs.LockedRound,
		indent, rs.LockedBlockParts.StringShort(), rs.LockedBlock.StringShort(),
		indent, rs.ValidRound,
		indent, rs.ValidBlockParts.StringShort(), rs.ValidBlock.StringShort(),
		indent, rs.Votes.StringIndented(indent+"  "),
		indent, rs.LastCommit.StringShort(),
		indent, rs.LastValidators.StringIndented(indent+"  "),
		indent)
}

// StringShort returns a string
func (rs *RoundState) StringShort() string {
	return fmt.Sprintf(`RoundState{H:%v R:%v S:%v ST:%v}`,
		rs.Height, rs.Round, rs.Step, rs.StartTime)
}

func (cs *RoundState) GetProposalBlockPart(height int64, round int32) types.ProposalBlockPart {
	cs.ptx.Lock()
	defer cs.ptx.Unlock()
	return cs.Proposals[height][round]
}

func (cs *RoundState) GetProposalBlockByMaxRound(height int64) types.ProposalBlockPart {
	cs.ptx.Lock()
	defer cs.ptx.Unlock()
	if cs.Proposals[height] == nil {
		return types.ProposalBlockPart{}
	}
	roundBlock := cs.Proposals[height]
	maxRound := int32(0)
	for round, _ := range roundBlock {
		if round > maxRound {
			maxRound = round
		}
	}
	return cs.Proposals[height][maxRound]
}

func (cs *RoundState) SetProposalBlockPart(height int64, round int32, proposal types.ProposalBlockPart) {

	cs.ptx.Lock()
	defer cs.ptx.Unlock()
	if cs.Proposals == nil {
		cs.Proposals = make(map[int64]map[int32]types.ProposalBlockPart)
	}
	if cs.Proposals[height] == nil {
		cs.Proposals[height] = make(map[int32]types.ProposalBlockPart)
	}
	cs.Proposals[height][round] = proposal

	if height > types.ProposalCache {
		delete(cs.Proposals, height-types.ProposalCache)
	}

}

func (cs *RoundState) GetVoteMap(height int64, blockId string) HeightVoteSet {
	cs.vmx.Lock()
	defer cs.vmx.Unlock()
	return cs.VoteMap[height][blockId]
}

func (cs *RoundState) SetVoteMap(height int64, blockId string, heightVote HeightVoteSet) {
	cs.vmx.Lock()
	defer cs.vmx.Unlock()
	if cs.VoteMap[height] == nil {
		cs.VoteMap[height] = make(map[string]HeightVoteSet)
	}
	cs.VoteMap[height][blockId] = heightVote
	if height > types.ProposalCache {
		delete(cs.VoteMap, height-types.ProposalCache)
	}
}

func (cs *RoundState) PushProposalBlock(height int64, round int32, proposal types.ProposalBlockPart) {
	if len(cs.ProposalBlocks) >= int(types.ProposalCache) {
		cs.ProposalBlocks = cs.ProposalBlocks[1:]
	}

	for i, pb := range cs.ProposalBlocks {
		if pb.Height == height {
			pb.Round = round
			pb.Blocks = append(pb.Blocks, proposal)
			pb.MaxIndex = int32(len(pb.Blocks) - 1)
			cs.ProposalBlocks[i] = pb
			return
		}
	}

	pb := types.ProposalRoundBlock{
		Round:    round,
		Height:   height,
		MaxIndex: 0,
		Blocks:   []types.ProposalBlockPart{proposal},
	}
	cs.ProposalBlocks = append(cs.ProposalBlocks, pb)

}

func (cs *RoundState) GetProposalBlock(height int64) types.ProposalBlockPart {
	if cs.ProposalBlocks == nil {
		return types.ProposalBlockPart{}
	}
	for _, pb := range cs.ProposalBlocks {
		if pb.Height == height {
			part := pb.Blocks[pb.MaxIndex]
			return part
		}
	}
	return types.ProposalBlockPart{}
}
