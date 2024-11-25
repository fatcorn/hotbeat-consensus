package types

import (
	"bytes"
	"encoding/json"

	"fmt"
	"github.com/cosmos/gogoproto/jsonpb"
	"sync"
)

const (
	CodeTypeOK uint32 = 0
)

// IsOK returns true if Code is OK.
func (r ResponseCheckTx) IsOK() bool {
	return r.Code == CodeTypeOK
}

// IsErr returns true if Code is something other than OK.
func (r ResponseCheckTx) IsErr() bool {
	return r.Code != CodeTypeOK
}

// IsOK returns true if Code is OK.
func (r ExecTxResult) IsOK() bool {
	return r.Code == CodeTypeOK
}

// IsErr returns true if Code is something other than OK.
func (r ExecTxResult) IsErr() bool {
	return r.Code != CodeTypeOK
}

// IsOK returns true if Code is OK.
func (r ResponseQuery) IsOK() bool {
	return r.Code == CodeTypeOK
}

// IsErr returns true if Code is something other than OK.
func (r ResponseQuery) IsErr() bool {
	return r.Code != CodeTypeOK
}

// IsAccepted returns true if Code is ACCEPT
func (r ResponseProcessProposal) IsAccepted() bool {
	return r.Status == ResponseProcessProposal_ACCEPT
}

// IsStatusUnknown returns true if Code is UNKNOWN
func (r ResponseProcessProposal) IsStatusUnknown() bool {
	return r.Status == ResponseProcessProposal_UNKNOWN
}

func (r ResponseVerifyVoteExtension) IsAccepted() bool {
	return r.Status == ResponseVerifyVoteExtension_ACCEPT
}

// IsStatusUnknown returns true if Code is Unknown
func (r ResponseVerifyVoteExtension) IsStatusUnknown() bool {
	return r.Status == ResponseVerifyVoteExtension_UNKNOWN
}

//---------------------------------------------------------------------------
// override JSON marshaling so we emit defaults (ie. disable omitempty)

var (
	jsonpbMarshaller = jsonpb.Marshaler{
		EnumsAsInts:  true,
		EmitDefaults: true,
	}
	jsonpbUnmarshaller = jsonpb.Unmarshaler{}
)

func (r *ResponseCheckTx) MarshalJSON() ([]byte, error) {
	s, err := jsonpbMarshaller.MarshalToString(r)
	return []byte(s), err
}

func (r *ResponseCheckTx) UnmarshalJSON(b []byte) error {
	reader := bytes.NewBuffer(b)
	return jsonpbUnmarshaller.Unmarshal(reader, r)
}

func (r *ExecTxResult) MarshalJSON() ([]byte, error) {
	s, err := jsonpbMarshaller.MarshalToString(r)
	return []byte(s), err
}

func (r *ExecTxResult) UnmarshalJSON(b []byte) error {
	reader := bytes.NewBuffer(b)
	return jsonpbUnmarshaller.Unmarshal(reader, r)
}

func (r *ResponseQuery) MarshalJSON() ([]byte, error) {
	s, err := jsonpbMarshaller.MarshalToString(r)
	return []byte(s), err
}

func (r *ResponseQuery) UnmarshalJSON(b []byte) error {
	reader := bytes.NewBuffer(b)
	return jsonpbUnmarshaller.Unmarshal(reader, r)
}

func (r *ResponseCommit) MarshalJSON() ([]byte, error) {
	s, err := jsonpbMarshaller.MarshalToString(r)
	return []byte(s), err
}

func (r *ResponseCommit) UnmarshalJSON(b []byte) error {
	reader := bytes.NewBuffer(b)
	return jsonpbUnmarshaller.Unmarshal(reader, r)
}

func (r *EventAttribute) MarshalJSON() ([]byte, error) {
	s, err := jsonpbMarshaller.MarshalToString(r)
	return []byte(s), err
}

func (r *EventAttribute) UnmarshalJSON(b []byte) error {
	reader := bytes.NewBuffer(b)
	return jsonpbUnmarshaller.Unmarshal(reader, r)
}

// Some compile time assertions to ensure we don't
// have accidental runtime surprises later on.

// jsonEncodingRoundTripper ensures that asserted
// interfaces implement both MarshalJSON and UnmarshalJSON
type jsonRoundTripper interface {
	json.Marshaler
	json.Unmarshaler
}

var _ jsonRoundTripper = (*ResponseCommit)(nil)
var _ jsonRoundTripper = (*ResponseQuery)(nil)
var _ jsonRoundTripper = (*ExecTxResult)(nil)
var _ jsonRoundTripper = (*ResponseCheckTx)(nil)

var _ jsonRoundTripper = (*EventAttribute)(nil)

// deterministicExecTxResult constructs a copy of response that omits
// non-deterministic fields. The input response is not modified.
func deterministicExecTxResult(response *ExecTxResult) *ExecTxResult {
	return &ExecTxResult{
		Code:      response.Code,
		Data:      response.Data,
		GasWanted: response.GasWanted,
		GasUsed:   response.GasUsed,
	}
}

// MarshalTxResults encodes the the TxResults as a list of byte
// slices. It strips off the non-deterministic pieces of the TxResults
// so that the resulting data can be used for hash comparisons and used
// in Merkle proofs.
func MarshalTxResults(r []*ExecTxResult) ([][]byte, error) {
	s := make([][]byte, len(r))
	for i, e := range r {
		d := deterministicExecTxResult(e)
		b, err := d.Marshal()
		if err != nil {
			return nil, err
		}
		s[i] = b
	}
	return s, nil
}

// -----------------------------------------------
// construct Result data

func (m *ResponseFinalizeBlock) ParellerMarshal() ([]byte, error) {
	size := m.Size()
	dAtA := make([]byte, size)
	n, err := m.ParellerMarshalToSizedBuffer(dAtA[:size])
	if err != nil {
		return nil, err
	}
	if n != size {
		panic("ParellerMarshal failed")
	}
	return dAtA[:n], nil
}

// ParellerMarshalToSizedBuffer
func (m *ResponseFinalizeBlock) ParellerMarshalToSizedBuffer(dAtA []byte) (int, error) {
	i := len(dAtA)
	_ = i
	var l int
	_ = l
	const chanLen = 5
	type MarshalRet struct {
		ret [][]byte
		err error
	}

	marshalDataChans := make([]chan MarshalRet, chanLen)
	for j := 0; j < chanLen; j++ {
		marshalDataChans[j] = make(chan MarshalRet, 1)
	}

	func0 := func() {
		if len(m.AppHash) > 0 {
			data := make([]byte, len(m.AppHash))
			copy(data, m.AppHash)
			//i -= len(m.AppHash)
			//i = encodeVarintTypes(dAtA, i, uint64(len(m.AppHash)))
			//i--
			//dAtA[i] = 0x2a
			marshalDataChans[0] <- MarshalRet{
				ret: [][]byte{data},
			}
		} else {
			marshalDataChans[0] <- MarshalRet{}
		}

	}
	func1 := func() {
		if m.ConsensusParamUpdates != nil {

			data, err := m.ConsensusParamUpdates.Marshal()
			if err != nil {
				marshalDataChans[1] <- MarshalRet{
					err: err,
				}
				return
			}
			marshalDataChans[1] <- MarshalRet{
				ret: [][]byte{data},
			}

			//i -= size
			//i = encodeVarintTypes(dAtA, i, uint64(size))
			//i--
			//dAtA[i] = 0x22
		} else {
			marshalDataChans[1] <- MarshalRet{}
		}
	}
	func2 := func() {
		if len(m.ValidatorUpdates) > 0 {
			ret := make([][]byte, 0)
			for iNdEx := len(m.ValidatorUpdates) - 1; iNdEx >= 0; iNdEx-- {
				{
					data, err := m.ValidatorUpdates[iNdEx].Marshal()
					if err != nil {
						marshalDataChans[2] <- MarshalRet{err: err}
						return
					}
					ret = append(ret, data)
					//i -= size
					//i = encodeVarintTypes(dAtA, i, uint64(size))
				}
				//i--
				//dAtA[i] = 0x1a
			}
			marshalDataChans[2] <- MarshalRet{ret: ret}
		} else {
			marshalDataChans[2] <- MarshalRet{}
		}
	}
	func3 := func() {
		if len(m.TxResults) > 0 {
			lenth := len(m.TxResults)
			ret := make([][]byte, lenth)

			errCount := 0
			errCountMutex := sync.Mutex{}
			wg := sync.WaitGroup{}
			for iNdEx := lenth - 1; iNdEx >= 0; iNdEx-- {
				wg.Add(1)
				go func(index int) {
					defer wg.Done()
					data, err := m.TxResults[index].Marshal()
					if err != nil {
						//marshalDataChans[4] <- MarshalRet{err: err}
						errCountMutex.Lock()
						errCount++
						errCountMutex.Unlock()
						return
					}
					ret[lenth-index-1] = data
				}(iNdEx)
				//i--
				//dAtA[i] = 0x12
			}
			wg.Wait()
			if errCount > 0 {
				marshalDataChans[3] <- MarshalRet{err: fmt.Errorf("marshal TxResult failed")}
			} else {
				marshalDataChans[3] <- MarshalRet{ret: ret}
			}
		} else {
			marshalDataChans[3] <- MarshalRet{}
		}
	}
	func4 := func() {
		if len(m.Events) > 0 {
			lenth := len(m.Events)
			ret := make([][]byte, lenth)
			errCount := 0
			errCountMutex := sync.Mutex{}
			wg := sync.WaitGroup{}
			for iNdEx := lenth - 1; iNdEx >= 0; iNdEx-- {
				wg.Add(1)
				go func(index int) {
					defer wg.Done()
					data, err := m.Events[index].Marshal()
					if err != nil {
						//marshalDataChans[4] <- MarshalRet{err: err}
						errCountMutex.Lock()
						errCount++
						errCountMutex.Unlock()
						return
					}
					ret[lenth-index-1] = data
				}(iNdEx)
				//i--
				//dAtA[i] = 0xa
			}
			wg.Wait()
			if errCount > 0 {
				marshalDataChans[4] <- MarshalRet{err: fmt.Errorf("marshal event failed")}
			} else {
				marshalDataChans[4] <- MarshalRet{ret: ret}
			}
		} else {
			marshalDataChans[4] <- MarshalRet{}
		}
	}
	go func0()
	go func1()
	go func2()
	go func3()
	go func4()

	postOffset := i
	for index, ch := range marshalDataChans {
		switch index {
		case 0:
			ret := <-ch
			if ret.err != nil {
				return 0, ret.err
			}
			dAtADataFillAndChangeOfsset(dAtA, &i, &postOffset, 0x2a, ret.ret)
			//for _, data := range ret.ret {
			//	i -= len(data)
			//	copy(dAtA[i:postOffset], data)
			//	i = encodeVarintTypes(dAtA, i, uint64(len(data)))
			//	postOffset = i
			//}
			//i--
			//dAtA[i] = 0x2a
			//postOffset = i

		case 1:
			ret := <-ch
			if ret.err != nil {
				return 0, ret.err
			}
			dAtADataFillAndChangeOfsset(dAtA, &i, &postOffset, 0x22, ret.ret)
		case 2:
			ret := <-ch
			if ret.err != nil {
				return 0, ret.err
			}
			dAtADataFillAndChangeOfsset(dAtA, &i, &postOffset, 0x1a, ret.ret)
		case 3:
			ret := <-ch
			if ret.err != nil {
				return 0, ret.err
			}
			dAtADataFillAndChangeOfsset(dAtA, &i, &postOffset, 0x12, ret.ret)

		case 4:
			ret := <-ch
			if ret.err != nil {
				return 0, ret.err
			}
			dAtADataFillAndChangeOfsset(dAtA, &i, &postOffset, 0xa, ret.ret)
		}
	}
	return len(dAtA) - i, nil
}

func dAtADataFillAndChangeOfsset(dAtA []byte, preOffset *int, postOffset *int, byteFlag byte, datas [][]byte) {
	for _, data := range datas {
		*preOffset -= len(data)
		copy(dAtA[*preOffset:*postOffset], data)
		*preOffset = encodeVarintTypes(dAtA, *preOffset, uint64(len(data)))

		*preOffset = *preOffset - 1
		dAtA[*preOffset] = byteFlag
		*postOffset = *preOffset
	}
	//*postOffset = *preOffset
}
