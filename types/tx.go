package types

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/celestiaorg/nmt"
	"github.com/cometbft/cometbft/crypto/merkle"
	"github.com/cometbft/cometbft/crypto/tmhash"
	cmtbytes "github.com/cometbft/cometbft/libs/bytes"
	cmtproto "github.com/cometbft/cometbft/proto/tendermint/types"
	"math/big"
)

// TxKeySize is the size of the transaction key index
const TxKeySize = sha256.Size

type (
	// Tx is an arbitrary byte array.
	// NOTE: Tx has no types at this level, so when wire encoded it's just length-prefixed.
	// Might we want types here ?
	Tx []byte

	// TxKey is the fixed length array key used as an index.
	TxKey [TxKeySize]byte
)
type NsTxKeys struct {
	NamespaceId Namespace
	Keys        []TxKey
}
type NsTxs struct {
	NamespaceId Namespace
	Txs         []Tx
}
type NamespaceTableEntries struct {
	NamespaceId Namespace
	Offset      int
}
type NamespaceTable struct {
	Entries []NamespaceTableEntries
}
type (
	Namespace uint64
)

type NamespacePort struct {
	NamespaceId              Namespace
	Port                     int
	WsPort                   int
	TmWsPort                 int
	Module                   string
	ChainId                  *big.Int
	VMModuleDependentModules []DependModuleStoreInfo
}

func (table NamespaceTable) Hash() []byte {
	var tableBytes bytes.Buffer
	for _, entry := range table.Entries {
		nsId := make([]byte, 8)
		nsOffset := make([]byte, 4) // Adjusted to match the size of uint32
		binary.LittleEndian.PutUint64(nsId, uint64(entry.NamespaceId))
		binary.LittleEndian.PutUint32(nsOffset, uint32(entry.Offset))

		// Write the byte slices to the buffer
		tableBytes.Write(nsId)
		tableBytes.Write(nsOffset)
	}

	// Convert the buffer's content to a byte slice
	hashBytes := make([]byte, tableBytes.Len())
	copy(hashBytes, tableBytes.Bytes())

	return tmhash.Sum(hashBytes)
}

// NamespacePortWaitCh Define the namespace port for channel
var NamespacePortWaitCh = make(chan NamespacePort, 1024)

func (np NamespacePort) ListAllDependentMoudlesName() []string {
	ret := make([]string, 0)
	for _, info := range np.VMModuleDependentModules {
		ret = append(ret, info.ModuleName)
	}
	return ret
}

func (table NamespaceTable) ToProtoTable() (protoTable []*cmtproto.NamespaceTableEntries) {
	for _, entry := range table.Entries {
		protoEntry := &cmtproto.NamespaceTableEntries{
			Namespace: uint64(entry.NamespaceId),
			Offset:    int32(entry.Offset),
		}
		protoTable = append(protoTable, protoEntry)
	}
	return protoTable
}

func (table NamespaceTable) FromProtoTable(protoTable []*cmtproto.NamespaceTableEntries) NamespaceTable {
	for _, entry := range protoTable {
		namespace := NamespaceTableEntries{
			NamespaceId: Namespace(entry.Namespace),
			Offset:      int(entry.Offset),
		}
		table.Entries = append(table.Entries, namespace)
	}
	return table
}
func IsNamespaceIdExist(protoTable []*cmtproto.NamespaceTableEntries, namespaceId uint64) bool {
	for _, entry := range protoTable {
		if entry.Namespace == namespaceId {
			return true
		}
	}
	return false
}

// Hash computes the TMHASH hash of the wire encoded transaction.
func (tx Tx) Hash() []byte {
	return tmhash.Sum(tx)
}

func (tx Tx) Key() TxKey {
	return sha256.Sum256(tx)
}

// String returns the hex-encoded transaction as a string.
func (tx Tx) String() string {
	return fmt.Sprintf("Tx{%X}", []byte(tx))
}

// Txs is a slice of Tx.
type Txs []Tx

// Hash returns the Merkle root hash of the transaction hashes.
// i.e. the leaves of the tree are the hashes of the txs.
func (txs Txs) Hash() []byte {
	hl := txs.hashList()
	return merkle.HashFromByteSlices(hl)
}

// Index returns the index of this transaction in the list, or -1 if not found
func (txs Txs) Index(tx Tx) int {
	for i := range txs {
		if bytes.Equal(txs[i], tx) {
			return i
		}
	}
	return -1
}

// IndexByHash returns the index of this transaction hash in the list, or -1 if not found
func (txs Txs) IndexByHash(hash []byte) int {
	for i := range txs {
		if bytes.Equal(txs[i].Hash(), hash) {
			return i
		}
	}
	return -1
}

func (txs Txs) Proof(i int, txNamespaceId *uint64, namespaceIds []uint64) TxProof {
	*txNamespaceId = namespaceIds[i]

	hl := txs.hashList()
	root, proof := merkle.NmtProofFromByteSlices(namespaceIds, hl, i)

	return TxProof{
		RootHash: root,
		Data:     txs[i],
		Proof:    *proof,
	}
}

func (txs Txs) hashList() [][]byte {
	hl := make([][]byte, len(txs))
	for i := 0; i < len(txs); i++ {
		hl[i] = txs[i].Hash()
	}
	return hl
}

// Txs is a slice of transactions. Sorting a Txs value orders the transactions
// lexicographically.
func (txs Txs) Len() int      { return len(txs) }
func (txs Txs) Swap(i, j int) { txs[i], txs[j] = txs[j], txs[i] }
func (txs Txs) Less(i, j int) bool {
	return bytes.Compare(txs[i], txs[j]) == -1
}

func ToTxs(txl [][]byte) Txs {
	txs := make([]Tx, 0, len(txl))
	for _, tx := range txl {
		txs = append(txs, tx)
	}
	return txs
}

func ToOrdersHash(orders *cmtproto.Orders) []byte {
	if orders == nil {
		return []byte{}
	}

	var tableBytes bytes.Buffer

	for _, entry := range orders.NsTransactionOrders.Entries {
		nsId := make([]byte, 8)
		binary.LittleEndian.PutUint64(nsId, entry.Namespace)
		tableBytes.Write(nsId)

		for _, idxes := range entry.Indexes {
			for _, idx := range idxes.Indexes {
				nsIndx := make([]byte, 4)
				binary.LittleEndian.PutUint32(nsIndx, uint32(idx))
				tableBytes.Write(nsIndx)
			}
		}

	}
	for _, entry := range orders.NsInterChainTransactionOrders.Entries {
		for _, idx := range entry.Indexes {
			nsId := make([]byte, 8)
			binary.LittleEndian.PutUint64(nsId, idx.Namespace)
			tableBytes.Write(nsId)

			nsIndx := make([]byte, 4)
			binary.LittleEndian.PutUint32(nsIndx, uint32(idx.Index))
			tableBytes.Write(nsIndx)
		}
	}
	// Convert the buffer's content to a byte slice
	hashBytes := make([]byte, tableBytes.Len())
	copy(hashBytes, tableBytes.Bytes())
	return tmhash.Sum(hashBytes)
}

func ToNsTable(protoTable []*cmtproto.NamespaceTableEntries) NamespaceTable {
	var nsTable NamespaceTable
	nsTable.Entries = make([]NamespaceTableEntries, 0)
	for _, entry := range protoTable {
		namespace := NamespaceTableEntries{
			NamespaceId: Namespace(entry.Namespace),
			Offset:      int(entry.Offset),
		}
		nsTable.Entries = append(nsTable.Entries, namespace)
	}
	return nsTable
}

func (txs Txs) Validate(maxSizeBytes int64) error {
	var size int64
	for _, tx := range txs {
		size += ComputeProtoSizeForTxs([]Tx{tx})
		if size > maxSizeBytes {
			return fmt.Errorf("transaction data size exceeds maximum %d", maxSizeBytes)
		}
	}
	return nil
}

// ToSliceOfBytes converts a Txs to slice of byte slices.
func (txs Txs) ToSliceOfBytes() [][]byte {
	txBzs := make([][]byte, len(txs))
	for i := 0; i < len(txs); i++ {
		txBzs[i] = txs[i]
	}
	return txBzs
}

// TxProof represents a Merkle proof of the presence of a transaction in the Merkle tree.
type TxProof struct {
	RootHash cmtbytes.HexBytes `json:"root_hash"`
	Data     Tx                `json:"data"`
	Proof    merkle.NmtProof   `json:"proof"`
}

// Leaf returns the hash(tx), which is the leaf in the merkle tree which this proof refers to.
func (tp TxProof) Leaf() []byte {
	return tp.Data.Hash()
}

// Validate verifies the proof. It returns nil if the RootHash matches the dataHash argument,
// and if the proof is internally consistent. Otherwise, it returns a sensible error.
func (tp TxProof) Validate(dataHash []byte, namespaceId uint64) error {
	if !bytes.Equal(dataHash, tp.RootHash) {
		return errors.New("proof matches different data hash")
	}
	if tp.Proof.Start <= tp.Proof.End {
		return errors.New("proof index cannot be negative")
	}
	if len(tp.Proof.Nodes) <= 0 {
		return errors.New("proof total must be positive")
	}

	hasher := sha256.New()
	nth := nmt.NewNmtHasher(hasher, merkle.NamespaceIdSize, tp.Proof.IsMaxNamespaceIDIgnored)
	namespace := binary.LittleEndian.AppendUint64([]byte{}, namespaceId)
	_, err := tp.Proof.VerifyLeafHashes(nth, true, namespace, [][]byte{dataHash}, tp.RootHash)
	if err != nil {
		return errors.New("proof is not internally consistent")
	}
	return nil
}

func (tp TxProof) ToProto() cmtproto.NMTProof {

	pbProof := tp.Proof.ToProto()

	pbtp := cmtproto.NMTProof{
		RootHash: tp.RootHash,
		Data:     tp.Data,
		Proof:    pbProof,
	}

	return pbtp
}

func TxProofFromProto(pb cmtproto.NMTProof) (TxProof, error) {

	pbProof, err := merkle.NmtProofFromProto(pb.Proof)
	if err != nil {
		return TxProof{}, err
	}

	pbtp := TxProof{
		RootHash: pb.RootHash,
		Data:     pb.Data,
		Proof:    *pbProof,
	}

	return pbtp, nil
}

// ComputeProtoSizeForTxs wraps the transactions in cmtproto.Data{} and calculates the size.
// https://developers.google.com/protocol-buffers/docs/encoding
func ComputeProtoSizeForTxs(txs []Tx) int64 {
	data := Data{Txs: txs}
	pdData := data.ToProto()
	return int64(pdData.Size())
}

// ToProto converts Data to protobuf
func (txKey *TxKey) ToProto() *cmtproto.TxKey {
	tp := new(cmtproto.TxKey)

	txBzs := make([]byte, len(txKey))
	if len(txKey) > 0 {
		for i := range txKey {
			txBzs[i] = txKey[i]
		}
		tp.TxKey = txBzs
	}

	return tp
}
