package merkle

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/celestiaorg/nmt"
	"github.com/celestiaorg/nmt/namespace"
	cmtcrypto "github.com/cometbft/cometbft/proto/tendermint/crypto"
	"math/bits"
	"time"
)

const NamespaceIdSize = 8

const DefaultTxNamespaceID = 0

// NmtProof represents a Namespace merkel proof.
// NOTE: The convention for proofs is to include leaf hashes but to
// exclude the root hash.
// This convention is implemented across IAVL range proofs as well.
// Keep this consistent unless there's a very good reason to change
// everything.  This also affects the generalized proof system as
// well.
type NmtProof struct {
	// Start index of the leaves that match the queried namespace.ID.
	Start int `json:"start"`
	// end index (non-inclusive) of the leaves that match the queried
	// namespace.ID.
	End int `json:"end"`
	// nodes hold the tree nodes necessary for the Merkle range proof of
	// `[start, end)` in the order of an in-order traversal of the tree. in
	// specific, nodes contain: 1) the namespaced hash of the left siblings for
	// the Merkle inclusion proof of the `start` leaf 2) the namespaced hash of
	// the right siblings of the Merkle inclusion proof of  the `end` leaf
	Nodes [][]byte `json:"nodes"`
	// leafHash are nil if the namespace is present in the NMT. In case the
	// namespace to be proved is in the min/max range of the tree but absent,
	// this will contain the leaf hash necessary to verify the proof of absence.
	// leafHash contains a tree leaf that 1) its namespace ID is the smallest
	// namespace ID larger than nid and 2) the namespace ID of the leaf to the
	// left of it is smaller than the nid.
	LeafHash []byte `json:"leafHash"`
	// isMaxNamespaceIDIgnored is set to true if the tree from which this Proof
	// was generated from is initialized with Options.IgnoreMaxNamespace ==
	// true. The IgnoreMaxNamespace flag influences the calculation of the
	// namespace ID range for intermediate nodes in the tree. This flag signals
	// that, when determining the upper limit of the namespace ID range for a
	// tree node, the maximum possible namespace ID (equivalent to
	// "NamespaceIDSize" bytes of 0xFF, or 2^NamespaceIDSize-1) should be
	// omitted if feasible. For a more in-depth understanding of this field,
	// refer to the "HashNode" method in the "Hasher.
	IsMaxNamespaceIDIgnored bool `json:"isMaxNamespaceIDIgnored"`
}

// The VerifyLeafHashes function checks whether the given proof is a valid Merkle
// range proof for the leaves in the leafHashes input. It returns true or false accordingly.
// If there is an issue during the proof verification e.g., a node does not conform to the namespace hash format, then a proper error is returned to indicate the root cause of the issue.
// The leafHashes parameter is a list of leaf hashes, where each leaf hash is represented
// by a byte slice.
// If the verifyCompleteness parameter is set to true, the function also checks
// the completeness of the proof by verifying that there is no leaf in the
// tree represented by the root parameter that matches the namespace ID nID
// outside the leafHashes list.
func (proof *NmtProof) VerifyLeafHashes(nth *nmt.NmtHasher, verifyCompleteness bool, nID namespace.ID, leafHashes [][]byte, root []byte) (bool, error) {
	// check that the proof range is valid
	if proof.Start < 0 || proof.Start >= proof.End {
		return false, fmt.Errorf("proof range [proof.start=%d, proof.end=%d) is not valid: %w", proof.Start, proof.End, nmt.ErrInvalidRange)
	}

	// perform some consistency checks:
	if nID.Size() != nth.NamespaceSize() {
		return false, fmt.Errorf("namespace ID size (%d) does not match the namespace size of the NMT hasher (%d)", nID.Size(), nth.NamespaceSize())
	}
	// check that the root is valid w.r.t the NMT hasher
	if err := nth.ValidateNodeFormat(root); err != nil {
		return false, fmt.Errorf("root does not match the NMT hasher's hash format: %w", err)
	}
	// check that all the proof.nodes are valid w.r.t the NMT hasher
	for _, node := range proof.Nodes {
		if err := nth.ValidateNodeFormat(node); err != nil {
			return false, fmt.Errorf("proof nodes do not match the NMT hasher's hash format: %w", err)
		}
	}
	// check that all the leafHashes are valid w.r.t the NMT hasher
	for _, leafHash := range leafHashes {
		if err := nth.ValidateNodeFormat(leafHash); err != nil {
			return false, fmt.Errorf("leaf hash does not match the NMT hasher's hash format: %w", err)
		}
	}

	// check that the namespace of leafHashes is the same as the queried namespace, except for the case of absence proof
	if !proof.IsOfAbsence() { // in case of absence proof, the leafHash is the hash of a leaf next to the queried namespace, hence its namespace ID is not the same as the queried namespace ID
		// check the namespace of all the leaf hashes to be the same as the queried namespace
		for _, leafHash := range leafHashes {
			minNsID := nmt.MinNamespace(leafHash, nth.NamespaceSize())
			maxNsID := nmt.MaxNamespace(leafHash, nth.NamespaceSize())
			if !nID.Equal(minNsID) || !nID.Equal(maxNsID) {
				return false, fmt.Errorf("leaf hash %x does not belong to namespace %x", leafHash, nID)
			}
		}
	}

	var leafIndex uint64
	// leftSubtrees is to be populated by the subtree roots upto [0, r.Start)
	leftSubtrees := make([][]byte, 0, len(proof.Nodes))

	nodes := proof.Nodes
	for leafIndex != uint64(proof.Start) && len(nodes) > 0 {
		subtreeSize := nextSubtreeSize(leafIndex, uint64(proof.Start))
		leftSubtrees = append(leftSubtrees, nodes[0])
		nodes = nodes[1:]
		leafIndex += uint64(subtreeSize)
	}
	// rightSubtrees only contains the subtrees after r.End
	rightSubtrees := nodes

	if verifyCompleteness {
		// leftSubtrees contains the subtree roots upto [0, r.Start)
		for _, subtree := range leftSubtrees {
			leftSubTreeMax := nmt.MaxNamespace(subtree, nth.NamespaceSize())
			if nID.LessOrEqual(namespace.ID(leftSubTreeMax)) {
				return false, nmt.ErrFailedCompletenessCheck
			}
		}
		for _, subtree := range rightSubtrees {
			rightSubTreeMin := nmt.MinNamespace(subtree, nth.NamespaceSize())
			if namespace.ID(rightSubTreeMin).LessOrEqual(nID) {
				return false, nmt.ErrFailedCompletenessCheck
			}
		}
	}

	var computeRoot func(start, end int) ([]byte, error)
	// computeRoot can return error iff the HashNode function fails while calculating the root
	computeRoot = func(start, end int) ([]byte, error) {
		// reached a leaf
		if end-start == 1 {
			// if the leaf index falls within the proof range, pop and return a
			// leaf
			if proof.Start <= start && start < proof.End {
				leafHash := leafHashes[0]
				// advance leafHashes
				leafHashes = leafHashes[1:]
				return leafHash, nil
			}

			// if the leaf index  is outside the proof range, pop and return a
			// proof node (which in this case is a leaf) if present, else return
			// nil because leaf doesn't exist
			return popIfNonEmpty(&proof.Nodes), nil
		}

		// if current range does not overlap with the proof range, pop and
		// return a proof node if present, else return nil because subtree
		// doesn't exist
		if end <= proof.Start || start >= proof.End {
			return popIfNonEmpty(&proof.Nodes), nil
		}

		// Recursively get left and right subtree
		k := getNmtSplitPoint(end - start)
		left, err := computeRoot(start, start+k)
		if err != nil {
			return nil, fmt.Errorf("failed to compute subtree root [%d, %d): %w", start, start+k, err)
		}
		right, err := computeRoot(start+k, end)
		if err != nil {
			return nil, fmt.Errorf("failed to compute subtree root [%d, %d): %w", start+k, end, err)
		}

		// only right leaf/subtree can be non-existent
		if right == nil {
			return left, nil
		}
		hash, err := nth.HashNode(left, right)
		if err != nil {
			return nil, fmt.Errorf("failed to hash node: %w", err)
		}
		return hash, nil
	}

	// estimate the leaf size of the subtree containing the proof range
	proofRangeSubtreeEstimate := getNmtSplitPoint(proof.End) * 2
	if proofRangeSubtreeEstimate < 1 {
		proofRangeSubtreeEstimate = 1
	}
	rootHash, err := computeRoot(0, proofRangeSubtreeEstimate)
	if err != nil {
		return false, fmt.Errorf("failed to compute root [%d, %d): %w", 0, proofRangeSubtreeEstimate, err)
	}
	for i := 0; i < len(proof.Nodes); i++ {
		rootHash, err = nth.HashNode(rootHash, proof.Nodes[i])
		if err != nil {
			return false, fmt.Errorf("failed to hash node: %w", err)
		}
	}

	return bytes.Equal(rootHash, root), nil
}

// nextSubtreeSize returns the number of leaves of the subtree adjacent to start
// that does not overlap end.
func nextSubtreeSize(start, end uint64) int {
	// the highest left subtree
	ideal := bits.TrailingZeros64(start)
	// number of bits required to represent end-start
	max := bits.Len64(end-start) - 1
	if ideal > max {
		return 1 << uint(max)
	}
	return 1 << uint(ideal)
}

// IsOfAbsence returns true if this proof proves the absence of leaves of a
// namespace in the tree.
func (proof *NmtProof) IsOfAbsence() bool {
	return len(proof.LeafHash) > 0
}

// popIfNonEmpty pops the first element off of a slice only if the slice is
// non-empty, else returns a nil slice
func popIfNonEmpty(s *[][]byte) []byte {
	if len(*s) != 0 {
		first := (*s)[0]
		*s = (*s)[1:]
		return first
	}
	return nil
}

// getSplitPoint returns the largest power of 2 less than the length.
// Essentially, it returns the size of the left subtree in a full Merkle tree
// with a total number of leaves equal to length.
func getNmtSplitPoint(length int) int {
	if length < 1 {
		panic("Trying to split a tree with size < 1")
	}
	uLength := uint(length)
	bitlen := bits.Len(uLength)
	k := 1 << (bitlen - 1)
	if k == length {
		k >>= 1
	}
	return k
}

func (np *NmtProof) ToProto() *cmtcrypto.NmtProof {
	if np == nil {
		return nil
	}
	pb := new(cmtcrypto.NmtProof)

	pb.Start = int64(np.Start)
	pb.End = int64(np.End)
	pb.LeafHash = np.LeafHash
	pb.Nodes = np.Nodes
	pb.IsMaxNamespaceIDIgnored = np.IsMaxNamespaceIDIgnored

	return pb
}

func NmtProofFromProto(pb *cmtcrypto.NmtProof) (*NmtProof, error) {
	if pb == nil {
		return nil, errors.New("nil proof")
	}

	np := new(NmtProof)

	np.Start = int(pb.Start)
	np.End = int(pb.End)
	np.LeafHash = pb.LeafHash
	np.Nodes = pb.Nodes
	np.IsMaxNamespaceIDIgnored = pb.IsMaxNamespaceIDIgnored

	return np, nil
}

// NmtProofFromByteSlices computes inclusion proof for given items.
// proofs[0] is the proof for items[0].
func NmtProofFromByteSlices(namespaceIds []uint64, items [][]byte, txIndex int) (rootHash []byte, proofs *NmtProof) {

	nmtProof, err := GetTxNmtProof(namespaceIds, items, txIndex)
	if err != nil {
		return nil, nil
	}
	if len(nmtProof.Nodes) > 0 {
		rootHash = nmtProof.Nodes[len(nmtProof.Nodes)-1]
	}
	return rootHash, &nmtProof
}

func GetTxNmtProof(namespaceIds []uint64, txs [][]byte, index int) (NmtProof, error) {
	tree := nmt.New(sha256.New(), nmt.NamespaceIDSize(NamespaceIdSize), nmt.IgnoreMaxNamespace(true))

	for i, nid := range namespaceIds {
		namespace := binary.LittleEndian.AppendUint64([]byte{}, nid)
		leaf := append(namespace, txs[i]...)
		if err := tree.Push(leaf); err != nil {
			panic(fmt.Sprintf("unexpected error: %v", err))
		}
	}
	proof, err := tree.Prove(index)
	nmtProof := NmtProof{
		Start:                   proof.Start(),
		End:                     proof.End(),
		Nodes:                   proof.Nodes(),
		LeafHash:                proof.LeafHash(),
		IsMaxNamespaceIDIgnored: proof.IsMaxNamespaceIDIgnored(),
	}
	return nmtProof, err

}

func GenerateBlockDataNmtRootHash(namespaceIds []uint64, txs [][]byte) []byte {
	t0 := time.Now()
	tree := nmt.New(sha256.New(), nmt.NamespaceIDSize(NamespaceIdSize), nmt.IgnoreMaxNamespace(true))

	for i, nid := range namespaceIds {
		namespace := binary.BigEndian.AppendUint64([]byte{}, nid)
		leaf := append(namespace, txs[i]...)
		if err := tree.Push(leaf); err != nil {
			panic(fmt.Sprintf("unexpected error: %v", err))
		}
	}
	//
	//if err := tree.PushAll(namespaceIds, txs); err != nil {
	//	panic(fmt.Sprintf("unexpected error: %v", err))
	//}

	t1 := time.Now()

	root, err := tree.Root()
	fmt.Printf("GenerateBlockDataNmtRootHash build tree %v, root %v，txs len %d \n", t1.Sub(t0).String(), time.Now().Sub(t1).String(), len(txs))
	if err != nil {
		panic(fmt.Sprintf("unexpected error: %v", err))
	}
	return root[NamespaceIdSize*2:]
}

func ParellelGenerateBlockDataNmtRootHash(namespaceIds []uint64, txs [][]byte, taskNum ...int) []byte {
	t0 := time.Now()
	tree := nmt.NewWithHasherBuilder(sha256.New, nmt.NamespaceIDSize(NamespaceIdSize), nmt.IgnoreMaxNamespace(true))

	//for i, nid := range namespaceIds {
	//	namespace := binary.LittleEndian.AppendUint64([]byte{}, nid)
	//	leaf := append(namespace, txs[i]...)
	//	if err := tree.Push(leaf); err != nil {
	//		panic(fmt.Sprintf("unexpected error: %v", err))
	//	}
	//}

	if err := tree.PushAll(namespaceIds, txs, taskNum...); err != nil {
		panic(fmt.Sprintf("unexpected error: %v", err))
	}

	t1 := time.Now()

	root, err := tree.ParelleComputeRoot(taskNum...)
	fmt.Printf("ParellelGenerateBlockDataNmtRootHash build tree %v, root %v，txs len %d \n", t1.Sub(t0).String(), time.Now().Sub(t1).String(), len(txs))
	if err != nil {
		panic(fmt.Sprintf("unexpected error: %v", err))
	}
	return root[NamespaceIdSize*2:]
}
