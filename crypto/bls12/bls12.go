// Package bls12 implements the crypto primitives used by Hotbeat using curve BLS12-381.
package bls12

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/cometbft/cometbft/crypto"
	cmtjson "github.com/cometbft/cometbft/libs/json"
	"github.com/cometbft/cometbft/libs/log"
	bls12 "github.com/kilic/bls12-381"
	"math/big"
	"sync"
)

var (
	_ crypto.PrivKey = PrivateKey{}
	_ crypto.PubKey  = PublicKey{}
)

func init() {
	cmtjson.RegisterType(PublicKey{}, PublicKeyFileType)
	cmtjson.RegisterType(PrivateKey{}, PrivateKeyFileType)
}

var ErrCombineMultiple = errors.New("must have at least two signatures")

const (
	// PrivateKeyFileType is the PEM type for a private key.
	PrivateKeyFileType = "BLS12-381 PRIVATE KEY"

	// PublicKeyFileType is the PEM type for a public key.
	PublicKeyFileType = "BLS12-381 PUBLIC KEY"

	popMetadataKey = "bls12-pop-bin"
)

var (
	domain    = []byte("BLS_SIG_BLS12381G2_XMD:SHA-256_SSWU_RO_POP_")
	domainPOP = []byte("BLS_POP_BLS12381G2_XMD:SHA-256_SSWU_RO_POP_")

	// the order r of G1
	curveOrder, _ = new(big.Int).SetString("73eda753299d7d483339d80809a1d80553bda402fffe5bfeffffffff00000001", 16)
)

// PublicKey is a bls12-381 public key.
type PublicKey struct {
	p      *bls12.PointG2
	PubKey []byte
}

func (pub PublicKey) Address() crypto.Address {
	//TODO implement me
	panic("implement me")
}

func (pub PublicKey) Bytes() []byte {
	if len(pub.PubKey) > 0 {
		return pub.PubKey
	}
	return pub.ToBytes()
}

func (pub PublicKey) VerifySignature(msg []byte, sig []byte) bool {
	//TODO implement me
	panic("implement me")
}

func (pub PublicKey) Equals(key crypto.PubKey) bool {
	//TODO implement me
	panic("implement me")
}

func (pub PublicKey) Type() string {
	return PublicKeyFileType
}

// ToBytes marshals the public key to a byte slice.
func (pub PublicKey) ToBytes() []byte {
	return bls12.NewG2().ToCompressed(pub.p)
}

// FromBytes unmarshals the public key from a byte slice.
func (pub *PublicKey) FromBytes(b []byte) (err error) {
	pub.p, err = bls12.NewG2().FromCompressed(b)
	if err != nil {
		return fmt.Errorf("bls12: failed to decompress public key: %w", err)
	}
	pub.PubKey = b
	return nil
}

// PrivateKey is a bls12-381 private key.
type PrivateKey struct {
	PriKey []byte
	p      *big.Int
}

func (priv PrivateKey) PubKey() crypto.PubKey {
	return priv.Public()
}

func (priv PrivateKey) Equals(key crypto.PrivKey) bool {
	//TODO implement me
	panic("implement me")
}

func (priv PrivateKey) Type() string {
	return PrivateKeyFileType
}

// ToBytes marshals the private key to a byte slice.
func (priv PrivateKey) ToBytes() []byte {
	return priv.p.Bytes()
}

func (priv PrivateKey) Bytes() []byte {
	return priv.p.Bytes()
}

func (priv PrivateKey) Sign(msg []byte) ([]byte, error) {
	priv.FromBytes(priv.PriKey)
	g1 := bls12.NewG1()
	point, err := g1.HashToCurve(msg, domain)
	if err != nil {
		return nil, err
	}
	// multiply the point by the secret key, storing the result in the same point variable
	g1.MulScalarBig(point, point, priv.p)
	if err != nil {
		return nil, fmt.Errorf("bls12: coreSign failed: %w", err)
	}
	bf := Bitfield{}
	bf.Add(0)
	agg := AggregateSignature{sig: *point, participants: bf}
	return agg.ToBytes(), nil
}

// FromBytes unmarshals the private key from a byte slice.
func (priv *PrivateKey) FromBytes(b []byte) {
	priv.p = new(big.Int)
	priv.p.SetBytes(b)
}

// GeneratePrivateKey generates a new private key.
func GeneratePrivateKey() (*PrivateKey, error) {
	// the private key is uniformly random integer such that 0 <= pk < r
	pk, err := rand.Int(rand.Reader, curveOrder)
	if err != nil {
		return nil, fmt.Errorf("bls12: failed to generate private key: %w", err)
	}
	priKey := &PrivateKey{
		p: pk,
	}
	priKey.PriKey = priKey.Bytes()
	return priKey, nil
}

// Public returns the public key associated with this private key.
func (priv *PrivateKey) Public() *PublicKey {
	p := &bls12.PointG2{}
	// The public key is the secret key multiplied by the generator G1
	pubKey := &PublicKey{p: bls12.NewG2().MulScalarBig(p, &bls12.G2One, priv.p)}
	pubKey.PubKey = pubKey.Bytes()
	return pubKey
}

// AggregateSignature is a bls12-381 aggregate signature. The participants field contains the IDs of the replicas that
// participated in signature creation. This allows us to build an aggregated public key to verify the signature.
type AggregateSignature struct {
	sig          bls12.PointG1
	participants Bitfield // The ids of the replicas who submitted signatures.
}

// RestoreAggregateSignature restores an existing aggregate signature. It should not be used to create new aggregate
// signatures. Use CreateThresholdSignature instead.
func RestoreAggregateSignature(sig []byte, participants Bitfield) (s *AggregateSignature, err error) {
	p, err := bls12.NewG1().FromCompressed(sig)
	if err != nil {
		return nil, fmt.Errorf("bls12: failed to restore aggregate signature: %w", err)
	}
	return &AggregateSignature{
		sig:          *p,
		participants: participants,
	}, nil
}

// RestoreAggregateSignature restores an existing aggregate signature. It should not be used to create new aggregate
// signatures. Use CreateThresholdSignature instead.
func RestoreAggregateSignatureByte(sig []byte) (s *AggregateSignature, err error) {
	signLength := sig[0]
	sign := sig[1 : 1+signLength]
	partLength := sig[1+signLength]
	partBytes := sig[2+signLength : 2+signLength+partLength]
	participants := BitfieldFromBytes(partBytes)
	p, err := bls12.NewG1().FromCompressed(sign)
	if err != nil {
		return nil, fmt.Errorf("bls12: failed to restore aggregate signature: %w", err)
	}
	return &AggregateSignature{
		sig:          *p,
		participants: participants,
	}, nil
}

// ToBytes returns a byte representation of the aggregate signature.
func (agg *AggregateSignature) ToBytes() []byte {
	if agg == nil {
		return nil
	}
	b := bls12.NewG1().ToCompressed(&agg.sig)
	var buf bytes.Buffer
	buf.Write([]byte{byte(len(b))})
	buf.Write(b)
	buf.Write([]byte{byte(len(agg.participants.Bytes()))})
	buf.Write(agg.participants.Bytes())
	return buf.Bytes()
}

// Participants returns the IDs of replicas who participated in the threshold signature.
func (agg AggregateSignature) Participants() IDSet {
	return &agg.participants
}

// Bitfield returns the bitmask.
func (agg AggregateSignature) Bitfield() Bitfield {
	return agg.participants
}

func firstParticipant(participants IDSet) ID {
	id := ID(0)
	participants.RangeWhile(func(i ID) bool {
		id = i
		return false
	})
	return id
}

type bls12Base struct {
	logger log.Logger

	mut sync.RWMutex
	// popCache caches the proof-of-possession results of popVerify for each public key.
	popCache map[string]bool
	pk       PrivateKey
}

// New returns a new instance of the BLS12 CryptoBase implementation.
func New() bls12Base {
	return bls12Base{}
}

func (bls *bls12Base) privateKey() *PrivateKey {
	return &bls.pk
}

func (bls *bls12Base) subgroupCheck(point *bls12.PointG1) bool {
	var p bls12.PointG1
	g1 := bls12.NewG1()
	g1.MulScalarBig(&p, point, curveOrder)
	return g1.IsZero(&p)
}

func (bls *bls12Base) coreSign(message []byte, domainTag []byte, pk *PrivateKey) (*bls12.PointG1, error) {
	g1 := bls12.NewG1()
	point, err := g1.HashToCurve(message, domainTag)
	if err != nil {
		return nil, err
	}
	// multiply the point by the secret key, storing the result in the same point variable
	g1.MulScalarBig(point, point, pk.p)
	return point, nil
}

func (bls *bls12Base) coreVerify(pubKey *PublicKey, message []byte, signature *bls12.PointG1, domainTag []byte) bool {
	if !bls.subgroupCheck(signature) {
		return false
	}
	g1 := bls12.NewG1()
	messagePoint, err := g1.HashToCurve(message, domainTag)
	if err != nil {
		return false
	}
	engine := bls12.NewEngine()
	engine.AddPairInv(signature, &bls12.G2One)
	engine.AddPair(messagePoint, pubKey.p)
	return engine.Result().IsOne()
}

// Sign creates a cryptographic signature of the given messsage.
func (bls *bls12Base) Sign(message []byte, id ID, pk *PrivateKey) (signature *AggregateSignature, err error) {
	p, err := bls.coreSign(message, domain, pk)
	if err != nil {
		return nil, fmt.Errorf("bls12: coreSign failed: %w", err)
	}
	bf := Bitfield{}
	bf.Add(id)
	return &AggregateSignature{sig: *p, participants: bf}, nil
}

func (bls *bls12Base) popVerify(pubKey *PublicKey, proof *bls12.PointG1) bool {
	return bls.coreVerify(pubKey, pubKey.ToBytes(), proof, domainPOP)
}

func (bls *bls12Base) coreAggregateVerify(publicKeys []*PublicKey, messages [][]byte, signature *bls12.PointG1) bool {
	n := len(publicKeys)
	// validate input
	if n != len(messages) {
		return false
	}

	// precondition n >= 1
	if n < 1 {
		return false
	}

	if !bls.subgroupCheck(signature) {
		return false
	}

	engine := bls12.NewEngine()

	for i := 0; i < n; i++ {
		q, err := engine.G1.HashToCurve(messages[i], domain)
		if err != nil {
			return false
		}
		engine.AddPair(q, publicKeys[i].p)
	}

	engine.AddPairInv(signature, &bls12.G2One)
	return engine.Result().IsOne()
}

func (bls *bls12Base) aggregateVerify(publicKeys []*PublicKey, messages [][]byte, signature *bls12.PointG1) bool {
	set := make(map[string]struct{})
	for _, m := range messages {
		set[string(m)] = struct{}{}
	}
	return len(messages) == len(set) && bls.coreAggregateVerify(publicKeys, messages, signature)
}

func (bls *bls12Base) fastAggregateVerify(publicKeys []*PublicKey, message []byte, signature *bls12.PointG1) bool {
	engine := bls12.NewEngine()
	var aggregate bls12.PointG2
	for _, pk := range publicKeys {
		engine.G2.Add(&aggregate, &aggregate, pk.p)
	}
	return bls.coreVerify(&PublicKey{p: &aggregate}, message, signature, domain)
}

// Combine combines multiple signatures into a single signature.
func (bls *bls12Base) Combine(signatures ...AggregateSignature) (combined *AggregateSignature, err error) {
	if len(signatures) < 2 {
		return nil, ErrCombineMultiple
	}

	g1 := bls12.NewG1()
	agg := bls12.PointG1{}
	var participants Bitfield
	for _, sig1 := range signatures {
		g1.Add(&agg, &agg, &sig1.sig)
	}
	return &AggregateSignature{sig: agg, participants: participants}, nil
}

// Verify verifies the given quorum signature against the message.
func (bls *bls12Base) VerifyOne(s AggregateSignature, message []byte, pubKey [][]byte) bool {
	n := len(pubKey)

	if n == 1 {
		blsPublicKey := PublicKey{}
		blsPublicKey.FromBytes(pubKey[0])
		if message == nil {
			println("==========", "message is nil")
		} else {
			println("==========", "message ", hex.EncodeToString(message))
		}
		if s.ToBytes() == nil {
			println("==========", "sign is nil")
		} else {
			println("==========", "sign ", hex.EncodeToString(s.ToBytes()))
		}

		if pubKey == nil || pubKey[0] == nil {
			println("==========", "pubkey is nil")
		} else {
			println("==========", "pubkey ", hex.EncodeToString(pubKey[0]))
		}
		return bls.coreVerify(&blsPublicKey, message, &s.sig, domain)
	}

	// else if l > 1:
	pks := make([]*PublicKey, 0, n)
	for _, publicKey := range pubKey {
		blsPublicKey := PublicKey{}
		blsPublicKey.FromBytes(publicKey)
		pks = append(pks, &blsPublicKey)
	}

	return bls.fastAggregateVerify(pks, message, &s.sig)
}
