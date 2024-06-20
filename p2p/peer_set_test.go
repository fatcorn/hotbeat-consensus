package p2p

import (
	"github.com/cometbft/cometbft/crypto/ed25519"
	"github.com/cometbft/cometbft/libs/service"
	"net"
)

// mockPeer for testing the PeerSet
type mockPeer struct {
	service.BaseService
	ip net.IP
	id ID
}

func (mp *mockPeer) FlushStop()               { mp.Stop() } //nolint:errcheck // ignore error
func (mp *mockPeer) TrySend(Envelope) bool    { return true }
func (mp *mockPeer) Send(Envelope) bool       { return true }
func (mp *mockPeer) NodeInfo() NodeInfo       { return DefaultNodeInfo{} }
func (mp *mockPeer) Status() ConnectionStatus { return ConnectionStatus{} }
func (mp *mockPeer) ID() ID                   { return mp.id }
func (mp *mockPeer) IsOutbound() bool         { return false }
func (mp *mockPeer) IsPersistent() bool       { return true }
func (mp *mockPeer) Get(s string) interface{} { return s }
func (mp *mockPeer) Set(string, interface{})  {}
func (mp *mockPeer) RemoteIP() net.IP         { return mp.ip }
func (mp *mockPeer) SocketAddr() *NetAddress  { return nil }
func (mp *mockPeer) RemoteAddr() net.Addr     { return &net.TCPAddr{IP: mp.ip, Port: 8800} }
func (mp *mockPeer) CloseConn() error         { return nil }
func (mp *mockPeer) SetRemovalFailed()        {}
func (mp *mockPeer) GetRemovalFailed() bool   { return false }

// Returns a mock peer
func newMockPeer(ip net.IP) *mockPeer {
	if ip == nil {
		ip = net.IP{127, 0, 0, 1}
	}
	nodeKey := NodeKey{PrivKey: ed25519.GenPrivKey()}
	return &mockPeer{
		ip: ip,
		id: nodeKey.ID(),
	}
}
