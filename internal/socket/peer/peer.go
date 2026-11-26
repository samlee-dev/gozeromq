package peer

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/socket/server"
)

// Peer is a PEER socket.
type Peer struct {
	server.Server

	peerLastRoutingId uint32
}

func NewPeer(parent *core.Ctx, tid uint32, sid int) *Peer {
	p := &Peer{}
	p.CtorPeer(parent, tid, sid)
	return p
}

func (p *Peer) CtorPeer(parent *core.Ctx, tid uint32, sid int) {
	p.Server.CtorServer(parent, tid, sid)
	p.SetVirtualSocketBase(p)

	p.Options.Type = base.ZMQ_PEER
	p.Options.CanSendHelloMsg = true
	p.Options.CanRecvDisconnectMsg = true
	p.Options.CanRecvHiccupMsg = true
}

// ConnectPeer returns the routing id of the new peer, 0 and an error on
// failure.
func (p *Peer) ConnectPeer(endpointUri string) (uint32, error) {
	p.Sync.Lock()
	defer p.Sync.Unlock()

	// connect_peer cannot work with immediate enabled
	if p.Options.Immediate == 1 {
		return 0, base.EFAULT
	}

	if err := p.SocketBase.ConnectInternal(endpointUri); err != nil {
		return 0, err
	}

	return p.peerLastRoutingId, nil
}

//  Overrides of functions from SocketBase.

func (p *Peer) XattachPipe(pipe *core.Pipe, subscribeToAll bool, locallyInitiated bool) {
	p.Server.XattachPipe(pipe, subscribeToAll, locallyInitiated)
	p.peerLastRoutingId = pipe.ServerSocketRoutingId()
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_PEER, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewPeer(parent, tid, sid).SocketBase
	})
}
