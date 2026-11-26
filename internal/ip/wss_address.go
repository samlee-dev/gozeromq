package ip

import (
	"strconv"

	"github.com/samlee-dev/gozeromq/internal/sys"
)

// WssAddress is the address of a wss (WebSocket over TLS) endpoint.
type WssAddress struct {
	WsAddress
}

func (wa *WssAddress) CtorWssAddress() {
	wa.WsAddress.CtorWsAddress()
}

func NewWssAddress() *WssAddress {
	wa := &WssAddress{}
	wa.CtorWssAddress()
	return wa
}

// CtorWssAddressFromSockaddr initializes the address from a socket address.
func (wa *WssAddress) CtorWssAddressFromSockaddr(sa sys.Sockaddr) {
	wa.WsAddress.CtorWsAddressFromSockaddr(sa)
}

// ToString is the opposite to Resolve. It hides, and does not override,
// WsAddress.ToString: code holding a *WsAddress gets the ws:// form.
func (wa *WssAddress) ToString(addr *string) int {
	*addr = "wss://" + wa.Host() + ":" +
		strconv.Itoa(int(wa.address.Port())) + wa.Path()
	return 0
}
