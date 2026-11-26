package sub

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/socket/xsub"
)

// Sub is a SUB socket.
type Sub struct {
	xsub.Xsub
}

func NewSub(parent *core.Ctx, tid uint32, sid int) *Sub {
	s := &Sub{}
	s.CtorSub(parent, tid, sid)
	return s
}

func (s *Sub) CtorSub(parent *core.Ctx, tid uint32, sid int) {
	s.Xsub.CtorXsub(parent, tid, sid)
	s.SetVirtualSocketBase(s)

	s.Options.Type = base.ZMQ_SUB

	//  Switch filtering messages on (as opposed to XSUB which where the
	//  filtering is off).
	s.Options.Filter = true
}

func (s *Sub) Delete() {
	s.Xsub.Delete()
}

func (s *Sub) Xsetsockopt(option int, optval []byte) error {
	if option != base.ZMQ_SUBSCRIBE && option != base.ZMQ_UNSUBSCRIBE {
		return base.EINVAL
	}

	//  Create the subscription message.
	var msg core.Msg
	var err error
	data := optval
	if option == base.ZMQ_SUBSCRIBE {
		err = msg.InitSubscribe(data)
	} else {
		err = msg.InitCancel(data)
	}
	base.NoError(err)

	//  Pass it further on in the stack.
	err = s.Xsub.Xsend(&msg)
	return core.CloseAndReturn(&msg, err)
}

func (s *Sub) Xsend(msg *core.Msg) error {
	//  Override the XSUB's send.
	return base.ENOTSUP
}

func (s *Sub) XhasOut() bool {
	//  Override the XSUB's send.
	return false
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_SUB, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewSub(parent, tid, sid).SocketBase
	})
}
