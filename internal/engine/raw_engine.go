package engine

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/codec"
	"github.com/samlee-dev/gozeromq/internal/core"
)

// RawEngine is the engine of raw (ZMQ_STREAM) sockets: it exchanges
// unframed data. It handles any socket with SOCK_STREAM semantics,
// e.g. TCP socket or an UNIX domain socket.
type RawEngine struct {
	StreamEngineBase
}

func NewRawEngine(fd base.Fd, options *core.Options, endpointUriPair *base.EndpointUriPair) *RawEngine {
	re := &RawEngine{}
	re.CtorRawEngine(fd, options, endpointUriPair)
	return re
}

func (re *RawEngine) CtorRawEngine(fd base.Fd, options *core.Options, endpointUriPair *base.EndpointUriPair) {
	re.StreamEngineBase.CtorStreamEngineBase(fd, options, endpointUriPair, false)
	re.SetVirtualStreamEngineBase(re)
}

func (re *RawEngine) Delete() {
	re.StreamEngineBase.Delete()
}

func (re *RawEngine) PlugInternal() {
	// no handshaking for raw sock, instantiate raw encoder and decoders
	re.encoder = codec.NewRawEncoder(re.options.OutBatchSize)

	re.decoder = codec.NewRawDecoder(re.options.InBatchSize)

	re.nextMsg = re.PullMsgFromSession
	re.processMsg = re.PushRawMsgToSession

	properties := StreamEngineBaseProperties{}
	if re.InitProperties(properties) {
		//  Compile metadata.
		base.ZmqAssert(re.metadata == nil)
		re.metadata = base.NewMetadata(properties)
	}

	if re.options.RawNotify {
		//  For raw sockets, send an initial 0-length message to the
		// application so that it knows a peer has connected.
		var connector core.Msg
		connector.Init()
		re.PushRawMsgToSession(&connector)
		connector.Close()
		re.Session().Flush()
	}

	re.SetPollin()
	re.SetPollout()
	//  Flush all the data that may have been already received downstream.
	re.InEvent()
}

func (re *RawEngine) Handshake() bool {
	return true
}

func (re *RawEngine) Error(reason core.IEngineErrorReason) {
	if re.options.RawSocket && re.options.RawNotify {
		//  For raw sockets, send a final 0-length message to the application
		//  so that it knows the peer has been disconnected.
		var terminator core.Msg
		terminator.Init()
		if err := re.PushRawMsgToSession(&terminator); err != nil {
			//  (read by StreamEngineBase.Error)
			re.err = err
		}
		terminator.Close()
	}
	re.StreamEngineBase.Error(reason)
}

func (re *RawEngine) PushRawMsgToSession(msg *core.Msg) error {
	if re.metadata != nil && re.metadata != msg.Metadata() {
		msg.SetMetadata(re.metadata)
	}
	return re.PushMsgToSession(msg)
}
