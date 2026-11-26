package base

// EndpointType tells whether an endpoint was bound, connected or neither.
type EndpointType int

const (
	EndpointTypeNone    EndpointType = iota // a connection-less endpoint
	EndpointTypeBind                        // a connection-oriented bind endpoint
	EndpointTypeConnect                     // a connection-oriented connect endpoint
)

// EndpointUriPair holds the local and remote URIs of a connection.
type EndpointUriPair struct {
	Local, Remote string
	localType     EndpointType
}

func NewEndpointUriPair(local string, remote string, localType EndpointType) EndpointUriPair {
	return EndpointUriPair{Local: local, Remote: remote, localType: localType}
}

func (eup *EndpointUriPair) Identifier() string {
	if eup.localType == EndpointTypeBind {
		return eup.Local
	}
	return eup.Remote
}

func MakeUnconnectedConnectEndpointPair(endpoint string) EndpointUriPair {
	return NewEndpointUriPair("", endpoint, EndpointTypeConnect)
}

func MakeUnconnectedBindEndpointPair(endpoint string) EndpointUriPair {
	return NewEndpointUriPair(endpoint, "", EndpointTypeBind)
}
