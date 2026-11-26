package base

// MetadataDict maps property names to values.
type MetadataDict = map[string]string

// Metadata is a reference-counted set of message properties.
type Metadata struct {
	//  Reference counter.
	refCnt AtomicCounter

	//  Dictionary holding metadata.
	dict MetadataDict
}

func NewMetadata(dict MetadataDict) *Metadata {
	m := &Metadata{}
	m.refCnt.Set(1)
	m.dict = make(MetadataDict, len(dict))
	for k, v := range dict {
		m.dict[k] = v
	}
	return m
}

// Get returns the property value, or false if the property is not found.
func (m *Metadata) Get(property string) (string, bool) {
	it, ok := m.dict[property]
	if !ok {
		/** \todo remove this when support for the deprecated name "Identity" is dropped */
		if property == "Identity" {
			return m.Get(ZMQ_MSG_PROPERTY_ROUTING_ID)
		}

		return "", false
	}
	return it, true
}

func (m *Metadata) AddRef() {
	m.refCnt.Add(1)
}

// DropRef drops reference. Returns true iff the reference counter drops to
// zero.
func (m *Metadata) DropRef() bool {
	return !m.refCnt.Sub(1)
}
