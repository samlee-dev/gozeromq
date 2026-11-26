package trie

import (
	"github.com/samlee-dev/gozeromq/internal/base"
)

// GenericMtrieRmResult is the outcome of GenericMtrie.Rm.
type GenericMtrieRmResult int

const (
	GenericMtrieNotFound GenericMtrieRmResult = iota
	GenericMtrieLastValueRemoved
	GenericMtrieValuesRemain
)

// GenericMtrie is a multi-trie (prefix tree). Each
// node in the trie is a set of pointers.
//
// The method bodies are in generic_mtrie_impl.go.
type GenericMtrie[T any] struct {
	//  The set of values at this node: nil when absent.
	pipes map[*T]struct{}

	numPrefixes base.AtomicCounter

	min       uint8
	count     uint16
	liveNodes uint16
	//  nextNode is used when count == 1, nextTable when count > 1. The
	//  member that is not in use is nil.
	nextNode  *GenericMtrie[T]
	nextTable []*GenericMtrie[T]
}

// genericMtrieIter is a stack entry of the iterative trie walks.
type genericMtrieIter[T any] struct {
	node     *GenericMtrie[T]
	nextNode *GenericMtrie[T]
	//  size is kept on its own because RmValue uses it without a prefix.
	prefix              []byte
	size                int
	currentChild        uint16
	newMin              uint8
	newMax              uint8
	processedForRemoval bool
}

// NumPrefixes retrieves the number of prefixes stored in this trie (added -
// removed). Note this is a multithread safe function.
func (gm *GenericMtrie[T]) NumPrefixes() uint32 {
	return gm.numPrefixes.Get()
}
