package trie

import (
	"slices"

	"github.com/samlee-dev/gozeromq/internal/base"
)

// RadixTreeNode is the wrapper type for a node's data layout.
//
// There are 3 32-bit unsigned integers that act as a header. These
// integers represent the following values in this order:
//
// (1) The reference count of the key held by the node. This is 0 if
// the node doesn't hold a key.
//
// (2) The number of characters in the node's prefix. The prefix is a
// part of one or more keys in the tree, e.g. the prefix of each node
// in a trie consists of a single character.
//
// (3) The number of outgoing edges from this node.
//
// The rest of the layout consists of 3 chunks in this order:
//
// (1) The node's prefix as a sequence of one or more bytes. The root
// node always has an empty prefix, unlike other nodes in the tree.
//
// (2) The first byte of the prefix of each of this node's children.
//
// (3) The pointer to each child node.
//
// The link to each child is looked up using its index, e.g. the child
// with index 0 will have its first byte and node pointer at the start
// of the chunk of first bytes and node pointers respectively.
//
// The header fields and the three chunks are held in a radixTreeNodeData,
// with one slice per chunk, so that the child pointers stay visible to the
// garbage collector. The chunks do not overlap or shift when the node is
// resized (see Resize). A nil data pointer stands for a node without data.
type RadixTreeNode struct {
	data *radixTreeNodeData
}

// radixTreeNodeData is the data of a RadixTreeNode.
type radixTreeNodeData struct {
	refcount     uint32
	prefixLength uint32
	edgecount    uint32
	prefix       []byte
	firstBytes   []byte
	nodePointers []*radixTreeNodeData
}

// NewRadixTreeNode wraps the given node data.
func NewRadixTreeNode(data *radixTreeNodeData) RadixTreeNode {
	return RadixTreeNode{data: data}
}

func (rtn *RadixTreeNode) Refcount() uint32 {
	return rtn.data.refcount
}

func (rtn *RadixTreeNode) SetRefcount(value uint32) {
	rtn.data.refcount = value
}

func (rtn *RadixTreeNode) PrefixLength() uint32 {
	return rtn.data.prefixLength
}

func (rtn *RadixTreeNode) SetPrefixLength(value uint32) {
	rtn.data.prefixLength = value
}

func (rtn *RadixTreeNode) Edgecount() uint32 {
	return rtn.data.edgecount
}

func (rtn *RadixTreeNode) SetEdgecount(value uint32) {
	rtn.data.edgecount = value
}

func (rtn *RadixTreeNode) Prefix() []byte {
	return rtn.data.prefix
}

func (rtn *RadixTreeNode) SetPrefix(bytes []byte) {
	copy(rtn.Prefix(), bytes[:rtn.PrefixLength()])
}

func (rtn *RadixTreeNode) FirstBytes() []byte {
	return rtn.data.firstBytes
}

func (rtn *RadixTreeNode) SetFirstBytes(bytes []byte) {
	copy(rtn.FirstBytes(), bytes[:rtn.Edgecount()])
}

func (rtn *RadixTreeNode) FirstByteAt(index int) byte {
	base.ZmqAssert(index < int(rtn.Edgecount()))
	return rtn.FirstBytes()[index]
}

func (rtn *RadixTreeNode) SetFirstByteAt(index int, byte_ byte) {
	base.ZmqAssert(index < int(rtn.Edgecount()))
	rtn.FirstBytes()[index] = byte_
}

func (rtn *RadixTreeNode) NodePointers() []*radixTreeNodeData {
	return rtn.data.nodePointers
}

func (rtn *RadixTreeNode) SetNodePointers(pointers []*radixTreeNodeData) {
	copy(rtn.NodePointers(), pointers[:rtn.Edgecount()])
}

func (rtn *RadixTreeNode) NodeAt(index int) RadixTreeNode {
	base.ZmqAssert(index < int(rtn.Edgecount()))

	data := rtn.NodePointers()[index]
	return NewRadixTreeNode(data)
}

func (rtn *RadixTreeNode) SetNodeAt(index int, node RadixTreeNode) {
	base.ZmqAssert(index < int(rtn.Edgecount()))
	rtn.NodePointers()[index] = node.data
}

func (rtn *RadixTreeNode) SetEdgeAt(index int, firstByte byte, node RadixTreeNode) {
	rtn.SetFirstByteAt(index, firstByte)
	rtn.SetNodeAt(index, node)
}

// Equal reports whether both nodes refer to the same data.
func (rtn *RadixTreeNode) Equal(other RadixTreeNode) bool {
	return rtn.data == other.data
}

// NotEqual reports whether the nodes refer to different data.
func (rtn *RadixTreeNode) NotEqual(other RadixTreeNode) bool {
	return !rtn.Equal(other)
}

func (rtn *RadixTreeNode) Resize(prefixLength int, edgecount int) {
	//  Each chunk is resized on its own and keeps its leading elements:
	//  the prefix keeps its first bytes, the first bytes and the node
	//  pointers keep their first edges. The node data itself stays in
	//  place, so references to it remain valid.
	newPrefix := make([]byte, prefixLength)
	copy(newPrefix, rtn.data.prefix)
	newFirstBytes := make([]byte, edgecount)
	copy(newFirstBytes, rtn.data.firstBytes)
	newNodePointers := make([]*radixTreeNodeData, edgecount)
	copy(newNodePointers, rtn.data.nodePointers)
	rtn.data.prefix = newPrefix
	rtn.data.firstBytes = newFirstBytes
	rtn.data.nodePointers = newNodePointers
	rtn.SetPrefixLength(uint32(prefixLength))
	rtn.SetEdgecount(uint32(edgecount))
}

// radixTreeMakeNode allocates a node with the given header values.
func radixTreeMakeNode(refcount int, prefixLength int, edgecount int) RadixTreeNode {
	data := &radixTreeNodeData{
		prefix:       make([]byte, prefixLength),
		firstBytes:   make([]byte, edgecount),
		nodePointers: make([]*radixTreeNodeData, edgecount),
	}

	node := NewRadixTreeNode(data)
	node.SetRefcount(uint32(refcount))
	node.SetPrefixLength(uint32(prefixLength))
	node.SetEdgecount(uint32(edgecount))
	return node
}

// RadixTreeMatchResult is the result of RadixTree.Match.
type RadixTreeMatchResult struct {
	keyBytesMatched    int
	prefixBytesMatched int
	edgeIndex          int
	parentEdgeIndex    int
	currentNode        RadixTreeNode
	parentNode         RadixTreeNode
	grandparentNode    RadixTreeNode
}

// ----------------------------------------------------------------------

// RadixTree is a radix tree of byte-string keys with reference counts.
type RadixTree struct {
	root RadixTreeNode
	size base.AtomicCounter
}

// NewRadixTree allocates and initialises a tree.
func NewRadixTree() *RadixTree {
	rt := &RadixTree{}
	rt.CtorRadixTree()
	return rt
}

func (rt *RadixTree) CtorRadixTree() {
	rt.root = radixTreeMakeNode(0, 0, 0)
	rt.size.Set(0)
}

func radixTreeFreeNodes(node RadixTreeNode) {
	for i, count := 0, int(node.Edgecount()); i < count; i++ {
		radixTreeFreeNodes(node.NodeAt(i))
	}
	//  The node data itself is reclaimed by the garbage collector.
}

func (rt *RadixTree) Delete() {
	radixTreeFreeNodes(rt.root)
}

// NewRadixTreeMatchResult builds a RadixTreeMatchResult.
func NewRadixTreeMatchResult(keyBytesMatched int, prefixBytesMatched int, edgeIndex int, parentEdgeIndex int, current RadixTreeNode, parent RadixTreeNode, grandparent RadixTreeNode) RadixTreeMatchResult {
	return RadixTreeMatchResult{
		keyBytesMatched:    keyBytesMatched,
		prefixBytesMatched: prefixBytesMatched,
		edgeIndex:          edgeIndex,
		parentEdgeIndex:    parentEdgeIndex,
		currentNode:        current,
		parentNode:         parent,
		grandparentNode:    grandparent,
	}
}

// Match walks the tree along key and returns where the walk stopped. With
// isLookup, the walk stops at the first node holding a key that is a prefix
// of key.
func (rt *RadixTree) Match(key []byte, isLookup bool) RadixTreeMatchResult {
	keySize := len(key)

	base.ZmqAssert(key != nil)

	// Node we're currently at in the traversal and its predecessors.
	currentNode := rt.root
	parentNode := currentNode
	grandparentNode := currentNode
	// Index of the next byte to match in the key.
	keyByteIndex := 0
	// Index of the next byte to match in the current node's prefix.
	prefixByteIndex := 0
	// Index of the edge from parent to current node.
	edgeIndex := 0
	// Index of the edge from grandparent to parent.
	parentEdgeIndex := 0

	for currentNode.PrefixLength() > 0 || currentNode.Edgecount() > 0 {
		prefix := currentNode.Prefix()
		prefixLength := int(currentNode.PrefixLength())

		for prefixByteIndex = 0; prefixByteIndex < prefixLength && keyByteIndex < keySize; prefixByteIndex, keyByteIndex = prefixByteIndex+1, keyByteIndex+1 {
			if prefix[prefixByteIndex] != key[keyByteIndex] {
				break
			}
		}

		// Even if a prefix of the key matches and we're doing a
		// lookup, this means we've found a matching subscription.
		if isLookup && prefixByteIndex == prefixLength && currentNode.Refcount() > 0 {
			keyByteIndex = keySize
			break
		}

		// There was a mismatch or we've matched the whole key, so
		// there's nothing more to do.
		if prefixByteIndex != prefixLength || keyByteIndex == keySize {
			break
		}

		// We need to match the rest of the key. Check if there's an
		// outgoing edge from this node.
		nextNode := currentNode
		for i, edgecount := 0, int(currentNode.Edgecount()); i < edgecount; i++ {
			if currentNode.FirstByteAt(i) == key[keyByteIndex] {
				parentEdgeIndex = edgeIndex
				edgeIndex = i
				nextNode = currentNode.NodeAt(i)
				break
			}
		}

		if nextNode.Equal(currentNode) {
			break // No outgoing edge.
		}
		grandparentNode = parentNode
		parentNode = currentNode
		currentNode = nextNode
	}

	return NewRadixTreeMatchResult(keyByteIndex, prefixByteIndex, edgeIndex, parentEdgeIndex, currentNode, parentNode, grandparentNode)
}

// Add key to the tree. Returns true if this was a new key rather
// than a duplicate.
func (rt *RadixTree) Add(key []byte) bool {
	keySize := len(key)

	matchResult := rt.Match(key, false)
	keyBytesMatched := matchResult.keyBytesMatched
	prefixBytesMatched := matchResult.prefixBytesMatched
	edgeIndex := matchResult.edgeIndex
	currentNode := matchResult.currentNode
	parentNode := matchResult.parentNode

	if keyBytesMatched != keySize {
		// Not all characters match, we might have to split the node.
		if prefixBytesMatched == int(currentNode.PrefixLength()) {
			// The mismatch is at one of the outgoing edges, so we
			// create an edge from the current node to a new leaf node
			// that has the rest of the key as the prefix.
			keyNode := radixTreeMakeNode(1, keySize-keyBytesMatched, 0)
			keyNode.SetPrefix(key[keyBytesMatched:])

			// Reallocate for one more edge.
			currentNode.Resize(int(currentNode.PrefixLength()), int(currentNode.Edgecount())+1)

			// Make room for the new edge. We need to shift the chunk
			// of node pointers one byte to the right. Since resize()
			// increments the edgecount by 1, node_pointers() tells us the
			// destination address. The chunk of node pointers starts
			// at one byte to the left of this destination.
			//
			// Since the regions can overlap, we use memmove.
			//
			// Go: the node pointers are a slice of their own, which
			// Resize() extended keeping the existing pointers at their
			// index. The memmove has nothing to move.

			// Add an edge to the new node.
			currentNode.SetEdgeAt(int(currentNode.Edgecount())-1, key[keyBytesMatched], keyNode)

			// We need to update all pointers to the current node
			// after the call to resize().
			if currentNode.PrefixLength() == 0 {
				rt.root.data = currentNode.data
			} else {
				parentNode.SetNodeAt(edgeIndex, currentNode)
			}
			rt.size.Add(1)
			return true
		}

		// There was a mismatch, so we need to split this node.
		//
		// Create two nodes that will be reachable from the parent.
		// One node will have the rest of the characters from the key,
		// and the other node will have the rest of the characters
		// from the current node's prefix.
		keyNode := radixTreeMakeNode(1, keySize-keyBytesMatched, 0)
		splitNode := radixTreeMakeNode(int(currentNode.Refcount()), int(currentNode.PrefixLength())-prefixBytesMatched, int(currentNode.Edgecount()))

		// Copy the prefix chunks to the new nodes.
		keyNode.SetPrefix(key[keyBytesMatched:])
		splitNode.SetPrefix(currentNode.Prefix()[prefixBytesMatched:])

		// Copy the current node's edges to the new node.
		splitNode.SetFirstBytes(currentNode.FirstBytes())
		splitNode.SetNodePointers(currentNode.NodePointers())

		// Resize the current node to accommodate a prefix comprising
		// the matched characters and 2 outgoing edges to the above
		// nodes. Set the refcount to 0 since this node doesn't hold a
		// key.
		currentNode.Resize(prefixBytesMatched, 2)
		currentNode.SetRefcount(0)

		// Add links to the new nodes. We don't need to copy the
		// prefix since resize() retains it in the current node.
		currentNode.SetEdgeAt(0, keyNode.Prefix()[0], keyNode)
		currentNode.SetEdgeAt(1, splitNode.Prefix()[0], splitNode)

		rt.size.Add(1)
		parentNode.SetNodeAt(edgeIndex, currentNode)
		return true
	}

	// All characters in the key match, but we still might need to split.
	if prefixBytesMatched != int(currentNode.PrefixLength()) {
		// All characters in the key match, but not all characters
		// from the current node's prefix match.

		// Create a node that contains the rest of the characters from
		// the current node's prefix and the outgoing edges from the
		// current node.
		splitNode := radixTreeMakeNode(int(currentNode.Refcount()), int(currentNode.PrefixLength())-prefixBytesMatched, int(currentNode.Edgecount()))
		splitNode.SetPrefix(currentNode.Prefix()[prefixBytesMatched:])
		splitNode.SetFirstBytes(currentNode.FirstBytes())
		splitNode.SetNodePointers(currentNode.NodePointers())

		// Resize the current node to hold only the matched characters
		// from its prefix and one edge to the new node.
		currentNode.Resize(prefixBytesMatched, 1)

		// Add an edge to the split node and set the refcount to 1
		// since this key wasn't inserted earlier. We don't need to
		// set the prefix because the first `prefix_bytes_matched` bytes
		// in the prefix are preserved by resize().
		currentNode.SetEdgeAt(0, splitNode.Prefix()[0], splitNode)
		currentNode.SetRefcount(1)

		rt.size.Add(1)
		parentNode.SetNodeAt(edgeIndex, currentNode)
		return true
	}

	base.ZmqAssert(keyBytesMatched == keySize)
	base.ZmqAssert(prefixBytesMatched == int(currentNode.PrefixLength()))

	rt.size.Add(1)
	currentNode.SetRefcount(currentNode.Refcount() + 1)
	return currentNode.Refcount() == 1
}

// Rm removes key from the tree. Returns true if the item is actually
// removed from the tree.
func (rt *RadixTree) Rm(key []byte) bool {
	keySize := len(key)

	matchResult := rt.Match(key, false)
	keyBytesMatched := matchResult.keyBytesMatched
	prefixBytesMatched := matchResult.prefixBytesMatched
	edgeIndex := matchResult.edgeIndex
	parentEdgeIndex := matchResult.parentEdgeIndex
	currentNode := matchResult.currentNode
	parentNode := matchResult.parentNode
	grandparentNode := matchResult.grandparentNode

	if keyBytesMatched != keySize || prefixBytesMatched != int(currentNode.PrefixLength()) || currentNode.Refcount() == 0 {
		return false
	}

	currentNode.SetRefcount(currentNode.Refcount() - 1)
	rt.size.Sub(1)
	if currentNode.Refcount() > 0 {
		return false
	}

	// Don't delete the root node.
	if currentNode.Equal(rt.root) {
		return true
	}

	outgoingEdges := int(currentNode.Edgecount())
	if outgoingEdges > 1 {
		// This node can't be merged with any other node, so there's
		// nothing more to do.
		return true
	}

	if outgoingEdges == 1 {
		// Merge this node with the single child node.
		child := currentNode.NodeAt(0)

		// Make room for the child node's prefix and edges. We need to
		// keep the old prefix length since resize() will overwrite
		// it.
		oldPrefixLength := currentNode.PrefixLength()
		currentNode.Resize(int(oldPrefixLength+child.PrefixLength()), int(child.Edgecount()))

		// Append the child node's prefix to the current node.
		copy(currentNode.Prefix()[oldPrefixLength:], child.Prefix()[:child.PrefixLength()])

		// Copy the rest of child node's data to the current node.
		currentNode.SetFirstBytes(child.FirstBytes())
		currentNode.SetNodePointers(child.NodePointers())
		currentNode.SetRefcount(child.Refcount())

		parentNode.SetNodeAt(edgeIndex, currentNode)
		return true
	}

	if parentNode.Edgecount() == 2 && parentNode.Refcount() == 0 && parentNode.NotEqual(rt.root) {
		// Removing this node leaves the parent with one child.
		// If the parent doesn't hold a key or if it isn't the root,
		// we can merge it with its single child node.
		base.ZmqAssert(edgeIndex < 2)
		//  !edge_index
		otherEdgeIndex := 0
		if edgeIndex == 0 {
			otherEdgeIndex = 1
		}
		otherChild := parentNode.NodeAt(otherEdgeIndex)

		// Make room for the child node's prefix and edges. We need to
		// keep the old prefix length since resize() will overwrite
		// it.
		oldPrefixLength := parentNode.PrefixLength()
		parentNode.Resize(int(oldPrefixLength+otherChild.PrefixLength()), int(otherChild.Edgecount()))

		// Append the child node's prefix to the current node.
		copy(parentNode.Prefix()[oldPrefixLength:], otherChild.Prefix()[:otherChild.PrefixLength()])

		// Copy the rest of child node's data to the current node.
		parentNode.SetFirstBytes(otherChild.FirstBytes())
		parentNode.SetNodePointers(otherChild.NodePointers())
		parentNode.SetRefcount(otherChild.Refcount())

		grandparentNode.SetNodeAt(parentEdgeIndex, parentNode)
		return true
	}

	// This is a leaf node that doesn't leave its parent with one
	// outgoing edge. Remove the outgoing edge to this node from the
	// parent.
	base.ZmqAssert(outgoingEdges == 0)

	// Replace the edge to the current node with the last edge. An
	// edge consists of a byte and a pointer to the next node. First
	// replace the byte.
	lastIndex := int(parentNode.Edgecount()) - 1
	lastByte := parentNode.FirstByteAt(lastIndex)
	lastNode := parentNode.NodeAt(lastIndex)
	parentNode.SetEdgeAt(edgeIndex, lastByte, lastNode)

	// Move the chunk of pointers one byte to the left, effectively
	// deleting the last byte in the region of first bytes by
	// overwriting it.
	//
	// Go: the first bytes and the node pointers are separate slices, so
	// the memmove has nothing to move. The Resize() below truncates both,
	// which deletes the last first byte as well as the last pointer.

	// Shrink the parent node to the new size, which "deletes" the
	// last pointer in the chunk of node pointers.
	parentNode.Resize(int(parentNode.PrefixLength()), int(parentNode.Edgecount())-1)

	// Nothing points to this node now, so the garbage collector reclaims it.

	if parentNode.PrefixLength() == 0 {
		rt.root.data = parentNode.data
	} else {
		grandparentNode.SetNodeAt(parentEdgeIndex, parentNode)
	}
	return true
}

// Check whether particular key is in the tree.
func (rt *RadixTree) Check(key []byte) bool {
	keySize := len(key)

	if rt.root.Refcount() > 0 {
		return true
	}

	matchResult := rt.Match(key, true)
	return matchResult.keyBytesMatched == keySize && matchResult.prefixBytesMatched == int(matchResult.currentNode.PrefixLength()) && matchResult.currentNode.Refcount() > 0
}

func radixTreeVisitKeys(node RadixTreeNode, buffer *[]byte, func_ func(data []byte, arg any), arg any) {
	prefixLength := int(node.PrefixLength())
	*buffer = slices.Grow(*buffer, prefixLength)
	*buffer = append(*buffer, node.Prefix()[:prefixLength]...)

	if node.Refcount() > 0 {
		base.ZmqAssert(len(*buffer) != 0)
		func_(*buffer, arg)
	}

	for i, edgecount := 0, int(node.Edgecount()); i < edgecount; i++ {
		radixTreeVisitKeys(node.NodeAt(i), buffer, func_, arg)
	}
	*buffer = (*buffer)[:len(*buffer)-prefixLength]
}

// Apply the function supplied to each key in the tree.
func (rt *RadixTree) Apply(func_ func(data []byte, arg any), arg any) {
	if rt.root.Refcount() > 0 {
		func_(nil, arg) // Root node is always empty.
	}

	var buffer []byte
	for i := 0; i < int(rt.root.Edgecount()); i++ {
		radixTreeVisitKeys(rt.root.NodeAt(i), &buffer, func_, arg)
	}
}

// Size retrieves size of the radix tree. Note this is a multithread safe function.
func (rt *RadixTree) Size() int {
	return int(rt.size.Get())
}
