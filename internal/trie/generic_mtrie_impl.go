package trie

import (
	"github.com/samlee-dev/gozeromq/internal/base"
)

// genericMtrieRealloc resizes a node table to count entries: the first
// entries are kept, the new ones are nil.
func genericMtrieRealloc[T any](table []*GenericMtrie[T], count uint16) []*GenericMtrie[T] {
	newTable := make([]*GenericMtrie[T], count)
	copy(newTable, table)
	return newTable
}

// genericMtrieErase removes value from the set and returns the number of
// elements erased.
func genericMtrieErase[T any](pipes map[*T]struct{}, value *T) int {
	if _, found := pipes[value]; !found {
		return 0
	}
	delete(pipes, value)
	return 1
}

func NewGenericMtrie[T any]() *GenericMtrie[T] {
	gm := &GenericMtrie[T]{}
	gm.CtorGenericMtrie()
	return gm
}

func (gm *GenericMtrie[T]) CtorGenericMtrie() {
	gm.pipes = nil
	gm.numPrefixes.Set(0)
	gm.min = 0
	gm.count = 0
	gm.liveNodes = 0
}

func (gm *GenericMtrie[T]) Delete() {
	gm.pipes = nil

	if gm.count == 1 {
		base.ZmqAssert(gm.nextNode != nil)
		gm.nextNode.Delete()
		gm.nextNode = nil
	} else if gm.count > 1 {
		for i := uint16(0); i != gm.count; i++ {
			if gm.nextTable[i] != nil {
				gm.nextTable[i].Delete()
				gm.nextTable[i] = nil
			}
		}
		gm.nextTable = nil
	}
}

// Add adds key to the trie. Returns true iff no entry with the same prefix
// existed before.
func (gm *GenericMtrie[T]) Add(prefix []byte, value *T) bool {
	it := gm

	for len(prefix) != 0 {
		c := prefix[0]

		if int(c) < int(it.min) || int(c) >= int(it.min)+int(it.count) {
			//  The character is out of range of currently handled
			//  characters. We have to extend the table.
			if it.count == 0 {
				it.min = c
				it.count = 1
				it.nextNode = nil
			} else if it.count == 1 {
				oldc := it.min
				oldp := it.nextNode
				if it.min < c {
					it.count = uint16(c-it.min) + 1
				} else {
					it.count = uint16(it.min-c) + 1
				}
				//  The table takes the place of the node in the union.
				it.nextNode = nil
				it.nextTable = make([]*GenericMtrie[T], it.count)
				for i := uint16(0); i != it.count; i++ {
					it.nextTable[i] = nil
				}
				it.min = min(it.min, c)
				it.nextTable[oldc-it.min] = oldp
			} else if it.min < c {
				//  The new character is above the current character range.
				oldCount := it.count
				it.count = uint16(c-it.min) + 1
				it.nextTable = genericMtrieRealloc(it.nextTable, it.count)
				for i := oldCount; i != it.count; i++ {
					it.nextTable[i] = nil
				}
			} else {
				//  The new character is below the current character range.
				oldCount := it.count
				it.count = uint16((int(it.min) + int(oldCount)) - int(c))
				it.nextTable = genericMtrieRealloc(it.nextTable, it.count)
				copy(it.nextTable[it.min-c:], it.nextTable[:oldCount])
				for i := uint16(0); i != uint16(it.min-c); i++ {
					it.nextTable[i] = nil
				}
				it.min = c
			}
		}

		//  If next node does not exist, create one.
		if it.count == 1 {
			if it.nextNode == nil {
				it.nextNode = NewGenericMtrie[T]()
				it.liveNodes++
			}

			prefix = prefix[1:]
			it = it.nextNode
		} else {
			if it.nextTable[c-it.min] == nil {
				it.nextTable[c-it.min] = NewGenericMtrie[T]()
				it.liveNodes++
			}

			prefix = prefix[1:]
			it = it.nextTable[c-it.min]
		}
	}

	//  We are at the node corresponding to the prefix. We are done.
	result := it.pipes == nil
	if it.pipes == nil {
		it.pipes = make(map[*T]struct{})

		gm.numPrefixes.Add(1)
	}
	it.pipes[value] = struct{}{}

	return result
}

// RmValue removes all entries with a specific value from the trie. The
// callOnUniq flag controls if the callback is invoked when there are no
// entries left on a prefix only (true) or on every removal (false). The arg
// argument is passed through to the callback function.
func (gm *GenericMtrie[T]) RmValue(value *T, func_ func(data []byte, arg any), arg any, callOnUniq bool) {
	//  This used to be implemented as a non-tail recursive traversal of the trie,
	//  which means remote clients controlled the depth of the recursion and the
	//  stack size.
	//  To simulate the non-tail recursion, with post-recursion changes depending on
	//  the result of the recursive call, a stack is used to re-visit the same node
	//  and operate on it again after children have been visited.
	//  A boolean is used to record whether the node had already been visited and to
	//  determine if the pre- or post- children visit actions have to be taken.
	//  In the case of a node with (N > 1) children, the node has to be re-visited
	//  N times, in the correct order after each child visit.
	var stack []genericMtrieIter[T]
	var buff []byte
	maxbuffsize := 0
	it := genericMtrieIter[T]{gm, nil, nil, 0, 0, 0, 0, false}
	stack = append(stack, it)

	for len(stack) != 0 {
		it = stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		if !it.processedForRemoval {
			//  Remove the subscription from this node.
			if it.node.pipes != nil && genericMtrieErase(it.node.pipes, value) != 0 {
				if !callOnUniq || len(it.node.pipes) == 0 {
					func_(buff[:it.size], arg)
				}

				if len(it.node.pipes) == 0 {
					it.node.pipes = nil
				}
			}

			//  Adjust the buffer.
			if it.size >= maxbuffsize {
				maxbuffsize = it.size + 256
				newBuff := make([]byte, maxbuffsize)
				copy(newBuff, buff)
				buff = newBuff
			}

			switch it.node.count {
			case 0:
				//  If there are no subnodes in the trie, we are done with this node
				//  pre-processing.
			case 1:
				{
					//  If there's one subnode (optimisation).

					buff[it.size] = it.node.min
					//  Mark this node as pre-processed and push it, so that the next
					//  visit after the operation on the child can do the removals.
					it.processedForRemoval = true
					stack = append(stack, it)
					it.size++
					next := genericMtrieIter[T]{it.node.nextNode, nil, nil, it.size, 0, 0, 0, false}
					stack = append(stack, next)
				}
			default:
				{
					//  If there are multiple subnodes.
					//  When first visiting this node, initialize the new_min/max parameters
					//  which will then be used after each child has been processed, on the
					//  post-children iterations.
					if it.currentChild == 0 {
						//  New min non-nil character in the node table after the removal
						it.newMin = uint8(int(it.node.min) + int(it.node.count) - 1)
						//  New max non-nil character in the node table after the removal
						it.newMax = it.node.min
					}

					//  Mark this node as pre-processed and push it, so that the next
					//  visit after the operation on the child can do the removals.
					buff[it.size] = uint8(int(it.node.min) + int(it.currentChild))
					it.processedForRemoval = true
					stack = append(stack, it)
					if it.node.nextTable[it.currentChild] != nil {
						next := genericMtrieIter[T]{it.node.nextTable[it.currentChild], nil, nil, it.size + 1, 0, 0, 0, false}
						stack = append(stack, next)
					}
				}
			}
		} else {
			//  Reset back for the next time, in case this node doesn't get deleted.
			//  This is done unconditionally, unlike when setting this variable to true.
			it.processedForRemoval = false

			switch it.node.count {
			case 0:
				//  If there are no subnodes in the trie, we are done with this node
				//  post-processing.
			case 1:
				//  If there's one subnode (optimisation).

				//  Prune the node if it was made redundant by the removal
				if it.node.nextNode.IsRedundant() {
					it.node.nextNode.Delete()
					it.node.nextNode = nil
					it.node.count = 0
					it.node.liveNodes--
					base.ZmqAssert(it.node.liveNodes == 0)
				}
			default:
				//  If there are multiple subnodes.
				{
					if it.node.nextTable[it.currentChild] != nil {
						//  Prune redundant nodes from the mtrie
						if it.node.nextTable[it.currentChild].IsRedundant() {
							it.node.nextTable[it.currentChild].Delete()
							it.node.nextTable[it.currentChild] = nil

							base.ZmqAssert(it.node.liveNodes > 0)
							it.node.liveNodes--
						} else {
							//  The node is not redundant, so it's a candidate for being
							//  the new min/max node.
							//
							//  We loop through the node array from left to right, so the
							//  first non-nil, non-redundant node encountered is the new
							//  minimum index. Conversely, the last non-redundant, non-nil
							//  node encountered is the new maximum index.
							if int(it.currentChild)+int(it.node.min) < int(it.newMin) {
								it.newMin = uint8(int(it.currentChild) + int(it.node.min))
							}
							if int(it.currentChild)+int(it.node.min) > int(it.newMax) {
								it.newMax = uint8(int(it.currentChild) + int(it.node.min))
							}
						}
					}

					//  If there are more children to visit, push again the current
					//  node, so that pre-processing can happen on the next child.
					//  If we are done, reset the child index so that RmValue is
					//  fully idempotent.
					it.currentChild++
					if it.currentChild >= it.node.count {
						it.currentChild = 0
					} else {
						stack = append(stack, it)
						continue
					}

					//  All children have been visited and removed if needed, and
					//  all pre- and post-visit operations have been carried.
					//  Resize/free the node table if needed.
					base.ZmqAssert(it.node.count > 1)

					//  Free the node table if it's no longer used.
					switch it.node.liveNodes {
					case 0:
						it.node.nextTable = nil
						it.node.count = 0
					case 1:
						//  Compact the node table if possible

						//  If there's only one live node in the table we can
						//  switch to using the more compact single-node
						//  representation
						base.ZmqAssert(it.newMin == it.newMax)
						base.ZmqAssert(it.newMin >= it.node.min)
						base.ZmqAssert(int(it.newMin) < int(it.node.min)+int(it.node.count))
						{
							node := it.node.nextTable[it.newMin-it.node.min]
							base.ZmqAssert(node != nil)
							it.node.nextTable = nil
							it.node.nextNode = node
						}
						it.node.count = 1
						it.node.min = it.newMin
					default:
						if it.newMin > it.node.min || int(it.newMax) < int(it.node.min)+int(it.node.count)-1 {
							base.ZmqAssert(int(it.newMax)-int(it.newMin)+1 > 1)

							oldTable := it.node.nextTable
							base.ZmqAssert(it.newMin > it.node.min || int(it.newMax) < int(it.node.min)+int(it.node.count)-1)
							base.ZmqAssert(it.newMin >= it.node.min)
							base.ZmqAssert(int(it.newMax) <= int(it.node.min)+int(it.node.count)-1)
							base.ZmqAssert(int(it.newMax)-int(it.newMin)+1 < int(it.node.count))

							it.node.count = uint16(int(it.newMax) - int(it.newMin) + 1)
							it.node.nextTable = make([]*GenericMtrie[T], it.node.count)

							copy(it.node.nextTable, oldTable[it.newMin-it.node.min:][:it.node.count])

							it.node.min = it.newMin
						}
					}
				}
			}
		}
	}
}

// Rm removes a specific entry from the trie. Returns the result of the operation.
func (gm *GenericMtrie[T]) Rm(prefix []byte, value *T) GenericMtrieRmResult {
	//  This used to be implemented as a non-tail recursive traversal of the trie,
	//  which means remote clients controlled the depth of the recursion and the
	//  stack size.
	//  To simulate the non-tail recursion, with post-recursion changes depending on
	//  the result of the recursive call, a stack is used to re-visit the same node
	//  and operate on it again after children have been visited.
	//  A boolean is used to record whether the node had already been visited and to
	//  determine if the pre- or post- children visit actions have to be taken.
	ret := GenericMtrieNotFound
	var stack []genericMtrieIter[T]
	it := genericMtrieIter[T]{gm, nil, prefix, len(prefix), 0, 0, 0, false}
	stack = append(stack, it)

	for len(stack) != 0 {
		it = stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		if !it.processedForRemoval {
			if it.size == 0 {
				if it.node.pipes == nil {
					ret = GenericMtrieNotFound
					continue
				}

				erased := genericMtrieErase(it.node.pipes, value)
				if len(it.node.pipes) == 0 {
					base.ZmqAssert(erased == 1)
					it.node.pipes = nil
					ret = GenericMtrieLastValueRemoved
					continue
				}

				if erased == 1 {
					ret = GenericMtrieValuesRemain
				} else {
					ret = GenericMtrieNotFound
				}
				continue
			}

			it.currentChild = uint16(it.prefix[0])
			if it.node.count == 0 || int(it.currentChild) < int(it.node.min) || int(it.currentChild) >= int(it.node.min)+int(it.node.count) {
				ret = GenericMtrieNotFound
				continue
			}

			if it.node.count == 1 {
				it.nextNode = it.node.nextNode
			} else {
				it.nextNode = it.node.nextTable[int(it.currentChild)-int(it.node.min)]
			}
			if it.nextNode == nil {
				ret = GenericMtrieNotFound
				continue
			}

			it.processedForRemoval = true
			stack = append(stack, it)
			next := genericMtrieIter[T]{it.nextNode, nil, it.prefix[1:], it.size - 1, 0, 0, 0, false}
			stack = append(stack, next)
		} else {
			it.processedForRemoval = false

			if it.nextNode.IsRedundant() {
				it.nextNode.Delete()
				it.nextNode = nil
				base.ZmqAssert(it.node.count > 0)

				if it.node.count == 1 {
					it.node.nextNode = nil
					it.node.count = 0
					it.node.liveNodes--
					base.ZmqAssert(it.node.liveNodes == 0)
				} else {
					it.node.nextTable[int(it.currentChild)-int(it.node.min)] = nil
					base.ZmqAssert(it.node.liveNodes > 1)
					it.node.liveNodes--

					//  Compact the table if possible
					if it.node.liveNodes == 1 {
						//  If there's only one live node in the table we can
						//  switch to using the more compact single-node
						//  representation
						var i uint16
						for i = 0; i < it.node.count; i++ {
							if it.node.nextTable[i] != nil {
								break
							}
						}

						base.ZmqAssert(i < it.node.count)
						it.node.min += uint8(i)
						it.node.count = 1
						oldp := it.node.nextTable[i]
						it.node.nextTable = nil
						it.node.nextNode = oldp
					} else if int(it.currentChild) == int(it.node.min) {
						//  We can compact the table "from the left"
						var i uint16
						for i = 1; i < it.node.count; i++ {
							if it.node.nextTable[i] != nil {
								break
							}
						}

						base.ZmqAssert(i < it.node.count)
						it.node.min += uint8(i)
						it.node.count -= i
						oldTable := it.node.nextTable
						it.node.nextTable = make([]*GenericMtrie[T], it.node.count)
						copy(it.node.nextTable, oldTable[i:][:it.node.count])
					} else if int(it.currentChild) == int(it.node.min)+int(it.node.count)-1 {
						//  We can compact the table "from the right"
						var i uint16
						for i = 1; i < it.node.count; i++ {
							if it.node.nextTable[it.node.count-1-i] != nil {
								break
							}
						}

						base.ZmqAssert(i < it.node.count)
						it.node.count -= i
						oldTable := it.node.nextTable
						it.node.nextTable = make([]*GenericMtrie[T], it.node.count)
						copy(it.node.nextTable, oldTable[:it.node.count])
					}
				}
			}
		}
	}

	if ret == GenericMtrieLastValueRemoved {
		base.ZmqAssert(gm.numPrefixes.Get() > 0)
		gm.numPrefixes.Sub(1)
	}

	return ret
}

// Match calls a callback function for all matching entries, i.e. any node
// corresponding to data or a prefix of it. The arg argument is passed
// through to the callback function.
func (gm *GenericMtrie[T]) Match(data []byte, func_ func(value *T, arg any), arg any) {
	for current := gm; current != nil; data = data[1:] {
		//  Signal the pipes attached to this node.
		if current.pipes != nil {
			for it := range current.pipes {
				func_(it, arg)
			}
		}

		//  If we are at the end of the message, there's nothing more to match.
		if len(data) == 0 {
			break
		}

		//  If there are no subnodes in the trie, return.
		if current.count == 0 {
			break
		}

		if current.count == 1 {
			//  If there's one subnode (optimisation).
			if data[0] != current.min {
				break
			}
			current = current.nextNode
		} else {
			//  If there are multiple subnodes.
			if int(data[0]) < int(current.min) || int(data[0]) >= int(current.min)+int(current.count) {
				break
			}
			current = current.nextTable[data[0]-current.min]
		}
	}
}

func (gm *GenericMtrie[T]) IsRedundant() bool {
	return gm.pipes == nil && gm.liveNodes == 0
}
