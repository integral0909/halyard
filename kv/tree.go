package kv

import (
	"bytes"
	"hash/fnv"
)

// tree is an ordered map from keys to items, implemented as a treap. Node
// priorities come from a hash of the key, so the shape of the tree depends
// only on its keys. That keeps every replica identical and makes the
// structure deterministic under simulation. A treap also splits in
// O(log n), which is what a shard split needs.
type tree struct {
	root *node
	size int
}

type node struct {
	item        Item
	prio        uint32
	left, right *node
}

// Item is one stored key with its value and versions.
type Item struct {
	Key   []byte
	Value []byte
	// Version counts writes to the key since it was created (1 on create).
	Version uint64
	// ModIndex is the Raft log index of the last write.
	ModIndex uint64
}

func keyPrio(key []byte) uint32 {
	h := fnv.New32a()
	h.Write(key)
	return h.Sum32()
}

func (t *tree) get(key []byte) *Item {
	n := t.root
	for n != nil {
		switch c := bytes.Compare(key, n.item.Key); {
		case c < 0:
			n = n.left
		case c > 0:
			n = n.right
		default:
			return &n.item
		}
	}
	return nil
}

// put inserts or replaces an item.
func (t *tree) put(it Item) {
	if existing := t.get(it.Key); existing != nil {
		*existing = it
		return
	}
	t.root = insert(t.root, &node{item: it, prio: keyPrio(it.Key)})
	t.size++
}

func insert(t, n *node) *node {
	if t == nil {
		return n
	}
	if n.prio > t.prio {
		n.left, n.right = split(t, n.item.Key)
		return n
	}
	if bytes.Compare(n.item.Key, t.item.Key) < 0 {
		t.left = insert(t.left, n)
	} else {
		t.right = insert(t.right, n)
	}
	return t
}

// split divides t into keys < key and keys >= key.
func split(t *node, key []byte) (*node, *node) {
	if t == nil {
		return nil, nil
	}
	if bytes.Compare(t.item.Key, key) < 0 {
		l, r := split(t.right, key)
		t.right = l
		return t, r
	}
	l, r := split(t.left, key)
	t.left = r
	return l, t
}

func merge(a, b *node) *node {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	if a.prio > b.prio {
		a.right = merge(a.right, b)
		return a
	}
	b.left = merge(a, b.left)
	return b
}

func (t *tree) delete(key []byte) bool {
	var found bool
	t.root = deleteNode(t.root, key, &found)
	if found {
		t.size--
	}
	return found
}

func deleteNode(t *node, key []byte, found *bool) *node {
	if t == nil {
		return nil
	}
	switch c := bytes.Compare(key, t.item.Key); {
	case c < 0:
		t.left = deleteNode(t.left, key, found)
	case c > 0:
		t.right = deleteNode(t.right, key, found)
	default:
		*found = true
		return merge(t.left, t.right)
	}
	return t
}

// splitAt moves all keys >= key into a new tree and returns it.
func (t *tree) splitAt(key []byte) *tree {
	l, r := split(t.root, key)
	t.root = l
	right := &tree{root: r}
	right.size = count(r)
	t.size -= right.size
	return right
}

func count(n *node) int {
	if n == nil {
		return 0
	}
	return 1 + count(n.left) + count(n.right)
}

// ascend calls fn for each item with start <= key < end in order. A nil
// end means no upper bound. Iteration stops when fn returns false.
func (t *tree) ascend(start, end []byte, fn func(*Item) bool) {
	ascendNode(t.root, start, end, fn)
}

func ascendNode(n *node, start, end []byte, fn func(*Item) bool) bool {
	if n == nil {
		return true
	}
	cmpStart := bytes.Compare(n.item.Key, start)
	if cmpStart > 0 {
		if !ascendNode(n.left, start, end, fn) {
			return false
		}
	}
	if end != nil && bytes.Compare(n.item.Key, end) >= 0 {
		return false
	}
	if cmpStart >= 0 {
		if !fn(&n.item) {
			return false
		}
	}
	return ascendNode(n.right, start, end, fn)
}
