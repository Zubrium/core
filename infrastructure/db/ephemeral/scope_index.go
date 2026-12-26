package ephemeral

// keyNode is an AVL index of record keys within one scope.
type keyNode struct {
	key         string
	height      int
	left, right *keyNode
}

func height(n *keyNode) int {
	if n == nil {
		return 0
	}
	return n.height
}
func update(n *keyNode) {
	n.height = 1 + max(height(n.left), height(n.right))
}
func rotateRight(n *keyNode) *keyNode {
	root := n.left
	n.left = root.right
	root.right = n
	update(n)
	update(root)
	return root
}
func rotateLeft(n *keyNode) *keyNode {
	root := n.right
	n.right = root.left
	root.left = n
	update(n)
	update(root)
	return root
}
func balance(n *keyNode) *keyNode {
	if n == nil {
		return nil
	}
	update(n)
	if height(n.left)-height(n.right) > 1 {
		if height(n.left.left) < height(n.left.right) {
			n.left = rotateLeft(n.left)
		}
		return rotateRight(n)
	}
	if height(n.right)-height(n.left) > 1 {
		if height(n.right.right) < height(n.right.left) {
			n.right = rotateRight(n.right)
		}
		return rotateLeft(n)
	}
	return n
}
func insertKey(n *keyNode, key string) *keyNode {
	if n == nil {
		return &keyNode{key: key, height: 1}
	}
	if key < n.key {
		n.left = insertKey(n.left, key)
	} else if key > n.key {
		n.right = insertKey(n.right, key)
	}
	return balance(n)
}
func deleteKey(n *keyNode, key string) *keyNode {
	if n == nil {
		return nil
	}
	if key < n.key {
		n.left = deleteKey(n.left, key)
	} else if key > n.key {
		n.right = deleteKey(n.right, key)
	} else {
		if n.left == nil {
			return n.right
		}
		if n.right == nil {
			return n.left
		}
		next := n.right
		for next.left != nil {
			next = next.left
		}
		n.key = next.key
		n.right = deleteKey(n.right, next.key)
	}
	return balance(n)
}

// keyIterator starts strictly after the supplied cursor.
type keyIterator struct{ stack []*keyNode }

func newKeyIterator(n *keyNode, after string) *keyIterator {
	it := &keyIterator{}
	for n != nil {
		if n.key > after {
			it.stack = append(it.stack, n)
			n = n.left
		} else {
			n = n.right
		}
	}
	return it
}
func (it *keyIterator) next() (string, bool) {
	if len(it.stack) == 0 {
		return "", false
	}
	n := it.stack[len(it.stack)-1]
	it.stack = it.stack[:len(it.stack)-1]
	for child := n.right; child != nil; child = child.left {
		it.stack = append(it.stack, child)
	}
	return n.key, true
}
