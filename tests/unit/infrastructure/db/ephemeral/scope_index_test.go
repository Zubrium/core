//go:build core_test_sources

package ephemeral

import (
	"fmt"
	"math/rand"
	"testing"
)

func TestScopeIndexRandomized(t *testing.T) {
	var root *keyNode
	order := rand.New(rand.NewSource(42)).Perm(10000)
	for _, n := range order {
		root = insertKey(root, fmt.Sprintf("%05d", n))
	}
	var check func(*keyNode) int
	check = func(n *keyNode) int {
		if n == nil {
			return 0
		}
		a, b := check(n.left), check(n.right)
		if a-b > 1 || b-a > 1 || n.height != 1+max(a, b) {
			t.Fatalf("unbalanced node %s: %d %d", n.key, a, b)
		}
		return n.height
	}
	check(root)
	it := newKeyIterator(root, "04999")
	for n := 5000; n < 10000; n++ {
		k, ok := it.next()
		if !ok || k != fmt.Sprintf("%05d", n) {
			t.Fatalf("seek %d: %s %v", n, k, ok)
		}
	}
	if _, ok := it.next(); ok {
		t.Fatal("unexpected key")
	}
	for _, n := range order {
		if n%2 == 0 {
			root = deleteKey(root, fmt.Sprintf("%05d", n))
		}
	}
	check(root)
	it = newKeyIterator(root, "")
	for n := 1; n < 10000; n += 2 {
		k, ok := it.next()
		if !ok || k != fmt.Sprintf("%05d", n) {
			t.Fatalf("after delete %d: %s %v", n, k, ok)
		}
	}
}
