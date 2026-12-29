//go:build core_test_sources && linux

package metrics

import (
	"fmt"
	"strings"
	"testing"
)

func TestProcessStatParsesUnusualName(t *testing.T) {
	fields := []string{"R"}
	for i := 4; i <= 22; i++ {
		fields = append(fields, fmt.Sprint(i))
	}
	raw := "123 (name with ) spaces) " + strings.Join(fields, " ")
	u, s, start, err := parseStat([]byte(raw))
	if err != nil || u != 14 || s != 15 || start != 22 {
		t.Fatalf("%d %d %d %v", u, s, start, err)
	}
	for _, bad := range []string{"", "1 (x) R", "1 (x) " + strings.Replace(raw, "14", "bad", 1)} {
		if _, _, _, err = parseStat([]byte(bad)); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
}
