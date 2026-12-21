package engine_data

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// Revision is an opaque CAS token. The zero value requests creation.
type Revision string

func PersistentRevision(n int64) (Revision, error) {
	if n < 0 {
		return "", ErrInvalid
	}
	if n == 0 {
		return "", nil
	}
	return Revision("p:" + strconv.FormatInt(n, 10)), nil
}

func (r Revision) Persistent() (int64, bool) {
	if r == "" {
		return 0, true
	}
	if !strings.HasPrefix(string(r), "p:") {
		return 0, false
	}
	n, err := strconv.ParseInt(string(r)[2:], 10, 64)
	return n, err == nil && n > 0 && string(r) == "p:"+strconv.FormatInt(n, 10)
}

func (r Revision) Valid() bool {
	if _, ok := r.Persistent(); ok {
		return true
	}
	parts := strings.Split(string(r), ":")
	if len(parts) != 3 || parts[0] != "e" || len(parts[1]) != 32 {
		return false
	}
	for _, c := range parts[1] {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	n, err := strconv.ParseUint(parts[2], 10, 64)
	return err == nil && n > 0 && strconv.FormatUint(n, 10) == parts[2]
}

// Scan accepts only positive SQL sequence values.
func (r *Revision) Scan(value any) error {
	n, ok := value.(int64)
	if !ok || n <= 0 {
		return fmt.Errorf("invalid stored engine revision")
	}
	*r, _ = PersistentRevision(n)
	return nil
}

func (r Revision) Value() (driver.Value, error) {
	n, ok := r.Persistent()
	if !ok || n == 0 {
		return nil, ErrInvalid
	}
	return n, nil
}

func (r Revision) MarshalJSON() ([]byte, error) {
	if !r.Valid() {
		return nil, ErrInvalid
	}
	if n, ok := r.Persistent(); ok {
		return json.Marshal(n)
	}
	return json.Marshal(string(r))
}
func (r *Revision) UnmarshalJSON(b []byte) error {
	var n int64
	if err := json.Unmarshal(b, &n); err == nil && string(b) != "null" {
		v, err := PersistentRevision(n)
		if err != nil {
			return err
		}
		*r = v
		return nil
	}
	var s string
	if err := json.Unmarshal(b, &s); err != nil || !strings.HasPrefix(s, "e:") || !Revision(s).Valid() {
		return ErrInvalid
	}
	*r = Revision(s)
	return nil
}
