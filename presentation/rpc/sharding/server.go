package sharding

import (
	"encoding/json"

	"context"
	"github.com/Zubrium/core/v3/domain/topology"
	"io"
	"net/http"
	"strconv"
	"strings"
)

// ShardingHTTP is an optional operator transport for the Core CLI. The host
// supplies the listener and TLS. Browser administration uses scoped sessions
// through Sharding instead.
type MigrationRequest struct {
	Module         string `json:"module"`
	Namespace      string `json:"namespace"`
	Partition      uint32 `json:"partition"`
	Generation     int64  `json:"generation"`
	Source         string `json:"source"`
	Target         string `json:"target"`
	IdempotencyKey string `json:"idempotency_key"`
}
type Backend[S any] struct {
	Authenticate   func(context.Context, string) (S, error)
	Resources      func(context.Context, S) (any, error)
	Balancing      func(context.Context, S) (bool, error)
	SetBalancing   func(context.Context, S, bool) error
	Audit          func(context.Context, S, *ShardAuditCursor, int) (any, error)
	List           func(context.Context, S) (any, error)
	ShardAction    func(context.Context, S, string, string) error
	Placement      func(context.Context, S, string, string) (any, error)
	Migration      func(context.Context, S, string) (any, error)
	Pools          func(context.Context, S) (any, error)
	StartMigration func(context.Context, S, MigrationRequest) (any, string, error)
	Failure        func(error) (int, string)
}
type ShardAuditCursor struct {
	AtMicroseconds int64
	ID             string
}

func New[S any](r Backend[S]) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		fail := func(status int, code string) {
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": code})
		}
		auth := req.Header.Values("Authorization")
		if len(auth) != 1 || len(req.Header.Values("Cookie")) != 0 || !strings.HasPrefix(auth[0], "Bearer ") || len(auth[0]) <= 7 || strings.ContainsAny(auth[0][7:], " \t\r\n") {
			fail(http.StatusUnauthorized, "unauthorized")
			return
		}
		session, err := r.Authenticate(req.Context(), auth[0][7:])
		if err != nil {
			fail(http.StatusUnauthorized, "unauthorized")
			return
		}
		var result any
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/core/sharding/resources":
			result, err = r.Resources(req.Context(), session)
		case req.Method == http.MethodGet && req.URL.Path == "/core/sharding/balancing":
			var enabled bool
			enabled, err = r.Balancing(req.Context(), session)
			result = map[string]bool{"enabled": enabled}
		case req.Method == http.MethodPost && req.URL.Path == "/core/sharding/balancing":
			if req.Header.Get("Content-Type") != "application/json" {
				fail(http.StatusUnsupportedMediaType, "content_type")
				return
			}
			decoder := json.NewDecoder(http.MaxBytesReader(w, req.Body, 1024))
			var enabled *bool
			open, e := decoder.Token()
			key, keyErr := decoder.Token()
			if e != nil || keyErr != nil || open != json.Delim('{') || key != "enabled" || decoder.Decode(&enabled) != nil || enabled == nil || decoder.More() {
				fail(http.StatusBadRequest, "invalid_request")
				return
			}
			closeToken, e := decoder.Token()
			if e != nil || closeToken != json.Delim('}') || decoder.Decode(new(any)) != io.EOF {
				fail(http.StatusBadRequest, "invalid_request")
				return
			}
			err = r.SetBalancing(req.Context(), session, *enabled)
			result = map[string]bool{"enabled": *enabled}
		case req.Method == http.MethodGet && req.URL.Path == "/core/sharding/audit":
			q := req.URL.Query()
			limit, e := strconv.Atoi(q.Get("limit"))
			if e != nil || limit < 1 || limit > 100 {
				fail(http.StatusBadRequest, "invalid_request")
				return
			}
			var cursor *ShardAuditCursor
			if q.Has("at_us") || q.Has("id") {
				at, e := strconv.ParseInt(q.Get("at_us"), 10, 64)
				if e != nil || at <= 0 || len(q.Get("id")) != 32 {
					fail(http.StatusBadRequest, "invalid_request")
					return
				}
				cursor = &ShardAuditCursor{AtMicroseconds: at, ID: q.Get("id")}
			}
			result, err = r.Audit(req.Context(), session, cursor, limit)
		case req.Method == http.MethodGet && req.URL.Path == "/core/sharding/shards":
			result, err = r.List(req.Context(), session)
		case req.Method == http.MethodPost && req.URL.Path == "/core/sharding/shards":
			if req.Header.Get("Content-Type") != "application/json" {
				fail(http.StatusUnsupportedMediaType, "content_type")
				return
			}
			var body struct {
				ID     string `json:"id"`
				Action string `json:"action"`
			}
			decoder := json.NewDecoder(http.MaxBytesReader(w, req.Body, 1024))
			decoder.DisallowUnknownFields()
			if decoder.Decode(&body) != nil || decoder.Decode(new(any)) != io.EOF || !topology.ValidShardID(body.ID) {
				fail(http.StatusBadRequest, "invalid_request")
				return
			}
			switch body.Action {
			case "register":
				err = r.ShardAction(req.Context(), session, body.Action, body.ID)
			case "drain":
				err = r.ShardAction(req.Context(), session, body.Action, body.ID)
			case "detach":
				err = r.ShardAction(req.Context(), session, body.Action, body.ID)
			default:
				fail(http.StatusBadRequest, "invalid_request")
				return
			}
			result = map[string]bool{"ok": err == nil}
		case req.Method == http.MethodGet && req.URL.Path == "/core/sharding/placement":
			result, err = r.Placement(req.Context(), session, req.URL.Query().Get("module"), req.URL.Query().Get("namespace"))
		case req.Method == http.MethodGet && req.URL.Path == "/core/sharding/migration":
			result, err = r.Migration(req.Context(), session, req.URL.Query().Get("id"))
		case req.Method == http.MethodGet && req.URL.Path == "/core/sharding/coordinator-pools":
			result, err = r.Pools(req.Context(), session)
		case req.Method == http.MethodPost && req.URL.Path == "/core/sharding/migrations":
			if req.Header.Get("Content-Type") != "application/json" {
				fail(http.StatusUnsupportedMediaType, "content_type")
				return
			}
			var body MigrationRequest
			decoder := json.NewDecoder(http.MaxBytesReader(w, req.Body, 8192))
			decoder.DisallowUnknownFields()
			if decoder.Decode(&body) != nil || decoder.Decode(new(any)) != io.EOF {
				fail(http.StatusBadRequest, "invalid_request")
				return
			}
			receipt, id, e := r.StartMigration(req.Context(), session, body)
			err = e
			encoded, encodeErr := json.Marshal(receipt)
			var fields map[string]any
			if encodeErr != nil || json.Unmarshal(encoded, &fields) != nil || fields == nil {
				fail(http.StatusServiceUnavailable, "unavailable")
				return
			}
			fields["migration_id"] = id
			result = fields
		default:
			fail(http.StatusNotFound, "not_found")
			return
		}
		if err != nil {
			status, code := r.Failure(err)
			fail(status, code)
			return
		}
		_ = json.NewEncoder(w).Encode(result)
	})
}
