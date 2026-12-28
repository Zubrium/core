package handlers

import (
	"encoding/json"
	"errors"
	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db/repositories"
	"io"
	"net/http"
	"strconv"
	"strings"
)

// ShardingHTTP is an optional operator transport for the Core CLI. The host
// supplies the listener and TLS. Browser administration uses scoped sessions
// through Sharding instead.
func (r *Runtime) ShardingHTTP() http.Handler {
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
		session, _, err := r.Identity().Authenticate(req.Context(), auth[0][7:])
		if err != nil {
			fail(http.StatusUnauthorized, "unauthorized")
			return
		}
		var result any
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/core/sharding/resources":
			result, err = r.ResourceStatus(req.Context(), session)
		case req.Method == http.MethodGet && req.URL.Path == "/core/sharding/balancing":
			var enabled bool
			enabled, err = r.Sharding().Balancing(req.Context(), session)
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
			err = r.Sharding().SetBalancing(req.Context(), session, *enabled)
			result = map[string]bool{"enabled": *enabled}
		case req.Method == http.MethodGet && req.URL.Path == "/core/sharding/audit":
			q := req.URL.Query()
			limit, e := strconv.Atoi(q.Get("limit"))
			if e != nil || limit < 1 || limit > 100 {
				fail(http.StatusBadRequest, "invalid_request")
				return
			}
			var cursor *repositories.ShardAuditCursor
			if q.Has("at_us") || q.Has("id") {
				at, e := strconv.ParseInt(q.Get("at_us"), 10, 64)
				if e != nil || at <= 0 || len(q.Get("id")) != 32 {
					fail(http.StatusBadRequest, "invalid_request")
					return
				}
				cursor = &repositories.ShardAuditCursor{AtMicroseconds: at, ID: q.Get("id")}
			}
			result, err = r.Sharding().ShardAudit(req.Context(), session, cursor, limit)
		case req.Method == http.MethodGet && req.URL.Path == "/core/sharding/shards":
			result, err = r.Sharding().ListShards(req.Context(), session)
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
				err = r.Sharding().RegisterShard(req.Context(), session, body.ID)
			case "drain":
				err = r.Sharding().DrainShard(req.Context(), session, body.ID)
			case "detach":
				err = r.Sharding().DetachShard(req.Context(), session, body.ID)
			default:
				fail(http.StatusBadRequest, "invalid_request")
				return
			}
			result = map[string]bool{"ok": err == nil}
		case req.Method == http.MethodGet && req.URL.Path == "/core/sharding/placement":
			result, err = r.Sharding().Placement(req.Context(), session, req.URL.Query().Get("module"), req.URL.Query().Get("namespace"))
		case req.Method == http.MethodGet && req.URL.Path == "/core/sharding/migration":
			result, err = r.Sharding().Migration(req.Context(), session, req.URL.Query().Get("id"))
		case req.Method == http.MethodGet && req.URL.Path == "/core/sharding/coordinator-pools":
			result, err = r.Sharding().CoordinatorPools(req.Context(), session)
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
			var receipt WorkflowReceipt
			receipt, err = r.Sharding().StartMigration(req.Context(), session, body)
			result = struct {
				WorkflowReceipt
				MigrationID string `json:"migration_id"`
			}{receipt, MigrationID(body)}
		default:
			fail(http.StatusNotFound, "not_found")
			return
		}
		if err != nil {
			switch {
			case errors.Is(err, access.ErrForbidden), errors.Is(err, access.ErrUnauthorized):
				fail(http.StatusForbidden, "operation_denied")
			case errors.Is(err, ErrCoordinatorConflict), errors.Is(err, topology.ErrMigrationState), errors.Is(err, topology.ErrPlacementProof):
				fail(http.StatusConflict, "conflict")
			case errors.Is(err, ErrCoordinatorInvalid):
				fail(http.StatusBadRequest, "invalid_request")
			case errors.Is(err, topology.ErrStaleMap):
				fail(http.StatusConflict, "stale_placement")
			default:
				fail(http.StatusServiceUnavailable, "unavailable")
			}
			return
		}
		_ = json.NewEncoder(w).Encode(result)
	})
}
