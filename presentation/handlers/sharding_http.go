package handlers

import (
	"encoding/json"
	"errors"
	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/domain/topology"
	"io"
	"net/http"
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
		if len(auth) != 1 || req.Header.Get("Cookie") != "" || !strings.HasPrefix(auth[0], "Bearer ") || len(auth[0]) <= 7 || strings.ContainsAny(auth[0][7:], " \t\r\n") {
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
			result, err = r.Sharding().StartMigration(req.Context(), session, body)
		default:
			fail(http.StatusNotFound, "not_found")
			return
		}
		if err != nil {
			switch {
			case errors.Is(err, access.ErrForbidden), errors.Is(err, access.ErrUnauthorized):
				fail(http.StatusForbidden, "operation_denied")
			case errors.Is(err, ErrCoordinatorInvalid), errors.Is(err, topology.ErrMigrationState):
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
