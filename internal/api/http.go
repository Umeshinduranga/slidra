package api

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/umeshinduranga/slidra/internal/algo"
)

const (
	defaultLimit    int64 = 100
	defaultWindowMs int64 = 60_000
)

// Server exposes Slidra's HTTP endpoints.
type Server struct {
	limiter *algo.FixedWindow
}

// NewServer creates a new HTTP Server backed by the given limiter.
func NewServer(limiter *algo.FixedWindow) *Server {
	return &Server{limiter: limiter}
}

// Handler returns the HTTP router for Slidra.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /check", s.handleCheck)
	return mux
}

// CheckRequest is the JSON body accepted by POST /check.
type CheckRequest struct {
	Key      string `json:"key"`
	Rule     string `json:"rule,omitempty"`
	Limit    int64  `json:"limit,omitempty"`
	WindowMs int64  `json:"window_ms,omitempty"`
}

func (s *Server) handleCheck(w http.ResponseWriter, r *http.Request) {
	var req CheckRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}

	key := strings.TrimSpace(req.Key)
	if key == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "key is required"})
		return
	}

	limit := req.Limit
	if limit == 0 {
		limit = defaultLimit
	} else if limit < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "limit must be positive"})
		return
	}

	windowMs := req.WindowMs
	if windowMs == 0 {
		windowMs = defaultWindowMs
	} else if windowMs < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "window_ms must be positive"})
		return
	}

	window := time.Duration(windowMs) * time.Millisecond
	res, err := s.limiter.Check(r.Context(), key, limit, window)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "rate limiter unavailable"})
		return
	}

	status := http.StatusOK
	if !res.Allowed {
		status = http.StatusTooManyRequests
		retryAfterSec := (res.RetryAfterMs + 999) / 1000
		if retryAfterSec < 1 {
			retryAfterSec = 1
		}
		w.Header().Set("Retry-After", strconv.FormatInt(retryAfterSec, 10))
	}

	writeJSON(w, status, res)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}