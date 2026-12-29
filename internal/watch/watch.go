// Package watch serves one page that shows a cluster as it is split: who has
// which slots, how much each shard does, and how long the clients wait.
package watch

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"planarian/internal/agent"
	"planarian/internal/judge"
	"planarian/internal/operate"
	"planarian/internal/slots"
)

//go:embed page.html
var page []byte

// Server is the page and what feeds it.
type Server struct {
	Operator *operate.Operator
	// Live is the run of the judge's clients, whose waits the page shows.
	Live *judge.Live
	// To is the worker that new shards are sent to; they stay when it is empty.
	To string

	mu       sync.Mutex
	last     map[string]sample
	busy     bool
	news     []News
	requests int
	faults   int
	judged   bool
}

type sample struct {
	at       time.Time
	requests uint64
}

// News is something the page writes into its timeline.
type News struct {
	At   int64  `json:"at"`
	What string `json:"what"`
	// Mark: it is worth a line across the charts.
	Mark bool `json:"mark"`
}

type shardView struct {
	Name    string   `json:"name"`
	Machine string   `json:"machine"`
	Address string   `json:"address"`
	Worker  string   `json:"worker"`
	Role    string   `json:"role"`
	Spans   [][2]int `json:"spans"`
	Slots   int      `json:"slots"`
	Rate    float64  `json:"rate"`
	Keys    int64    `json:"keys"`
	Memory  int64    `json:"memory"`
}

type view struct {
	At     int64       `json:"at"`
	Shards []shardView `json:"shards"`
	// Waits is the longest that a request waited in each step since the last
	// look, in milliseconds.
	Waits    []float64 `json:"waits"`
	Step     int64     `json:"stepMillis"`
	News     []News    `json:"news"`
	Requests int       `json:"requests"`
	Faults   int       `json:"faults"`
	Judged   bool      `json:"judged"`
	Busy     bool      `json:"busy"`
}

const (
	tick = 200 * time.Millisecond
	step = 100 * time.Millisecond
)

// Serve listens on a loopback address until the context ends.
func (s *Server) Serve(ctx context.Context, at string) error {
	host, _, err := net.SplitHostPort(at)
	if err != nil {
		return err
	}
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("the page can split shards and asks nobody who they are, so it is served on a loopback address only, not on %s", at)
	}
	s.last = map[string]sample{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; img-src data:")
		_, _ = w.Write(page)
	})
	mux.HandleFunc("GET /events", s.events)
	mux.HandleFunc("POST /split", s.split)
	server := &http.Server{Addr: at, ReadHeaderTimeout: 5 * time.Second, Handler: guarded(mux)}
	context.AfterFunc(ctx, func() { _ = server.Close() })
	go s.judging(ctx)
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// guarded turns away a page of another site that has the browser ask here.
func guarded(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.Host)
		if err != nil {
			host = r.Host
		}
		if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			http.Error(w, "not here", http.StatusForbidden)
			return
		}
		if r.Method == http.MethodPost && r.Header.Get("X-Planarian") != "page" {
			http.Error(w, "only the page asks for this", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// Tell writes into the timeline.
func (s *Server) Tell(what string, mark bool) {
	s.mu.Lock()
	s.news = append(s.news, News{time.Now().UnixMilli(), what, mark})
	if len(s.news) > 60 {
		s.news = s.news[len(s.news)-60:]
	}
	s.mu.Unlock()
}

func (s *Server) judging(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
			requests, faults := s.Live.Judge()
			s.mu.Lock()
			s.requests, s.faults, s.judged = requests, len(faults), true
			s.mu.Unlock()
		}
	}
}

func (s *Server) split(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	if s.busy {
		s.mu.Unlock()
		http.Error(w, "a split is under way", http.StatusConflict)
		return
	}
	s.busy = true
	s.mu.Unlock()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		operator := *s.Operator
		operator.Say = func(format string, words ...any) { s.Tell(fmt.Sprintf(format, words...), false) }
		s.Tell("split "+r.URL.Query().Get("shard"), true)
		report, err := operator.Split(ctx, r.URL.Query().Get("shard"), slots.Set{}, s.To)
		switch {
		case err != nil:
			s.Tell("not split: "+err.Error(), true)
		default:
			s.Tell(fmt.Sprintf("%s has its slots", report.Name), true)
		}
		s.mu.Lock()
		s.busy = false
		s.mu.Unlock()
	}()
	w.WriteHeader(http.StatusAccepted)
}

func (s *Server) look(ctx context.Context) ([]shardView, error) {
	shards, err := s.Operator.Shards(ctx)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []shardView
	for _, one := range shards {
		if one.Error != "" || one.Name() == "" {
			continue
		}
		v := shardView{
			Name: one.Name(), Machine: one.Machine.ID, Address: one.Machine.Address, Worker: one.Machine.On,
			Role: string(one.Status.Role), Slots: one.Status.Owns.Len(), Keys: one.Status.Keys, Memory: one.Status.Memory,
		}
		for _, span := range one.Status.Owns.Spans() {
			v.Spans = append(v.Spans, [2]int{int(span.First), int(span.Last)})
		}
		before, known := s.last[one.Machine.ID]
		if known && one.Status.Requests >= before.requests && now.Sub(before.at) > 0 {
			v.Rate = float64(one.Status.Requests-before.requests) / now.Sub(before.at).Seconds()
		}
		s.last[one.Machine.ID] = sample{now, one.Status.Requests}
		if one.Status.Role != agent.OwnerRole && one.Status.Role != agent.FollowingRole && one.Status.Role != agent.Frozen {
			continue
		}
		out = append(out, v)
	}
	return out, nil
}

func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "no stream", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	var seen int64
	told := 0
	_, from := s.Live.Since(1 << 62)
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		shards, err := s.look(ctx)
		cancel()
		if err != nil {
			continue
		}
		ops, now := s.Live.Since(from)
		steps := max(int(time.Duration(now-from)/step), 1)
		v := view{At: time.Now().UnixMilli(), Shards: shards, Waits: make([]float64, steps), Step: step.Milliseconds()}
		for _, op := range ops {
			end := min(op.End, now)
			at := min(max(int(time.Duration(end-from)/step), 0), steps-1)
			v.Waits[at] = max(v.Waits[at], float64(end-op.Start)/1e6)
		}
		from = now
		s.mu.Lock()
		for i := len(s.news) - 1; i >= 0 && s.news[i].At > seen; i-- {
			v.News = append([]News{s.news[i]}, v.News...)
		}
		if n := len(s.news); n > 0 {
			seen = s.news[n-1].At
		}
		v.Requests, v.Faults, v.Judged, v.Busy = s.requests, s.faults, s.judged, s.busy
		s.mu.Unlock()
		told++
		data, _ := json.Marshal(v)
		if _, err := fmt.Fprintf(w, "id: %d\ndata: %s\n\n", told, data); err != nil {
			return
		}
		flusher.Flush()
	}
}
