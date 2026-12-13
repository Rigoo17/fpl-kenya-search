package main

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	leagueID    = 131 // the "Kenya" classic league, so everyone in it is a Kenyan player
	standingURL = "https://fantasy.premierleague.com/api/leagues-classic/%d/standings/?page_standings=%d"
	maxPages    = 7650 // safety cap so we never loop forever

	batchSize    = 200              // pages per batch
	workers      = 20               // concurrent HTTP requests per batch (lower this if you get 429s)
	maxRetries   = 3                // retries per page
	refreshEvery = 24 * time.Hour   // how often to rebuild the data after a full load
)

// Player is one row of the standings.
type Player struct {
	Entry      int    `json:"entry"`
	EntryName  string `json:"entry_name"`
	PlayerName string `json:"player_name"`
	Rank       int    `json:"rank"`
	LastRank   int    `json:"last_rank"`
	EventTotal int    `json:"event_total"`
	Total      int    `json:"total"`

	// pre-lowercased copies so searching is fast (unexported, so not in JSON)
	entryLower  string
	playerLower string
}

type standingsResponse struct {
	Standings struct {
		HasNext bool     `json:"has_next"`
		Page    int      `json:"page"`
		Results []Player `json:"results"`
	} `json:"standings"`
}

type pageResult struct {
	page int
	res  *standingsResponse
	err  error
}

// ---- in-memory store that is filled as pages arrive ----

type store struct {
	mu          sync.RWMutex
	players     []Player
	pagesLoaded int
	pagesFailed int
	complete    bool
}

func (s *store) add(ps []Player) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range ps {
		p.entryLower = strings.ToLower(p.EntryName)
		p.playerLower = strings.ToLower(p.PlayerName)
		s.players = append(s.players, p)
	}
	s.pagesLoaded++
}

func (s *store) markFailed() {
	s.mu.Lock()
	s.pagesFailed++
	s.mu.Unlock()
}

func (s *store) markComplete() {
	s.mu.Lock()
	s.complete = true
	s.mu.Unlock()
}

// current is the store the API reads from. It is swapped atomically on refresh.
var current atomic.Pointer[store]

var httpClient = &http.Client{
	Timeout: 15 * time.Second,
	Transport: &http.Transport{
		MaxIdleConns:        workers * 2,
		MaxIdleConnsPerHost: workers * 2,
		IdleConnTimeout:     90 * time.Second,
	},
}

// ---- fetching ----

func fetchPage(page int) (*standingsResponse, error) {
	url := fmt.Sprintf(standingURL, leagueID, page)
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (fpl-kenya-api)")

	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("FPL API returned status %d for page %d", resp.StatusCode, page)
	}

	var out standingsResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

func fetchWithRetry(page int) (*standingsResponse, error) {
	var err error
	for attempt := 0; attempt < maxRetries; attempt++ {
		var res *standingsResponse
		res, err = fetchPage(page)
		if err == nil {
			return res, nil
		}
		time.Sleep(time.Duration(attempt+1) * 500 * time.Millisecond)
	}
	return nil, err
}

// loadBatch fetches pages [start, end] concurrently using a worker pool.
// Results travel over a channel and are written into the store as they arrive.
// It returns true if the last page of the league was reached.
func loadBatch(s *store, start, end int) bool {
	jobs := make(chan int)
	results := make(chan pageResult)

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for p := range jobs {
				res, err := fetchWithRetry(p)
				results <- pageResult{page: p, res: res, err: err}
			}
		}()
	}

	// producer: feed page numbers to the workers
	go func() {
		for p := start; p <= end; p++ {
			jobs <- p
		}
		close(jobs)
	}()

	// close results once every worker is done
	go func() {
		wg.Wait()
		close(results)
	}()

	// collector (this goroutine): stream results into memory
	lastReached := false
	for r := range results {
		if r.err != nil {
			log.Printf("page %d failed: %v", r.page, r.err)
			s.markFailed()
			continue
		}
		s.add(r.res.Standings.Results)
		if !r.res.Standings.HasNext {
			lastReached = true
		}
	}
	return lastReached
}

// loadInto fills a store batch by batch (200 pages at a time).
func loadInto(s *store) {
	started := time.Now()
	for start := 1; start <= maxPages; start += batchSize {
		end := min(start+batchSize-1, maxPages)
		last := loadBatch(s, start, end)

		s.mu.RLock()
		log.Printf("batch %d-%d done: %d pages, %d players loaded", start, end, s.pagesLoaded, len(s.players))
		s.mu.RUnlock()

		if last {
			break
		}
	}
	s.markComplete()
	log.Printf("full load finished in %s", time.Since(started).Round(time.Second))
}

// refreshLoop loads data forever. The very first load is published immediately
// so searches work (on partial data) while it streams in. Later refreshes build
// a fresh store in the background and swap it in only when it is complete.
func refreshLoop() {
	dbOK := connectDB()
	if !dbOK {
		log.Println("MONGODB_URI not set or connection failed: running without Atlas")
	}

	// On startup, load the saved snapshot so searches are complete in seconds.
	if dbOK {
		saved, err := loadSnapshot()
		if err != nil {
			log.Printf("snapshot load failed: %v", err)
		} else if len(saved) > 0 {
			current.Store(&store{players: saved, complete: true})
			log.Printf("loaded %d players from Atlas", len(saved))
		}
	}

	for {
		next := &store{}
		cur := current.Load()
		first := cur.pagesLoaded == 0 && !cur.complete
		if first {
			current.Store(next)
		}

		loadInto(next)
		current.Store(next)

		// Save the fresh data so the next restart is fast.
		if dbOK {
			if err := saveSnapshot(next.players); err != nil {
				log.Printf("snapshot save failed: %v", err)
			} else {
				log.Printf("saved %d players to Atlas", len(next.players))
			}
		}

		time.Sleep(refreshEvery)
	}
}
// ---- searching (shared by the JSON API and the web page) ----

type searchResult struct {
	Matches     []Player
	Total       int
	Complete    bool
	PagesLoaded int
	PagesFailed int
}

// search expects already-lowercased terms. Either term may be empty.
func search(entry, player string, limit int) searchResult {
	s := current.Load()

	s.mu.RLock()
	matches := []Player{}
	for _, p := range s.players {
		if entry != "" && strings.Contains(p.entryLower, entry) {
			matches = append(matches, p)
			continue
		}
		if player != "" && strings.Contains(p.playerLower, player) {
			matches = append(matches, p)
		}
	}
	res := searchResult{
		Complete:    s.complete,
		PagesLoaded: s.pagesLoaded,
		PagesFailed: s.pagesFailed,
	}
	s.mu.RUnlock()

	// pages arrive out of order, so sort by rank before returning
	sort.Slice(matches, func(i, j int) bool { return matches[i].Rank < matches[j].Rank })

	res.Total = len(matches)
	if len(matches) > limit {
		matches = matches[:limit]
	}
	res.Matches = matches
	return res
}

// ---- JSON API ----

type searchResponse struct {
	Complete     bool     `json:"complete"` // false = still loading, results may be partial
	PagesLoaded  int      `json:"pages_loaded"`
	PagesFailed  int      `json:"pages_failed"`
	TotalMatches int      `json:"total_matches"`
	Results      []Player `json:"results"`
}

// GET /player?entry_name=Keter
// GET /player?player_name=Brian&limit=20
// Matching is case-insensitive and partial (substring).
func playerHandler(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	entryName := strings.ToLower(strings.TrimSpace(q.Get("entry_name")))
	playerName := strings.ToLower(strings.TrimSpace(q.Get("player_name")))

	if entryName == "" && playerName == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "provide entry_name or player_name, e.g. /player?player_name=brian",
		})
		return
	}

	limit := 50
	if l, err := strconv.Atoi(q.Get("limit")); err == nil && l > 0 {
		limit = min(l, 500)
	}

	res := search(entryName, playerName, limit)
	writeJSON(w, http.StatusOK, searchResponse{
		Complete:     res.Complete,
		PagesLoaded:  res.PagesLoaded,
		PagesFailed:  res.PagesFailed,
		TotalMatches: res.Total,
		Results:      res.Matches,
	})
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

// ---- frontend (index.html lives next to main.go and is embedded at build time) ----

//go:embed index.html
var indexHTML []byte

func indexHandler(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(indexHTML)
}

func main() {
	current.Store(&store{})
	go refreshLoop() // load in the background so the server starts instantly

	mux := http.NewServeMux()
	mux.HandleFunc("/", indexHandler)
	mux.HandleFunc("/player", playerHandler)
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("ok"))
	})

	port := os.Getenv("PORT") // Render sets this
	if port == "" {
		port = "8080"
	}
	addr := ":" + port
	log.Println("listening on", addr)
	log.Fatal(http.ListenAndServe(addr, cors(mux)))
}

// cors lets a browser frontend call this API directly. Tighten the origin in production.
func cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}