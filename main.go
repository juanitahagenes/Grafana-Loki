package main

import (
	"fmt"
	"sync"
	"time"
)

// LogLine represents a single log entry.
type LogLine struct {
	Timestamp time.Time
	Line      string
}

// Chunk represents a collection of log lines.
type Chunk struct {
	ID   string
	Logs []LogLine
}

// IngesterState represents the lifecycle state of an ingester.
type IngesterState string

const (
	Active   IngesterState = "ACTIVE"
	Leaving  IngesterState = "LEAVING"
	Exiting  IngesterState = "EXITING"
)

// Ingester simulates a Loki ingester with a grace period cache for flushed chunks.
type Ingester struct {
	mu                sync.RWMutex
	id                string
	state             IngesterState
	activeChunks      map[string]*Chunk
	flushedGraceCache map[string]*flushedChunk
	gracePeriod       time.Duration
}

type flushedChunk struct {
	chunk     *Chunk
	flushedAt time.Time
}

func NewIngester(id string, gracePeriod time.Duration) *Ingester {
	return &Ingester{
		id:                id,
		state:             Active,
		activeChunks:      make(map[string]*Chunk),
		flushedGraceCache: make(map[string]*flushedChunk),
		gracePeriod:       gracePeriod,
	}
}

func (ing *Ingester) SetState(state IngesterState) {
	ing.mu.Lock()
	defer ing.mu.Unlock()
	ing.state = state
}

func (ing *Ingester) AddLog(chunkID string, log LogLine) {
	ing.mu.Lock()
	defer ing.mu.Unlock()
	chunk, exists := ing.activeChunks[chunkID]
	if !exists {
		chunk = &Chunk{ID: chunkID}
		ing.activeChunks[chunkID] = chunk
	}
	chunk.Logs = append(chunk.Logs, log)
}

// Flush moves a chunk to the object store and keeps it in the grace period cache.
func (ing *Ingester) Flush(chunkID string, store *ObjectStore) {
	ing.mu.Lock()
	defer ing.mu.Unlock()

	chunk, exists := ing.activeChunks[chunkID]
	if !exists {
		return
	}

	// Write to object store
	store.Write(chunk)

	// Move to grace period cache instead of immediate eviction
	ing.flushedGraceCache[chunkID] = &flushedChunk{
		chunk:     chunk,
		flushedAt: time.Now(),
	}

	// Evict from active memory
	delete(ing.activeChunks, chunkID)
}

// CleanGracePeriodCache evicts chunks that have exceeded the grace period.
func (ing *Ingester) CleanGracePeriodCache() {
	ing.mu.Lock()
	defer ing.mu.Unlock()
	now := time.Now()
	for id, fc := range ing.flushedGraceCache {
		if now.Sub(fc.flushedAt) > ing.gracePeriod {
			delete(ing.flushedGraceCache, id)
		}
	}
}

// Query returns chunks from active memory and the grace period cache.
func (ing *Ingester) Query() []*Chunk {
	ing.mu.RLock()
	defer ing.mu.RUnlock()

	// Ring State Awareness: continue to query if ACTIVE, LEAVING, or EXITING
	if ing.state != Active && ing.state != Leaving && ing.state != Exiting {
		return nil
	}

	var results []*Chunk
	for _, chunk := range ing.activeChunks {
		results = append(results, chunk)
	}
	for _, fc := range ing.flushedGraceCache {
		results = append(results, fc.chunk)
	}
	return results
}

// ObjectStore simulates the persistent chunk store.
type ObjectStore struct {
	mu     sync.RWMutex
	chunks map[string]*Chunk
}

func NewObjectStore() *ObjectStore {
	return &ObjectStore{
		chunks: make(map[string]*Chunk),
	}
}

func (os *ObjectStore) Write(chunk *Chunk) {
	os.mu.Lock()
	defer os.mu.Unlock()
	// Deep copy chunk to simulate independent storage
	copiedLogs := make([]LogLine, len(chunk.Logs))
	copy(copiedLogs, chunk.Logs)
	os.chunks[chunk.ID] = &Chunk{
		ID:   chunk.ID,
		Logs: copiedLogs,
	}
}

func (os *ObjectStore) Query() []*Chunk {
	os.mu.RLock()
	defer os.mu.RUnlock()
	var results []*Chunk
	for _, chunk := range os.chunks {
		results = append(results, chunk)
	}
	return results
}

// Querier merges and deduplicates results from ingesters and the object store.
type Querier struct {
	ingesters []*Ingester
	store     *ObjectStore
}

func NewQuerier(ingesters []*Ingester, store *ObjectStore) *Querier {
	return &Querier{
		ingesters: ingesters,
		store:     store,
	}
}

// Query retrieves logs and performs idempotent deduplication.
func (q *Querier) Query() []LogLine {
	var allChunks []*Chunk

	// 1. Query all ingesters (including those in LEAVING/EXITING states)
	for _, ing := range q.ingesters {
		allChunks = append(allChunks, ing.Query()...)
	}

	// 2. Query object store
	allChunks = append(allChunks, q.store.Query()...)

	// 3. Idempotent Deduplication
	seenLines := make(map[string]bool)
	var uniqueLogs []LogLine

	for _, chunk := range allChunks {
		for _, log := range chunk.Logs {
			// Create a unique key for deduplication
			key := fmt.Sprintf("%s-%s", log.Timestamp.Format(time.RFC3339Nano), log.Line)
			if !seenLines[key] {
				seenLines[key] = true
				uniqueLogs = append(uniqueLogs, log)
			}
		}
	}

	return uniqueLogs
}

func main() {
	fmt.Println("Starting Query Consistency Gap Fix Simulation...")

	store := NewObjectStore()
	gracePeriod := 2 * time.Second
	ingester := NewIngester("ingester-1", gracePeriod)
	querier := NewQuerier([]*Ingester{ingester}, store)

	// 1. Ingest some logs
	t1 := time.Now()
	ingester.AddLog("chunk-1", LogLine{Timestamp: t1, Line: "log line 1"})
	ingester.AddLog("chunk-1", LogLine{Timestamp: t1.Add(time.Millisecond), Line: "log line 2"})

	// Query before flush
	logsBefore := querier.Query()
	fmt.Printf("Logs before flush: %d (expected 2)\n", len(logsBefore))

	// 2. Transition ingester to LEAVING state (simulating rolling update/handoff)
	ingester.SetState(Leaving)

	// 3. Flush chunk to object store (moves to grace period cache)
	ingester.Flush("chunk-1", store)

	// Query immediately after flush (during grace period)
	// The chunk is in both the store and the ingester's grace cache.
	// Deduplication should ensure we get exactly 2 unique logs.
	logsDuringGrace := querier.Query()
	fmt.Printf("Logs during grace period: %d (expected 2, with deduplication)\n", len(logsDuringGrace))

	// 4. Wait for grace period to expire and clean cache
	time.Sleep(3 * time.Second)
	ingester.CleanGracePeriodCache()

	// Query after grace period (chunk is now only in object store)
	logsAfterGrace := querier.Query()
	fmt.Printf("Logs after grace period: %d (expected 2)\n", len(logsAfterGrace))

	if len(logsBefore) == 2 && len(logsDuringGrace) == 2 && len(logsAfterGrace) == 2 {
		fmt.Println("Simulation SUCCESS: Zero-loss query consistency achieved with idempotent deduplication!")
	} else {
		fmt.Println("Simulation FAILED: Consistency gap or duplication detected.")
	}
}