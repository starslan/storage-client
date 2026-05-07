package runner

import (
	"fmt"
	"math/rand"
	"storage-client/internal/client"
	"strings"
	"sync"
	"time"
)

type Config struct {
	Address  string
	Requests int
	Workers  int
	KeySpace int
}

type Result struct {
	TotalRequests int
	Success       int
	Failed        int
	Mismatches    int
	Duration      time.Duration
}

type opType int

const (
	opSet opType = iota
	opGet
	opDel
)

type operation struct {
	id    int
	kind  opType
	key   string
	value string
}

type modelStore struct {
	mu   sync.Mutex
	data map[string]string
}

func newModelStore() *modelStore {
	return &modelStore{
		data: make(map[string]string),
	}
}

func (m *modelStore) get(key string) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	val, ok := m.data[key]
	return val, ok
}

func (m *modelStore) set(key, value string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = value
}

func (m *modelStore) del(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.data, key)
}

func (m *modelStore) snapshot() map[string]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make(map[string]string, len(m.data))
	for k, v := range m.data {
		cp[k] = v
	}
	return cp
}

type keyLockPool struct {
	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

func newKeyLockPool() *keyLockPool {
	return &keyLockPool{
		locks: make(map[string]*sync.Mutex),
	}
}

func (p *keyLockPool) lock(key string) func() {
	p.mu.Lock()
	mtx, ok := p.locks[key]
	if !ok {
		mtx = &sync.Mutex{}
		p.locks[key] = mtx
	}
	p.mu.Unlock()

	mtx.Lock()
	return mtx.Unlock
}

func Run(cfg Config) (Result, []string) {
	start := time.Now()
	res := Result{TotalRequests: cfg.Requests}

	logs := make([]string, 0)
	logMu := sync.Mutex{}
	appendLog := func(msg string) {
		logMu.Lock()
		logs = append(logs, msg)
		logMu.Unlock()
	}

	store := newModelStore()
	clientConn := client.NewTCPClient(cfg.Address)
	keyLocks := newKeyLockPool()
	deletedKeys := sync.Map{}

	jobs := make(chan operation, cfg.Requests)
	var wg sync.WaitGroup
	var resultMu sync.Mutex

	worker := func(workerID int) {
		defer wg.Done()
		for op := range jobs {
			unlock := keyLocks.lock(op.key)
			err := executeOperation(clientConn, store, &deletedKeys, op, appendLog)
			unlock()

			resultMu.Lock()
			if err != nil {
				res.Failed++
				res.Mismatches++
				appendLog(fmt.Sprintf("worker=%d op=%d key=%s err=%v", workerID, op.id, op.key, err))
			} else {
				res.Success++
			}
			resultMu.Unlock()
		}
	}

	for i := 0; i < cfg.Workers; i++ {
		wg.Add(1)
		go worker(i + 1)
	}

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	for i := 0; i < cfg.Requests; i++ {
		op := randomOperation(rng, i, cfg.KeySpace)
		jobs <- op
	}
	close(jobs)
	wg.Wait()

	verifyMismatches, verifyLogs := finalVerification(clientConn, store.snapshot(), deletedKeys)
	resultMu.Lock()
	res.Mismatches += verifyMismatches
	res.Failed += verifyMismatches
	resultMu.Unlock()

	for _, line := range verifyLogs {
		appendLog(line)
	}

	res.Duration = time.Since(start)
	return res, logs
}

func randomOperation(rng *rand.Rand, id int, keySpace int) operation {
	n := rng.Intn(100)
	key := fmt.Sprintf("mock_key_%d", rng.Intn(keySpace))
	value := fmt.Sprintf("mock_value_%d_%d", id, rng.Intn(1_000_000))
	switch {
	case n < 45:
		return operation{id: id + 1, kind: opSet, key: key, value: value}
	case n < 80:
		return operation{id: id + 1, kind: opGet, key: key}
	default:
		return operation{id: id + 1, kind: opDel, key: key}
	}
}

func executeOperation(
	cli *client.TCPClient,
	store *modelStore,
	deletedKeys *sync.Map,
	op operation,
	logf func(string),
) error {
	switch op.kind {
	case opSet:
		resp, err := cli.Execute(fmt.Sprintf("SET %s %s", op.key, op.value))
		if err != nil {
			return err
		}
		if resp != "[ok]" {
			return fmt.Errorf("set unexpected response: %s", resp)
		}
		store.set(op.key, op.value)
		deletedKeys.Delete(op.key)
		logf(fmt.Sprintf("op=%d SET key=%s -> %s", op.id, op.key, resp))
		return nil
	case opGet:
		expectedValue, exists := store.get(op.key)
		resp, err := cli.Execute(fmt.Sprintf("GET %s", op.key))
		if err != nil {
			return err
		}
		if exists {
			want := "[ok] " + expectedValue
			if resp != want {
				return fmt.Errorf("get mismatch for key %s: got %q want %q", op.key, resp, want)
			}
		} else if resp != "[not found]" {
			return fmt.Errorf("get mismatch for missing key %s: got %q want %q", op.key, resp, "[not found]")
		}
		logf(fmt.Sprintf("op=%d GET key=%s -> %s", op.id, op.key, resp))
		return nil
	case opDel:
		resp, err := cli.Execute(fmt.Sprintf("DEL %s", op.key))
		if err != nil {
			return err
		}
		if resp != "[ok]" {
			return fmt.Errorf("del unexpected response: %s", resp)
		}
		store.del(op.key)
		deletedKeys.Store(op.key, true)
		logf(fmt.Sprintf("op=%d DEL key=%s -> %s", op.id, op.key, resp))
		return nil
	default:
		return fmt.Errorf("unknown operation type")
	}
}

func finalVerification(cli *client.TCPClient, snapshot map[string]string, deletedKeys sync.Map) (int, []string) {
	mismatches := 0
	logs := make([]string, 0)

	for key, value := range snapshot {
		resp, err := cli.Execute(fmt.Sprintf("GET %s", key))
		if err != nil {
			mismatches++
			logs = append(logs, fmt.Sprintf("verify GET key=%s error=%v", key, err))
			continue
		}
		want := "[ok] " + value
		if resp != want {
			mismatches++
			logs = append(logs, fmt.Sprintf("verify GET key=%s mismatch got=%q want=%q", key, resp, want))
		}
	}

	deletedKeys.Range(func(key, _ any) bool {
		keyStr, ok := key.(string)
		if !ok {
			return true
		}
		if _, exists := snapshot[keyStr]; exists {
			return true
		}
		resp, err := cli.Execute(fmt.Sprintf("GET %s", keyStr))
		if err != nil {
			mismatches++
			logs = append(logs, fmt.Sprintf("verify deleted GET key=%s error=%v", keyStr, err))
			return true
		}
		if strings.TrimSpace(resp) != "[not found]" {
			mismatches++
			logs = append(logs, fmt.Sprintf("verify deleted key=%s mismatch got=%q want=%q", keyStr, resp, "[not found]"))
		}
		return true
	})

	return mismatches, logs
}
