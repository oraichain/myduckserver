package transpiler

import (
	"bufio"
	"bytes"
	"container/list"
	"encoding/binary"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"

	"gopkg.in/src-d/go-errors.v1"
)

const (
	cmdExit = "CMD:EXIT"
	cmdRun  = "CMD:RUN"

	resultOK  = "OK:"
	resultErr = "ERROR:"

	// LRU cache capacity (tune as needed)
	cacheCapacity = 10000
)

var (
	errPythonProcessUnhealthy = errors.NewKind("sqlglot python process is unhealthy: %s")
)

type translateService struct {
	mu       sync.Mutex
	pyCmd    *exec.Cmd
	pyStdin  io.WriteCloser
	pyStdout *bufio.Reader
	pyStderr bytes.Buffer
	bufPool  sync.Pool // stores *[]byte

	// caching + singleflight
	cacheMu  sync.Mutex
	cache    map[string]*cacheEntry
	lru      *list.List // list of *cacheEntry, front = most recent
	inflight map[string]*call
}

type cacheEntry struct {
	key   string
	value string
	elem  *list.Element // element in lru
}

type call struct {
	wg  sync.WaitGroup
	res string
	err error
}

var (
	translationSvcOnce sync.Once
	translationSvc     *translateService
)

func newTranslateService() (*translateService, error) {
	pythonPath, err := getPythonPath()
	if err != nil {
		return nil, fmt.Errorf("failed to get Python path: %w", err)
	}

	// python script literal
	pythonScript := `
import sys
import sqlglot

CMD_EXIT = "CMD:EXIT"
CMD_RUN = "CMD:RUN"
RESULT_OK = "OK:"
RESULT_ERR = "ERROR:"

def read_bytes(n: int):
    data = bytearray()
    while n > 0:
        chunk = sys.stdin.buffer.read(n)
        if not chunk:
            raise EOFError("EOF")
        data.extend(chunk)
        n -= len(chunk)
    return data

def read_string():
    length = int.from_bytes(read_bytes(4), "big")
    return read_bytes(length).decode("utf-8")

def write_string(s: str):
    data = s.encode("utf-8")
    sys.stdout.buffer.write(len(data).to_bytes(4, "big"))
    sys.stdout.buffer.write(data)
    sys.stdout.flush()

while True:
    inp = read_string()
    if inp == CMD_EXIT:
        break
    if inp.startswith(CMD_RUN):
        sql = inp[len(CMD_RUN):]
        try:
            result = sqlglot.transpile(sql, read="mysql", write="duckdb")[0]
            write_string(RESULT_OK + result)
        except Exception as e:
            write_string(RESULT_ERR + str(e))
`

	pyCmd := exec.Command(pythonPath, "-u", "-c", pythonScript)

	pyStdin, err := pyCmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("failed to create stdin pipe: %w", err)
	}
	pyStdout, err := pyCmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("failed to create stdout pipe: %w", err)
	}

	var stderrBuf bytes.Buffer
	pyCmd.Stderr = &stderrBuf

	if err := pyCmd.Start(); err != nil {
		return nil, fmt.Errorf("failed to start Python process: %w", err)
	}

	svc := &translateService{
		pyCmd:    pyCmd,
		pyStdin:  pyStdin,
		pyStdout: bufio.NewReaderSize(pyStdout, 16*1024),
		pyStderr: stderrBuf,
		bufPool: sync.Pool{New: func() any {
			b := make([]byte, 0, 4096)
			return &b
		}},
		cache:    make(map[string]*cacheEntry, 1024),
		lru:      list.New(),
		inflight: make(map[string]*call),
	}

	// Sanity check (will also populate cache via TranslateWithSQLGlot later if desired)
	if translatedSQL, err := svc.translateNoCacheLocked("SELECT 1"); err != nil {
		svc.cleanup()
		return nil, fmt.Errorf("failed to test translation service: %w", err)
	} else if translatedSQL != "SELECT 1" {
		svc.cleanup()
		return nil, fmt.Errorf("unexpected translation result: %s", translatedSQL)
	}

	return svc, nil
}

// translate is the main entry: check cache, singleflight, then Python if needed
func (svc *translateService) translate(sql string) (string, error) {
	// 1) fast path: check cache under lock
	svc.cacheMu.Lock()
	if e, ok := svc.cache[sql]; ok {
		// move to front
		svc.lru.MoveToFront(e.elem)
		val := e.value
		svc.cacheMu.Unlock()
		return val, nil
	}

	// 2) singleflight: if another goroutine is already fetching, wait
	if c, ok := svc.inflight[sql]; ok {
		// somebody else is doing the translation
		svc.cacheMu.Unlock()
		c.wg.Wait()
		return c.res, c.err
	}

	// create inflight call
	c := &call{}
	c.wg.Add(1)
	svc.inflight[sql] = c
	svc.cacheMu.Unlock()

	// Do the actual translation (only one goroutine per unique sql reaches here)
	translated, err := func() (string, error) {
		// Acquire the Python IPC lock (svc.mu) to serialize access to the single Python process
		svc.mu.Lock()
		defer svc.mu.Unlock()

		// Use the internal function that sends/receives to Python
		out, err := translateInternalImpl(svc, sql)
		return out, err
	}()

	// publish result to waiting goroutines and cache
	svc.cacheMu.Lock()
	// remove inflight
	delete(svc.inflight, sql)

	// store in cache if ok
	if err == nil {
		// insert to front
		ent := &cacheEntry{
			key:   sql,
			value: translated,
		}
		ent.elem = svc.lru.PushFront(ent)
		svc.cache[sql] = ent

		// evict if over capacity
		if svc.lru.Len() > cacheCapacity {
			back := svc.lru.Back()
			if back != nil {
				old := back.Value.(*cacheEntry)
				delete(svc.cache, old.key)
				svc.lru.Remove(back)
			}
		}
	}
	// set call result and wake waiters
	c.res = translated
	c.err = err
	c.wg.Done()
	svc.cacheMu.Unlock()

	// If the translation failed due to Python process health, panic like before
	if err != nil {
		if errors.Is(err, errPythonProcessUnhealthy) {
			panic(fmt.Errorf("%v\ncmd:\n%s\nstderr:\n%s",
				err, svc.pyCmd.String(), svc.pyStderr.String()))
		}
		return "", err
	}
	return translated, nil
}

// translateNoCacheLocked performs a translation WITHOUT checking cache or singleflight.
// It assumes the caller is holding svc.mu if needed. It's used for startup sanity check.
func (svc *translateService) translateNoCacheLocked(sql string) (string, error) {
	if err := sendString(svc, cmdRun+sql); err != nil {
		return "", errPythonProcessUnhealthy.New(err)
	}
	result, err := recvString(svc)
	if err != nil {
		return "", errPythonProcessUnhealthy.New(err)
	}
	result = strings.TrimSpace(result)
	if strings.HasPrefix(result, resultErr) {
		return "", fmt.Errorf(result[len(resultErr):])
	} else if strings.HasPrefix(result, resultOK) {
		return strings.TrimSpace(result[len(resultOK):]), nil
	} else {
		return "", fmt.Errorf("unexpected result: %s", result)
	}
}

// translateInternalImpl sends/receives to Python. Caller should hold svc.mu.
func translateInternalImpl(svc *translateService, sql string) (string, error) {
	// send and receive using sendString/recvString
	if err := sendString(svc, cmdRun+sql); err != nil {
		return "", errPythonProcessUnhealthy.New(err)
	}
	result, err := recvString(svc)
	if err != nil {
		return "", errPythonProcessUnhealthy.New(err)
	}

	switch {
	case strings.HasPrefix(result, resultErr):
		return "", fmt.Errorf(result[len(resultErr):])
	case strings.HasPrefix(result, resultOK):
		return strings.TrimSpace(result[len(resultOK):]), nil
	default:
		return "", fmt.Errorf("unexpected result: %s", result)
	}
}

// sendString writes [4-byte length][UTF-8 bytes] to Python stdin
func sendString(svc *translateService, str string) error {
	data := []byte(str)
	length := len(data)

	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(length))

	if _, err := svc.pyStdin.Write(lenBuf[:]); err != nil {
		return err
	}
	_, err := svc.pyStdin.Write(data)
	return err
}

// recvString reads [4-byte length][data] from Python stdout into a pooled buffer.
// Returns the string (a copy).
func recvString(svc *translateService) (string, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(svc.pyStdout, lenBuf[:]); err != nil {
		return "", err
	}
	length := binary.BigEndian.Uint32(lenBuf[:])

	// get pointer to slice from pool
	bufPtr := svc.bufPool.Get().(*[]byte)
	buf := *bufPtr
	if cap(buf) < int(length) {
		buf = make([]byte, length)
	}
	b := buf[:int(length)]

	if _, err := io.ReadFull(svc.pyStdout, b); err != nil {
		// return buffer pointer to pool and propagate error
		*bufPtr = buf
		svc.bufPool.Put(bufPtr)
		return "", err
	}

	// copy into string (necessary)
	result := string(b)

	// return buffer back to pool (preserve capacity)
	*bufPtr = buf
	svc.bufPool.Put(bufPtr)

	return result, nil
}

func (svc *translateService) cleanup() {
	svc.mu.Lock()
	defer svc.mu.Unlock()
	_ = sendString(svc, cmdExit)
	_ = svc.pyCmd.Wait()
}

func TranslateWithSQLGlot(sql string) (string, error) {
	translationSvcOnce.Do(func() {
		svc, err := newTranslateService()
		if err != nil {
			panic(fmt.Errorf("failed to initialize translation service: %w", err))
		}
		translationSvc = svc
	})
	return translationSvc.translate(sql)
}

func getPythonPath() (string, error) {
	if pythonPath, err := exec.LookPath("python3"); err == nil {
		return pythonPath, nil
	}
	if pythonPath, err := exec.LookPath("python"); err == nil {
		return pythonPath, nil
	}
	return "", fmt.Errorf("neither python3 nor python found in PATH")
}
