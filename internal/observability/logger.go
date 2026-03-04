package observability

import (
	"encoding/json"
	"log"
	"os"
	"sync"
	"time"
)

type Logger struct {
	env   string
	mu    sync.Mutex
	base  map[string]any
	inner *log.Logger
}

func NewLogger(env string) *Logger {
	return &Logger{
		env:   env,
		base:  map[string]any{"env": env},
		inner: log.New(os.Stdout, "", 0),
	}
}

// With returns a shallow-copied logger with additional base fields.
// kv must be key/value pairs (keys are typically strings).
func (l *Logger) With(kv ...any) *Logger {
	child := &Logger{
		env:   l.env,
		base:  map[string]any{},
		inner: l.inner,
	}
	for k, v := range l.base {
		child.base[k] = v
	}
	for i := 0; i+1 < len(kv); i += 2 {
		ks, ok := kv[i].(string)
		if !ok {
			ks = "field"
		}
		child.base[ks] = kv[i+1]
	}
	return child
}

func (l *Logger) Info(msg string, kv ...any) {
	l.log("INFO", msg, kv...)
}

func (l *Logger) Error(msg string, kv ...any) {
	l.log("ERROR", msg, kv...)
}

func (l *Logger) log(level, msg string, kv ...any) {
	entry := map[string]any{
		"ts":    time.Now().UTC().Format(time.RFC3339Nano),
		"level": level,
		"msg":   msg,
	}
	for k, v := range l.base {
		entry[k] = v
	}
	for i := 0; i+1 < len(kv); i += 2 {
		ks, ok := kv[i].(string)
		if !ok {
			ks = "field"
		}
		entry[ks] = kv[i+1]
	}

	b, err := json.Marshal(entry)
	if err != nil {
		l.inner.Println(level, msg, "marshalErr", err.Error())
		return
	}

	// Ensure the write is atomic per line.
	l.mu.Lock()
	defer l.mu.Unlock()
	l.inner.Println(string(b))
}
