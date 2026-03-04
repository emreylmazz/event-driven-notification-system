package observability

import (
	"log"
)

type Logger struct {
	env string
}

func NewLogger(env string) *Logger {
	return &Logger{env: env}
}

func (l *Logger) Info(msg string, kv ...any) {
	log.Println(append([]any{"INFO", msg, "env", l.env}, kv...)...)
}

func (l *Logger) Error(msg string, kv ...any) {
	log.Println(append([]any{"ERROR", msg, "env", l.env}, kv...)...)
}
