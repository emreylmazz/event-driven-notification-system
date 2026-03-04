package queue

import (
	"context"
	"fmt"
	"strings"
)

type Enqueuer struct {
	r *Redis
}

func NewEnqueuer(r *Redis) *Enqueuer {
	return &Enqueuer{r: r}
}

func normalize(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

// queue key: q:{channel}:{priority}
func (e *Enqueuer) Enqueue(ctx context.Context, channel, priority, notificationID string) error {
	key := fmt.Sprintf("q:%s:%s", normalize(channel), normalize(priority))
	return e.r.Client.RPush(ctx, key, notificationID).Err()
}
