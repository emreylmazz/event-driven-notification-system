package queue

import (
	"context"
	"fmt"
	"strings"
)

type Enqueuer struct {
	r *Redis
}

type Dequeuer struct {
	r *Redis
}

func NewEnqueuer(r *Redis) *Enqueuer {
	return &Enqueuer{r: r}
}

func NewDequeuer(r *Redis) *Dequeuer {
	return &Dequeuer{r: r}
}

func normalize(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

// queue key: q:{channel}:{priority}
func (e *Enqueuer) Enqueue(ctx context.Context, channel, priority, notificationID string) error {
	key := fmt.Sprintf("q:%s:%s", normalize(channel), normalize(priority))
	return e.r.Client.RPush(ctx, key, notificationID).Err()
}

// Dequeue blocks until an item is available (or context cancelled).
// Priority order: HIGH -> NORMAL -> LOW
func (d *Dequeuer) Dequeue(ctx context.Context, channel string) (notificationID string, fromKey string, err error) {
	ch := normalize(channel)

	// BLPOP multiple keys checks in order.
	keys := []string{
		fmt.Sprintf("q:%s:%s", ch, "high"),
		fmt.Sprintf("q:%s:%s", ch, "normal"),
		fmt.Sprintf("q:%s:%s", ch, "low"),
	}

	// 0 = block indefinitely (context cancellation will stop)
	res, err := d.r.Client.BLPop(ctx, 0, keys...).Result()
	if err != nil {
		return "", "", err
	}

	// BLPOP returns [key, value]
	if len(res) != 2 {
		return "", "", fmt.Errorf("unexpected blpop response: %v", res)
	}
	return res[1], res[0], nil
}