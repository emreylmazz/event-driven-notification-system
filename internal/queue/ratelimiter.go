package queue

import (
	"context"
	"fmt"
	"strings"
	"time"
)

type RateLimiter struct {
	r *Redis
}

func NewRateLimiter(r *Redis) *RateLimiter {
	return &RateLimiter{r: r}
}

func norm(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

// AllowPerSecond: fixed window rate limit (per channel).
// key example: rl:sms:1700000000 (unix second)
func (l *RateLimiter) AllowPerSecond(ctx context.Context, channel string, limit int) (bool, error) {
	if limit <= 0 {
		return true, nil // disabled
	}

	sec := time.Now().UTC().Unix()
	key := fmt.Sprintf("rl:%s:%d", norm(channel), sec)

	pipe := l.r.Client.TxPipeline()
	incr := pipe.Incr(ctx, key)
	pipe.Expire(ctx, key, 2*time.Second) // small buffer
	_, err := pipe.Exec(ctx)
	if err != nil {
		return false, err
	}

	return incr.Val() <= int64(limit), nil
}
