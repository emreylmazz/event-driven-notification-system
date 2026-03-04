package httpapi

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

var (
	ErrInvalidRecipient = errors.New("invalid recipient")
	ErrInvalidChannel   = errors.New("invalid channel")
	ErrInvalidPriority  = errors.New("invalid priority")
	ErrInvalidContent   = errors.New("invalid content")
)

func validateCreate(req CreateNotificationRequest) error {
	if strings.TrimSpace(req.Recipient) == "" {
		return ErrInvalidRecipient
	}
	ch := strings.ToUpper(strings.TrimSpace(req.Channel))
	if ch != "SMS" && ch != "EMAIL" && ch != "PUSH" {
		return ErrInvalidChannel
	}

	pr := strings.ToUpper(strings.TrimSpace(req.Priority))
	if pr == "" {
		pr = "NORMAL"
	}
	if pr != "HIGH" && pr != "NORMAL" && pr != "LOW" {
		return ErrInvalidPriority
	}

	if strings.TrimSpace(req.Content) == "" {
		return ErrInvalidContent
	}

	// simple SMS length guard
	if ch == "SMS" && len(req.Content) > 300 {
		return ErrInvalidContent
	}

	if strings.TrimSpace(req.ScheduledAt) != "" {
		t, err := parseTimeAny(strings.TrimSpace(req.ScheduledAt))
		if err != nil {
			return fmt.Errorf("invalid_scheduled_at")
		}
		if t.Before(time.Now().UTC()) {
			return fmt.Errorf("invalid_scheduled_at")
		}
    }

	return nil
}
