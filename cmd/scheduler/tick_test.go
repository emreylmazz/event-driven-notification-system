package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Kite1717/event-driven-notification-system/internal/store"
)

type fakeRepo struct {
	dueRetries []store.Notification
	dueSched   []store.DueScheduledNotification
	stuck      []store.Notification

	markedQueued []string
	markedFailed []string
	failedProc   []string
	recovered    []string

	errListStuck error
}

func (f *fakeRepo) ListDueRetries(ctx context.Context, limit int) ([]store.Notification, error) {
	return f.dueRetries, nil
}
func (f *fakeRepo) MarkQueuedAfterRetry(ctx context.Context, id string) error {
	f.markedQueued = append(f.markedQueued, id)
	return nil
}

func (f *fakeRepo) ClaimDueScheduled(ctx context.Context, limit int) ([]store.DueScheduledNotification, error) {
	return f.dueSched, nil
}
func (f *fakeRepo) MarkFailed(ctx context.Context, id string) error {
	f.markedFailed = append(f.markedFailed, id)
	return nil
}

func (f *fakeRepo) ListStuckProcessing(ctx context.Context, stuckAfter time.Duration, limit int) ([]store.Notification, error) {
	if f.errListStuck != nil {
		return nil, f.errListStuck
	}
	return f.stuck, nil
}
func (f *fakeRepo) FailProcessing(ctx context.Context, id string) error {
	f.failedProc = append(f.failedProc, id)
	return nil
}
func (f *fakeRepo) RecoverProcessingToPending(ctx context.Context, id string) error {
	f.recovered = append(f.recovered, id)
	return nil
}

type fakeEnq struct {
	failIDs map[string]bool
	calls   []string
}

func (e *fakeEnq) Enqueue(ctx context.Context, channel, priority, id string) error {
	e.calls = append(e.calls, id)
	if e.failIDs != nil && e.failIDs[id] {
		return errors.New("enqueue failed")
	}
	return nil
}

func TestRunSchedulerTick_ReenqueueRetries_AndMarkQueued(t *testing.T) {
	r := &fakeRepo{
		dueRetries: []store.Notification{
			{ID: "r1", Channel: "SMS", Priority: "HIGH"},
			{ID: "r2", Channel: "EMAIL", Priority: "LOW"},
		},
		stuck: []store.Notification{},
	}
	e := &fakeEnq{}

	err := runSchedulerTick(context.Background(), r, e, 30*time.Second, nil)
	if err != nil {
		t.Fatalf("expected nil, got %v", err)
	}

	if len(e.calls) < 2 {
		t.Fatalf("expected enqueue calls, got %v", e.calls)
	}
	if len(r.markedQueued) != 2 {
		t.Fatalf("expected 2 markedQueued, got %v", r.markedQueued)
	}
}

func TestRunSchedulerTick_ScheduledEnqueueFail_MarksFailed(t *testing.T) {
	r := &fakeRepo{
		dueSched: []store.DueScheduledNotification{
			{ID: "s1", Channel: "PUSH", Priority: "NORMAL"},
			{ID: "s2", Channel: "SMS", Priority: "HIGH"},
		},
		stuck: []store.Notification{},
	}
	e := &fakeEnq{failIDs: map[string]bool{"s1": true}}

	err := runSchedulerTick(context.Background(), r, e, 30*time.Second, nil)
	if err != nil {
		t.Fatalf("expected nil, got %v", err)
	}

	if len(r.markedFailed) != 1 || r.markedFailed[0] != "s1" {
		t.Fatalf("expected s1 markedFailed, got %v", r.markedFailed)
	}
}

func TestRunSchedulerTick_StuckProcessing_RecoverOrFail(t *testing.T) {
	r := &fakeRepo{
		stuck: []store.Notification{
			{ID: "p1", AttemptCount: 0, MaxAttempts: 3},
			{ID: "p2", AttemptCount: 3, MaxAttempts: 3},
		},
	}
	e := &fakeEnq{}

	err := runSchedulerTick(context.Background(), r, e, 30*time.Second, nil)
	if err != nil {
		t.Fatalf("expected nil, got %v", err)
	}

	if len(r.recovered) != 1 || r.recovered[0] != "p1" {
		t.Fatalf("expected p1 recovered, got %v", r.recovered)
	}
	if len(r.failedProc) != 1 || r.failedProc[0] != "p2" {
		t.Fatalf("expected p2 failedProc, got %v", r.failedProc)
	}
}

func TestRunSchedulerTick_ListStuckError_ReturnsError(t *testing.T) {
	r := &fakeRepo{errListStuck: errors.New("db down")}
	e := &fakeEnq{}

	err := runSchedulerTick(context.Background(), r, e, 30*time.Second, nil)
	if err == nil {
		t.Fatalf("expected error")
	}
}
