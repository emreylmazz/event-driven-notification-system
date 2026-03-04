package httpapi

import (
	"context"
	"testing"

	"github.com/Kite1717/event-driven-notification-system/internal/store"
)

type fakeTplRepo struct {
	tpl *store.Template
	err error
}

func (f *fakeTplRepo) GetByID(ctx context.Context, id string) (*store.Template, error) {
	return f.tpl, f.err
}

func TestApplyTemplate_InlineRenders(t *testing.T) {
	out, code, _ := applyTemplate(context.Background(), nil, "", "hi {{name}}", "", map[string]string{"name": "M"})
	if code != 0 {
		t.Fatalf("expected code=0, got %d", code)
	}
	if out != "hi M" {
		t.Fatalf("unexpected out: %q", out)
	}
}

func TestApplyTemplate_TemplateID_Wins(t *testing.T) {
	repo := &fakeTplRepo{tpl: &store.Template{ID: "t1", Body: "db {{x}}"}}
	out, code, _ := applyTemplate(context.Background(), repo, "plain", "inline {{x}}", "t1", map[string]string{"x": "Y"})
	if code != 0 {
		t.Fatalf("expected code=0, got %d", code)
	}
	if out != "db Y" {
		t.Fatalf("unexpected out: %q", out)
	}
}

func TestApplyTemplate_TemplateNotFound_400(t *testing.T) {
	repo := &fakeTplRepo{tpl: nil}
	_, code, _ := applyTemplate(context.Background(), repo, "", "", "t404", map[string]string{"x": "Y"})
	if code != 400 {
		t.Fatalf("expected 400, got %d", code)
	}
}
