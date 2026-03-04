package httpapi

import (
	"context"
	"net/http"
	"strings"

	"github.com/Kite1717/event-driven-notification-system/internal/store"
	"github.com/Kite1717/event-driven-notification-system/internal/template"
)

type templateGetter interface {
	GetByID(ctx context.Context, id string) (*store.Template, error)
}

func applyTemplate(ctx context.Context, repo templateGetter, content, tplInline, templateID string, vars map[string]string) (string, int, string) {
	// 1) templateId wins
	if strings.TrimSpace(templateID) != "" {
		if repo == nil {
			return "", http.StatusInternalServerError, "template_repo_unavailable"
		}
		t, err := repo.GetByID(ctx, strings.TrimSpace(templateID))
		if err != nil {
			return "", http.StatusInternalServerError, "db_error"
		}
		if t == nil {
			return "", http.StatusBadRequest, "template_not_found"
		}
		rendered, err := template.Render(t.Body, vars)
		if err != nil {
			return "", http.StatusBadRequest, err.Error()
		}
		content = rendered
	} else if strings.TrimSpace(tplInline) != "" {
		// 2) inline template
		rendered, err := template.Render(tplInline, vars)
		if err != nil {
			return "", http.StatusBadRequest, err.Error()
		}
		content = rendered
	}

	if strings.TrimSpace(content) == "" {
		return "", http.StatusBadRequest, "content_or_template_required"
	}
	return content, 0, ""
}
