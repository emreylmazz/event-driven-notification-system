package httpapi

import (
	"net/http"
	"strings"

	"github.com/Kite1717/event-driven-notification-system/internal/template"
)

func applyInlineTemplate(content, tpl string, vars map[string]string) (string, int, string) {
	if strings.TrimSpace(tpl) != "" {
		rendered, err := template.Render(tpl, vars)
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
