package httpapi

import "testing"

func TestApplyInlineTemplate_Renders(t *testing.T) {
	content, code, msg := applyInlineTemplate("", "hi {{name}}", map[string]string{"name": "M"})
	if code != 0 {
		t.Fatalf("expected code=0, got %d msg=%s", code, msg)
	}
	if content != "hi M" {
		t.Fatalf("unexpected content: %q", content)
	}
}

func TestApplyInlineTemplate_MissingVars_400(t *testing.T) {
	_, code, _ := applyInlineTemplate("", "hi {{name}} {{x}}", map[string]string{"name": "M"})
	if code != 400 {
		t.Fatalf("expected 400, got %d", code)
	}
}

func TestApplyInlineTemplate_ContentFallback(t *testing.T) {
	content, code, msg := applyInlineTemplate("plain", "", nil)
	if code != 0 {
		t.Fatalf("expected code=0, got %d msg=%s", code, msg)
	}
	if content != "plain" {
		t.Fatalf("unexpected content: %q", content)
	}
}

func TestApplyInlineTemplate_RequiresContentOrTemplate(t *testing.T) {
	_, code, _ := applyInlineTemplate("   ", "   ", nil)
	if code != 400 {
		t.Fatalf("expected 400, got %d", code)
	}
}
