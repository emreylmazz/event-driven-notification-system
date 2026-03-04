package template

import "testing"

func TestRender_NoPlaceholders_ReturnsSame(t *testing.T) {
	out, err := Render("hello", map[string]string{"x": "y"})
	if err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
	if out != "hello" {
		t.Fatalf("expected hello, got %q", out)
	}
}

func TestRender_ReplacesPlaceholders(t *testing.T) {
	out, err := Render("hi {{name}}, code={{code}}", map[string]string{
		"name": "Mustafa",
		"code": "123",
	})
	if err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
	if out != "hi Mustafa, code=123" {
		t.Fatalf("unexpected output: %q", out)
	}
}

func TestRender_TrimsWhitespaceInPlaceholder(t *testing.T) {
	out, err := Render("hi {{  name  }}", map[string]string{"name": "M"})
	if err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
	if out != "hi M" {
		t.Fatalf("unexpected output: %q", out)
	}
}

func TestRender_MissingVars_ReturnsError(t *testing.T) {
	out, err := Render("hi {{name}} {{x}}", map[string]string{"name": "M"})
	if err == nil {
		t.Fatalf("expected error")
	}
	if out != "hi M " {
		t.Fatalf("unexpected output: %q", out)
	}
}
