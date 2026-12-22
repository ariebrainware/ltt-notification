package templates

import (
	"strings"
	"testing"
)

func TestRenderTreatmentCreated(t *testing.T) {
	inapp := Render("treatment.created", "inapp", map[string]string{
		"treatment_id":   "42",
		"treatment_date": "2026-12-20 10:00",
	})
	if !strings.Contains(inapp.Body, "#42") || !strings.Contains(inapp.Body, "2026-12-20 10:00") {
		t.Fatalf("unexpected inapp body: %q", inapp.Body)
	}

	push := Render("treatment.created", "push", map[string]string{
		"treatment_id":   "42",
		"treatment_date": "2026-12-20 10:00",
	})
	if strings.Contains(push.Body, "#42") {
		t.Fatalf("push body should not expose treatment id: %q", push.Body)
	}
	if !strings.Contains(push.Body, "2026-12-20 10:00") {
		t.Fatalf("unexpected push body: %q", push.Body)
	}
}

func TestRenderUnknownFallback(t *testing.T) {
	got := Render("unknown.template", "inapp", map[string]string{"secret": "should-not-appear"})
	if strings.Contains(got.Body, "should-not-appear") {
		t.Fatalf("fallback leaked payload: %q", got.Body)
	}
	if got.Title == "" || got.Body == "" {
		t.Fatalf("fallback returned empty fields: %+v", got)
	}
}
