package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func mustMarshalEvent(t *testing.T, ev Event) []byte {
	t.Helper()
	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestProcessMessageOutcomes(t *testing.T) {
	ctx := context.Background()
	valid := mustMarshalEvent(t, Event{
		EventID:   "job-1",
		EventType: "notification.requested",
		Source:    "basis-data-ltt",
		Version:   1,
		Data: NotificationJob{
			JobID:       "job-1",
			Channel:     "inapp",
			RecipientID: "7",
			TemplateID:  "treatment.created",
		},
	})

	t.Run("success acks", func(t *testing.T) {
		res := ProcessMessage(ctx, valid, 0, 3, func(context.Context, Event) error { return nil })
		if res.Action != ActionAck {
			t.Fatalf("got action %v, want ActionAck", res.Action)
		}
	})

	t.Run("invalid json dead-letters", func(t *testing.T) {
		res := ProcessMessage(ctx, []byte("{bad"), 0, 3, func(context.Context, Event) error { return nil })
		if res.Action != ActionDeadLetter {
			t.Fatalf("got action %v, want ActionDeadLetter", res.Action)
		}
	})

	t.Run("missing fields dead-letters", func(t *testing.T) {
		bad := mustMarshalEvent(t, Event{Data: NotificationJob{Channel: "inapp"}})
		res := ProcessMessage(ctx, bad, 0, 3, func(context.Context, Event) error { return nil })
		if res.Action != ActionDeadLetter {
			t.Fatalf("got action %v, want ActionDeadLetter", res.Action)
		}
	})

	t.Run("temporary error retries below max", func(t *testing.T) {
		res := ProcessMessage(ctx, valid, 1, 3, func(context.Context, Event) error { return errors.New("db busy") })
		if res.Action != ActionRetry || res.RetryCount != 2 {
			t.Fatalf("got action=%v retry=%d, want ActionRetry/2", res.Action, res.RetryCount)
		}
	})

	t.Run("temporary error dead-letters at max", func(t *testing.T) {
		res := ProcessMessage(ctx, valid, 3, 3, func(context.Context, Event) error { return errors.New("db busy") })
		if res.Action != ActionDeadLetter {
			t.Fatalf("got action %v, want ActionDeadLetter", res.Action)
		}
	})

	t.Run("permanent error dead-letters immediately", func(t *testing.T) {
		res := ProcessMessage(ctx, valid, 0, 3, func(context.Context, Event) error { return ErrPermanent })
		if res.Action != ActionDeadLetter {
			t.Fatalf("got action %v, want ActionDeadLetter", res.Action)
		}
	})
}
