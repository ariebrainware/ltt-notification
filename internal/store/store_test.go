package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	st, err := OpenSQLite("file:" + t.Name() + "?mode=memory&cache=shared")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestSaveIdempotentByJobID(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	first, dup, err := st.Save(ctx, Notification{
		JobID:       "job-1",
		RecipientID: "7",
		Channel:     "inapp",
		TemplateID:  "treatment.created",
		Title:       "New Treatment",
		Body:        "Treatment #1",
	})
	if err != nil || dup {
		t.Fatalf("first save: dup=%v err=%v", dup, err)
	}

	second, dup, err := st.Save(ctx, Notification{
		JobID:       "job-1",
		RecipientID: "7",
		Channel:     "inapp",
		TemplateID:  "treatment.created",
		Title:       "Different Title",
		Body:        "Different Body",
	})
	if err != nil || !dup {
		t.Fatalf("second save: dup=%v err=%v", dup, err)
	}
	if second.ID != first.ID || second.Title != first.Title {
		t.Fatalf("expected existing record, got %+v vs %+v", second, first)
	}
}

func TestListAndMarkRead(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	n1, _, _ := st.Save(ctx, Notification{
		JobID: "j1", RecipientID: "7", Channel: "inapp", TemplateID: "t", Title: "T1", Body: "B1",
		CreatedAt: time.Now().UTC().Add(-time.Minute),
	})
	n2, _, _ := st.Save(ctx, Notification{
		JobID: "j2", RecipientID: "7", Channel: "inapp", TemplateID: "t", Title: "T2", Body: "B2",
		CreatedAt: time.Now().UTC(),
	})
	_, _, _ = st.Save(ctx, Notification{
		JobID: "j3", RecipientID: "8", Channel: "inapp", TemplateID: "t", Title: "T3", Body: "B3",
	})

	items, total, err := st.List(ctx, ListOptions{RecipientID: "7"})
	if err != nil || total != 2 || len(items) != 2 {
		t.Fatalf("list: total=%d len=%d err=%v", total, len(items), err)
	}
	if items[0].ID != n2.ID {
		t.Fatalf("expected newest first, got %s", items[0].ID)
	}

	count, err := st.UnreadCount(ctx, "7")
	if err != nil || count != 2 {
		t.Fatalf("unread count: %d err=%v", count, err)
	}

	if _, err := st.MarkRead(ctx, n1.ID, "8"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for wrong recipient, got %v", err)
	}

	updated, err := st.MarkRead(ctx, n1.ID, "7")
	if err != nil || updated.ReadAt == nil {
		t.Fatalf("mark read: updated=%+v err=%v", updated, err)
	}

	unread, total, err := st.List(ctx, ListOptions{RecipientID: "7", UnreadOnly: true})
	if err != nil || total != 1 || unread[0].ID != n2.ID {
		t.Fatalf("unread list: total=%d len=%d err=%v", total, len(unread), err)
	}

	affected, err := st.MarkAllRead(ctx, "7")
	if err != nil || affected != 1 {
		t.Fatalf("mark all read: affected=%d err=%v", affected, err)
	}
}
