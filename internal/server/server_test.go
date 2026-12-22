package server

import (
	"context"
	"testing"

	notificationv1 "github.com/ariebrainware/ltt-notification/gen/ltt/notification/v1"
	"github.com/ariebrainware/ltt-notification/internal/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func newTestServer(t *testing.T) *Server {
	t.Helper()
	st, err := store.OpenSQLite("file:" + t.Name() + "?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return New(st)
}

func TestNotificationLifecycleRPCs(t *testing.T) {
	ctx := context.Background()
	srv := newTestServer(t)

	created, err := srv.CreateNotification(ctx, &notificationv1.CreateNotificationRequest{
		JobId:       "job-100",
		RecipientId: "7",
		Channel:     "inapp",
		TemplateId:  "treatment.created",
		Payload:     map[string]string{"treatment_id": "42", "treatment_date": "2026-12-20 10:00"},
	})
	if err != nil || created.GetDuplicate() {
		t.Fatalf("create: dup=%v err=%v", created.GetDuplicate(), err)
	}

	dup, err := srv.CreateNotification(ctx, &notificationv1.CreateNotificationRequest{
		JobId:       "job-100",
		RecipientId: "7",
		Channel:     "inapp",
		TemplateId:  "treatment.created",
	})
	if err != nil || !dup.GetDuplicate() {
		t.Fatalf("duplicate create: dup=%v err=%v", dup.GetDuplicate(), err)
	}

	list, err := srv.ListNotifications(ctx, &notificationv1.ListNotificationsRequest{RecipientId: "7"})
	if err != nil || list.GetTotal() != 1 || len(list.GetNotifications()) != 1 {
		t.Fatalf("list: total=%d len=%d err=%v", list.GetTotal(), len(list.GetNotifications()), err)
	}

	unread, err := srv.GetUnreadCount(ctx, &notificationv1.GetUnreadCountRequest{RecipientId: "7"})
	if err != nil || unread.GetCount() != 1 {
		t.Fatalf("unread: count=%d err=%v", unread.GetCount(), err)
	}

	marked, err := srv.MarkNotificationRead(ctx, &notificationv1.MarkNotificationReadRequest{
		Id:          created.GetNotification().GetId(),
		RecipientId: "7",
	})
	if err != nil || marked.GetNotification().GetReadAt() == nil {
		t.Fatalf("mark read: %v", err)
	}

	unread, err = srv.GetUnreadCount(ctx, &notificationv1.GetUnreadCountRequest{RecipientId: "7"})
	if err != nil || unread.GetCount() != 0 {
		t.Fatalf("unread after mark: count=%d err=%v", unread.GetCount(), err)
	}
}

func TestTokenAuth(t *testing.T) {
	interceptor := TokenAuth("secret")
	next := func(ctx context.Context, req any) (any, error) { return "ok", nil }

	if _, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/grpc.health.v1.Health/Check"}, next); err != nil {
		t.Fatalf("health should bypass auth: %v", err)
	}

	_, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/ltt.notification.v1.NotificationService/ListNotifications"}, next)
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("missing token: got %v", status.Code(err))
	}

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer secret"))
	if _, err := interceptor(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/ltt.notification.v1.NotificationService/ListNotifications"}, next); err != nil {
		t.Fatalf("valid token rejected: %v", err)
	}
}
