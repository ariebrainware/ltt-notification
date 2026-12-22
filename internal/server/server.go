// Package server implements the ltt.notification.v1 gRPC API.
package server

import (
	"context"
	"crypto/subtle"
	"errors"
	"strings"
	"time"

	notificationv1 "github.com/ariebrainware/ltt-notification/gen/ltt/notification/v1"
	"github.com/ariebrainware/ltt-notification/internal/store"
	"github.com/ariebrainware/ltt-notification/internal/templates"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const defaultTimeout = 5 * time.Second

// Store is the persistence contract required by Server.
type Store interface {
	Save(ctx context.Context, n store.Notification) (*store.Notification, bool, error)
	List(ctx context.Context, opts store.ListOptions) ([]store.Notification, int64, error)
	UnreadCount(ctx context.Context, recipientID string) (int64, error)
	MarkRead(ctx context.Context, id, recipientID string) (*store.Notification, error)
	MarkAllRead(ctx context.Context, recipientID string) (int64, error)
}

// Server implements notificationv1.NotificationServiceServer.
type Server struct {
	notificationv1.UnimplementedNotificationServiceServer
	store Store
}

// New returns a Server backed by s.
func New(s Store) *Server {
	return &Server{store: s}
}

// ListNotifications returns notifications for a recipient ordered newest first.
func (s *Server) ListNotifications(ctx context.Context, req *notificationv1.ListNotificationsRequest) (*notificationv1.ListNotificationsResponse, error) {
	recipientID := strings.TrimSpace(req.GetRecipientId())
	if recipientID == "" {
		return nil, status.Error(codes.InvalidArgument, "recipient_id is required")
	}
	ctx, cancel := withDefaultDeadline(ctx)
	defer cancel()

	items, total, err := s.store.List(ctx, store.ListOptions{
		RecipientID: recipientID,
		UnreadOnly:  req.GetUnreadOnly(),
		Limit:       int(req.GetLimit()),
		Offset:      int(req.GetOffset()),
	})
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to list notifications")
	}

	out := make([]*notificationv1.Notification, 0, len(items))
	for _, n := range items {
		out = append(out, toProto(n))
	}
	return &notificationv1.ListNotificationsResponse{
		Notifications: out,
		Total:         total,
	}, nil
}

// GetUnreadCount returns how many unread notifications a recipient has.
func (s *Server) GetUnreadCount(ctx context.Context, req *notificationv1.GetUnreadCountRequest) (*notificationv1.GetUnreadCountResponse, error) {
	recipientID := strings.TrimSpace(req.GetRecipientId())
	if recipientID == "" {
		return nil, status.Error(codes.InvalidArgument, "recipient_id is required")
	}
	ctx, cancel := withDefaultDeadline(ctx)
	defer cancel()

	count, err := s.store.UnreadCount(ctx, recipientID)
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to count unread notifications")
	}
	return &notificationv1.GetUnreadCountResponse{Count: count}, nil
}

// MarkNotificationRead marks one notification as read for its recipient.
func (s *Server) MarkNotificationRead(ctx context.Context, req *notificationv1.MarkNotificationReadRequest) (*notificationv1.MarkNotificationReadResponse, error) {
	id := strings.TrimSpace(req.GetId())
	recipientID := strings.TrimSpace(req.GetRecipientId())
	if id == "" || recipientID == "" {
		return nil, status.Error(codes.InvalidArgument, "id and recipient_id are required")
	}
	ctx, cancel := withDefaultDeadline(ctx)
	defer cancel()

	n, err := s.store.MarkRead(ctx, id, recipientID)
	if errors.Is(err, store.ErrNotFound) {
		return nil, status.Error(codes.NotFound, "notification not found")
	}
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to mark notification read")
	}
	return &notificationv1.MarkNotificationReadResponse{Notification: toProto(*n)}, nil
}

// MarkAllNotificationsRead marks all unread notifications as read for a recipient.
func (s *Server) MarkAllNotificationsRead(ctx context.Context, req *notificationv1.MarkAllNotificationsReadRequest) (*notificationv1.MarkAllNotificationsReadResponse, error) {
	recipientID := strings.TrimSpace(req.GetRecipientId())
	if recipientID == "" {
		return nil, status.Error(codes.InvalidArgument, "recipient_id is required")
	}
	ctx, cancel := withDefaultDeadline(ctx)
	defer cancel()

	updated, err := s.store.MarkAllRead(ctx, recipientID)
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to mark notifications read")
	}
	return &notificationv1.MarkAllNotificationsReadResponse{Updated: updated}, nil
}

// CreateNotification renders and stores a notification directly (idempotent on job_id).
func (s *Server) CreateNotification(ctx context.Context, req *notificationv1.CreateNotificationRequest) (*notificationv1.CreateNotificationResponse, error) {
	jobID := strings.TrimSpace(req.GetJobId())
	recipientID := strings.TrimSpace(req.GetRecipientId())
	channel := strings.TrimSpace(req.GetChannel())
	templateID := strings.TrimSpace(req.GetTemplateId())
	if channel == "" {
		channel = "inapp"
	}
	if jobID == "" || recipientID == "" || templateID == "" {
		return nil, status.Error(codes.InvalidArgument, "job_id, recipient_id, and template_id are required")
	}
	if channel != "inapp" && channel != "email" && channel != "push" {
		return nil, status.Error(codes.InvalidArgument, "channel must be inapp, email or push")
	}

	rendered := templates.Render(templateID, channel, req.GetPayload())

	ctx, cancel := withDefaultDeadline(ctx)
	defer cancel()

	saved, duplicate, err := s.store.Save(ctx, store.Notification{
		JobID:       jobID,
		RecipientID: recipientID,
		Channel:     channel,
		TemplateID:  templateID,
		Title:       rendered.Title,
		Body:        rendered.Body,
		Status:      store.StatusSent,
	})
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to store notification")
	}
	return &notificationv1.CreateNotificationResponse{
		Notification: toProto(*saved),
		Duplicate:    duplicate,
	}, nil
}

func withDefaultDeadline(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, defaultTimeout)
}

func toProto(n store.Notification) *notificationv1.Notification {
	out := &notificationv1.Notification{
		Id:          n.ID,
		JobId:       n.JobID,
		RecipientId: n.RecipientID,
		Channel:     n.Channel,
		TemplateId:  n.TemplateID,
		Title:       n.Title,
		Body:        n.Body,
		Status:      n.Status,
		CreatedAt:   timestamppb.New(n.CreatedAt),
	}
	if n.ReadAt != nil {
		out.ReadAt = timestamppb.New(*n.ReadAt)
	}
	return out
}

// TokenAuth rejects calls without "authorization: Bearer <token>". Health
// checks are open.
func TokenAuth(token string) grpc.UnaryServerInterceptor {
	want := []byte("Bearer " + token)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if strings.HasPrefix(info.FullMethod, "/grpc.health.v1.Health/") {
			return next(ctx, req)
		}
		got := metadata.ValueFromIncomingContext(ctx, "authorization")
		if len(got) != 1 || subtle.ConstantTimeCompare([]byte(got[0]), want) != 1 {
			return nil, status.Error(codes.Unauthenticated, "invalid or missing token")
		}
		return next(ctx, req)
	}
}
