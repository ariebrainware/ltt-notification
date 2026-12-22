// Package store persists notifications and enforces idempotency by job_id.
package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const (
	// StatusSent indicates a notification was stored/delivered.
	StatusSent = "sent"
	// StatusSkipped indicates delivery was skipped (for example by preference).
	StatusSkipped = "skipped"
	// StatusFailed indicates delivery failed permanently.
	StatusFailed = "failed"

	defaultLimit = 20
	maxLimit     = 100
)

// ErrNotFound is returned when a notification does not exist for the recipient.
var ErrNotFound = errors.New("notification not found")

// Notification is the persisted record for one notification job.
type Notification struct {
	ID          string     `gorm:"primaryKey;size:64"`
	JobID       string     `gorm:"uniqueIndex;not null;size:255"`
	RecipientID string     `gorm:"index:idx_recipient_created;not null;size:64"`
	Channel     string     `gorm:"not null;size:32"`
	TemplateID  string     `gorm:"not null;size:128"`
	Title       string     `gorm:"not null;size:255"`
	Body        string     `gorm:"not null;type:text"`
	Status      string     `gorm:"not null;size:32;default:sent"`
	CreatedAt   time.Time  `gorm:"index:idx_recipient_created;not null"`
	ReadAt      *time.Time `gorm:"index"`
}

// ListOptions filters and paginates notifications for a recipient.
type ListOptions struct {
	RecipientID string
	UnreadOnly  bool
	Limit       int
	Offset      int
}

// Store wraps a GORM database handle for notification persistence.
type Store struct {
	db *gorm.DB
}

// OpenSQLite opens (or creates) a SQLite database at path and migrates the
// notifications schema.
func OpenSQLite(path string) (*Store, error) {
	if path == "" {
		path = "data/notifications.db"
	}
	if !strings.HasPrefix(path, "file:") && path != ":memory:" {
		if dir := filepath.Dir(path); dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o750); err != nil {
				return nil, fmt.Errorf("create db dir: %w", err)
			}
		}
	}

	db, err := gorm.Open(sqlite.Open(path), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	if err := db.AutoMigrate(&Notification{}); err != nil {
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return &Store{db: db}, nil
}

// Save stores n idempotently by JobID. If a record with the same JobID already
// exists, it returns that record with duplicate=true and nil error.
func (s *Store) Save(ctx context.Context, n Notification) (*Notification, bool, error) {
	if strings.TrimSpace(n.JobID) == "" {
		return nil, false, errors.New("job_id is required")
	}
	if strings.TrimSpace(n.RecipientID) == "" {
		return nil, false, errors.New("recipient_id is required")
	}
	if n.ID == "" {
		n.ID = uuid.NewString()
	}
	if n.Status == "" {
		n.Status = StatusSent
	}
	if n.CreatedAt.IsZero() {
		n.CreatedAt = time.Now().UTC()
	}

	err := s.db.WithContext(ctx).Create(&n).Error
	if err == nil {
		return &n, false, nil
	}
	if isUniqueError(err) {
		var existing Notification
		if findErr := s.db.WithContext(ctx).Where("job_id = ?", n.JobID).First(&existing).Error; findErr == nil {
			return &existing, true, nil
		}
	}
	return nil, false, err
}

// List returns notifications for opts.RecipientID ordered newest first along
// with the total count matching the filter.
func (s *Store) List(ctx context.Context, opts ListOptions) ([]Notification, int64, error) {
	limit := opts.Limit
	if limit <= 0 {
		limit = defaultLimit
	}
	if limit > maxLimit {
		limit = maxLimit
	}
	offset := opts.Offset
	if offset < 0 {
		offset = 0
	}

	q := s.db.WithContext(ctx).Model(&Notification{}).Where("recipient_id = ?", opts.RecipientID)
	if opts.UnreadOnly {
		q = q.Where("read_at IS NULL")
	}

	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}

	var items []Notification
	if err := q.Order("created_at DESC, id DESC").Limit(limit).Offset(offset).Find(&items).Error; err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// UnreadCount returns the number of unread notifications for recipientID.
func (s *Store) UnreadCount(ctx context.Context, recipientID string) (int64, error) {
	var count int64
	err := s.db.WithContext(ctx).Model(&Notification{}).
		Where("recipient_id = ? AND read_at IS NULL", recipientID).
		Count(&count).Error
	return count, err
}

// MarkRead marks notification id as read for recipientID. Calling it on an
// already-read notification is a safe no-op and returns the existing record.
func (s *Store) MarkRead(ctx context.Context, id, recipientID string) (*Notification, error) {
	var n Notification
	err := s.db.WithContext(ctx).Where("id = ? AND recipient_id = ?", id, recipientID).First(&n).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if n.ReadAt != nil {
		return &n, nil
	}
	now := time.Now().UTC()
	if err := s.db.WithContext(ctx).Model(&n).Update("read_at", &now).Error; err != nil {
		return nil, err
	}
	n.ReadAt = &now
	return &n, nil
}

// MarkAllRead marks all unread notifications for recipientID as read and
// returns the number of updated rows.
func (s *Store) MarkAllRead(ctx context.Context, recipientID string) (int64, error) {
	now := time.Now().UTC()
	res := s.db.WithContext(ctx).Model(&Notification{}).
		Where("recipient_id = ? AND read_at IS NULL", recipientID).
		Update("read_at", &now)
	return res.RowsAffected, res.Error
}

// Ping verifies that the underlying SQL connection is reachable.
func (s *Store) Ping(ctx context.Context) error {
	sqlDB, err := s.db.DB()
	if err != nil {
		return err
	}
	return sqlDB.PingContext(ctx)
}

// Close closes the underlying SQL connection.
func (s *Store) Close() error {
	sqlDB, err := s.db.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}

func isUniqueError(err error) bool {
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique constraint") || strings.Contains(msg, "duplicate")
}
