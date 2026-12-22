// Package consumer reads notification.requested events from RabbitMQ
// (ltt-queue) using manual acknowledgements, bounded retries via ltt.retry,
// and dead-letter rejection without requeue=true.
package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	// RetryExchange is the RabbitMQ exchange that delays retries by 30s.
	RetryExchange = "ltt.retry"
	// RetryCountHeader tracks how many times a job has been retried.
	RetryCountHeader = "x-retry-count"
	// DefaultMaxRetries is the maximum retry publishes before rejecting to DLQ.
	DefaultMaxRetries = 3
)

// ErrPermanent signals a malformed or unprocessable job that should go
// straight to the dead-letter queue without retrying.
var ErrPermanent = errors.New("permanent failure")

// Event matches the envelope published by ltt-grpc to ltt-queue.
type Event struct {
	EventID    string          `json:"event_id"`
	EventType  string          `json:"event_type"`
	OccurredAt time.Time       `json:"occurred_at"`
	Source     string          `json:"source"`
	Version    int             `json:"version"`
	Data       NotificationJob `json:"data"`
}

// NotificationJob is the data payload inside a notification.requested event.
type NotificationJob struct {
	JobID       string            `json:"job_id"`
	Channel     string            `json:"channel"`
	RecipientID string            `json:"recipient_id"`
	TemplateID  string            `json:"template_id"`
	Payload     map[string]string `json:"payload"`
}

// Handler processes one decoded NotificationJob.
type Handler func(ctx context.Context, event Event) error

// DeliveryAction describes the broker decision taken for one delivery.
type DeliveryAction int

const (
	ActionAck DeliveryAction = iota
	ActionRetry
	ActionDeadLetter
)

// ProcessResult holds the outcome of HandleDelivery for logging and tests.
type ProcessResult struct {
	Action     DeliveryAction
	RetryCount int
	Err        error
}

// Config configures a Consumer.
type Config struct {
	URL        string
	Channels   []string
	MaxRetries int
	Prefetch   int
	Handler    Handler
	OnStatus   func(healthy bool)
}

// Consumer reads from one or more notification.<channel> queues and
// reconnects when the broker connection drops.
type Consumer struct {
	cfg Config
}

// New returns a Consumer using cfg.
func New(cfg Config) *Consumer {
	if len(cfg.Channels) == 0 {
		cfg.Channels = []string{"inapp"}
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = DefaultMaxRetries
	}
	if cfg.Prefetch <= 0 {
		cfg.Prefetch = 10
	}
	return &Consumer{cfg: cfg}
}

// Run consumes messages until ctx is canceled.
func (c *Consumer) Run(ctx context.Context) {
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			c.setStatus(false)
			return
		}
		err := c.runOnce(ctx)
		c.setStatus(false)
		if ctx.Err() != nil {
			return
		}
		log.Printf("consumer disconnected: %v; reconnecting in %s", err, backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 15*time.Second {
			backoff *= 2
		}
	}
}

func (c *Consumer) runOnce(ctx context.Context) error {
	conn, err := amqp.DialConfig(c.cfg.URL, amqp.Config{
		Heartbeat:  10 * time.Second,
		Dial:       amqp.DefaultDial(5 * time.Second),
		Properties: amqp.Table{"connection_name": "ltt-notification"},
	})
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer func() { _ = ch.Close() }()

	if err := ch.Qos(c.cfg.Prefetch, 0, false); err != nil {
		return err
	}

	deliveries := make(chan amqp.Delivery)
	for _, channel := range c.cfg.Channels {
		queueName := "notification." + channel
		msgs, err := ch.Consume(queueName, "ltt-notification-"+channel, false, false, false, false, nil)
		if err != nil {
			return fmt.Errorf("consume %s: %w", queueName, err)
		}
		go func(src <-chan amqp.Delivery) {
			for d := range src {
				select {
				case deliveries <- d:
				case <-ctx.Done():
					return
				}
			}
		}(msgs)
	}

	notifyClose := ch.NotifyClose(make(chan *amqp.Error, 1))
	c.setStatus(true)
	log.Printf("consuming queues for channels: %s", strings.Join(c.cfg.Channels, ","))

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case amqpErr, ok := <-notifyClose:
			if !ok {
				return errors.New("amqp channel closed")
			}
			return amqpErr
		case d := <-deliveries:
			c.handleAMQPDelivery(ctx, ch, d)
		}
	}
}

func (c *Consumer) handleAMQPDelivery(ctx context.Context, ch *amqp.Channel, d amqp.Delivery) {
	retryCount := readRetryCount(d.Headers)
	res := ProcessMessage(ctx, d.Body, retryCount, c.cfg.MaxRetries, c.cfg.Handler)

	switch res.Action {
	case ActionAck:
		if err := d.Ack(false); err != nil {
			log.Printf("ack failed job_id=%q: %v", d.MessageId, err)
		}
	case ActionRetry:
		headers := cloneHeaders(d.Headers)
		headers[RetryCountHeader] = int32(res.RetryCount)
		routingKey := d.RoutingKey
		if routingKey == "" {
			routingKey = "inapp"
		}
		pubErr := ch.PublishWithContext(ctx, RetryExchange, routingKey, false, false, amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			MessageId:    d.MessageId,
			Type:         d.Type,
			Timestamp:    d.Timestamp,
			Headers:      headers,
			Body:         d.Body,
		})
		if pubErr != nil {
			log.Printf("retry publish failed job_id=%q attempt=%d: %v (rejecting to dlq)", d.MessageId, res.RetryCount, pubErr)
			_ = d.Reject(false)
			return
		}
		if err := d.Ack(false); err != nil {
			log.Printf("ack after retry failed job_id=%q: %v", d.MessageId, err)
		}
		log.Printf("scheduled retry job_id=%q channel=%s attempt=%d err=%v", d.MessageId, routingKey, res.RetryCount, res.Err)
	case ActionDeadLetter:
		if err := d.Reject(false); err != nil {
			log.Printf("reject to dlq failed job_id=%q: %v", d.MessageId, err)
		}
		log.Printf("dead-lettered job_id=%q attempt=%d err=%v", d.MessageId, retryCount, res.Err)
	}
}

// ProcessMessage decodes one message body, invokes handler, and decides
// whether to ack, retry via ltt.retry, or dead-letter (reject with requeue=false).
// It never logs message bodies.
func ProcessMessage(ctx context.Context, body []byte, retryCount, maxRetries int, handler Handler) ProcessResult {
	var event Event
	if err := json.Unmarshal(body, &event); err != nil {
		return ProcessResult{Action: ActionDeadLetter, RetryCount: retryCount, Err: fmt.Errorf("%w: invalid json", ErrPermanent)}
	}
	if err := validateEvent(event); err != nil {
		return ProcessResult{Action: ActionDeadLetter, RetryCount: retryCount, Err: fmt.Errorf("%w: %v", ErrPermanent, err)}
	}
	if err := handler(ctx, event); err != nil {
		if errors.Is(err, ErrPermanent) || retryCount >= maxRetries {
			return ProcessResult{Action: ActionDeadLetter, RetryCount: retryCount, Err: err}
		}
		return ProcessResult{Action: ActionRetry, RetryCount: retryCount + 1, Err: err}
	}
	return ProcessResult{Action: ActionAck, RetryCount: retryCount}
}

func validateEvent(event Event) error {
	if strings.TrimSpace(event.Data.JobID) == "" {
		return errors.New("data.job_id is required")
	}
	if strings.TrimSpace(event.Data.RecipientID) == "" {
		return errors.New("data.recipient_id is required")
	}
	switch strings.TrimSpace(event.Data.Channel) {
	case "inapp", "email", "push":
		return nil
	default:
		return errors.New("data.channel must be inapp, email or push")
	}
}

func readRetryCount(headers amqp.Table) int {
	if headers == nil {
		return 0
	}
	switch v := headers[RetryCountHeader].(type) {
	case int:
		return v
	case int8:
		return int(v)
	case int16:
		return int(v)
	case int32:
		return int(v)
	case int64:
		return int(v)
	default:
		return 0
	}
}

func cloneHeaders(src amqp.Table) amqp.Table {
	dst := make(amqp.Table, len(src)+1)
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func (c *Consumer) setStatus(healthy bool) {
	if c.cfg.OnStatus != nil {
		c.cfg.OnStatus(healthy)
	}
}
