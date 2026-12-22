// Command ltt-notification consumes notification jobs from RabbitMQ (ltt-queue),
// persists them idempotently, and serves the ltt.notification.v1 gRPC API for
// basis-data-ltt.
package main

import (
	"context"
	"log"
	"net"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	notificationv1 "github.com/ariebrainware/ltt-notification/gen/ltt/notification/v1"
	"github.com/ariebrainware/ltt-notification/internal/consumer"
	"github.com/ariebrainware/ltt-notification/internal/server"
	"github.com/ariebrainware/ltt-notification/internal/store"
	"github.com/ariebrainware/ltt-notification/internal/templates"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func main() {
	port := env("GRPC_PORT", "50052")
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		healthcheck(port)
		return
	}

	token := requireEnv("NOTIFICATION_GRPC_TOKEN")
	dbPath := env("NOTIFICATION_DB_PATH", "data/notifications.db")
	st, err := store.OpenSQLite(dbPath)
	if err != nil {
		log.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	lis, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}

	srv := grpc.NewServer(grpc.UnaryInterceptor(server.TokenAuth(token)))
	notificationv1.RegisterNotificationServiceServer(srv, server.New(st))
	hs := health.NewServer()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	healthpb.RegisterHealthServer(srv, hs)

	if rmqPass := os.Getenv("RABBITMQ_PASSWORD"); rmqPass != "" {
		amqpURL := url.URL{
			Scheme: "amqp",
			User:   url.UserPassword(env("RABBITMQ_USER", "ltt-notification"), rmqPass),
			Host:   net.JoinHostPort(env("RABBITMQ_HOST", "ltt-queue"), env("RABBITMQ_PORT", "5672")),
			Path:   "/",
		}
		channels := parseChannels(env("NOTIFICATION_CHANNELS", "inapp"))
		maxRetries := envInt("NOTIFICATION_MAX_RETRIES", consumer.DefaultMaxRetries)

		c := consumer.New(consumer.Config{
			URL:        amqpURL.String(),
			Channels:   channels,
			MaxRetries: maxRetries,
			Handler:    makeHandler(st),
			OnStatus: func(healthy bool) {
				state := healthpb.HealthCheckResponse_NOT_SERVING
				if healthy {
					state = healthpb.HealthCheckResponse_SERVING
				}
				hs.SetServingStatus("", state)
			},
		})
		go c.Run(ctx)
	} else {
		// Allow running the gRPC API standalone without a broker in local tests.
		log.Println("RABBITMQ_PASSWORD not set; running gRPC API without queue consumer")
		hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	}

	go func() {
		<-ctx.Done()
		log.Println("shutting down")
		hs.Shutdown()
		time.AfterFunc(8*time.Second, srv.Stop)
		srv.GracefulStop()
	}()

	log.Printf("ltt-notification gRPC server listening on :%s", port)
	if err := srv.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}

func makeHandler(st *store.Store) consumer.Handler {
	return func(ctx context.Context, event consumer.Event) error {
		job := event.Data
		rendered := templates.Render(job.TemplateID, job.Channel, job.Payload)
		createdAt := event.OccurredAt
		if createdAt.IsZero() {
			createdAt = time.Now().UTC()
		}
		_, duplicate, err := st.Save(ctx, store.Notification{
			JobID:       job.JobID,
			RecipientID: job.RecipientID,
			Channel:     job.Channel,
			TemplateID:  job.TemplateID,
			Title:       rendered.Title,
			Body:        rendered.Body,
			Status:      store.StatusSent,
			CreatedAt:   createdAt,
		})
		if err != nil {
			return err
		}
		if duplicate {
			log.Printf("skipped duplicate job_id=%q channel=%s", job.JobID, job.Channel)
			return nil
		}
		log.Printf("stored notification job_id=%q channel=%s recipient_id=%q template=%q", job.JobID, job.Channel, job.RecipientID, job.TemplateID)
		return nil
	}
}

func parseChannels(raw string) []string {
	var out []string
	for _, ch := range strings.Split(raw, ",") {
		ch = strings.TrimSpace(strings.ToLower(ch))
		if ch == "inapp" || ch == "email" || ch == "push" {
			out = append(out, ch)
		}
	}
	if len(out) == 0 {
		return []string{"inapp"}
	}
	return out
}

func healthcheck(port string) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, err := grpc.NewClient("localhost:"+port, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	resp, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		log.Fatal(err)
	}
	if resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		log.Fatalf("status: %s", resp.GetStatus())
	}
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}

func requireEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		log.Fatalf("%s is required", key)
	}
	return v
}
