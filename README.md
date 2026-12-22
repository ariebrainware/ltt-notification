# ltt-notification

Go notification microservice for the LTT stack. It consumes notification jobs from RabbitMQ (`ltt-queue`), stores them idempotently by `job_id`, and exposes a gRPC API (`ltt.notification.v1.NotificationService`) for `basis-data-ltt`.

```
basis-data-ltt --gRPC--> ltt-grpc --AMQP--> ltt-queue --AMQP--> ltt-notification
basis-data-ltt --gRPC------------------------------------------> ltt-notification
```

## Run

It starts from `docker-compose.yml` in `ltt-infrastructure`. Set `RABBITMQ_CONSUMER_PASSWORD` and `NOTIFICATION_GRPC_TOKEN` in the root `.env`, then run:

```bash
docker compose up --build ltt-notification
```

It listens on port `50052` (standard gRPC health checks require no token; all `NotificationService` RPCs require `authorization: Bearer <NOTIFICATION_GRPC_TOKEN>`).

## Deploy

Every push to `main` runs `.github/workflows/ci-cd.yml`: it tests, pushes the image to GHCR, and runs [`deploy/deploy.sh`](deploy/deploy.sh) on the production server. Pull requests only run the tests. If the new container does not become healthy, the script starts the previous one again.

One-time setup:

1. Register a self-hosted runner for this repository on the production server, with the label `ltt-notification-runner`.
2. Add these repository secrets: `RABBITMQ_CONSUMER_PASSWORD` (same as in `ltt-queue`) and `NOTIFICATION_GRPC_TOKEN` (same as in `basis-data-ltt`).

Deploy `ltt-queue` first: the service is healthy only when it can log in to RabbitMQ. It joins `baota_net`, persists SQLite data in the `ltt-notification-data` volume (`/data/notifications.db`), and publishes no port; callers on that network use `ltt-notification:50052`.

## Contract

See [`proto/ltt/notification/v1/notification.proto`](proto/ltt/notification/v1/notification.proto):

- `ListNotifications` — list notifications for a recipient (supports `unread_only`, `limit`, `offset`)
- `GetUnreadCount` — unread count for badge display
- `MarkNotificationRead` — mark one notification read
- `MarkAllNotificationsRead` — mark all unread notifications read for a recipient
- `CreateNotification` — direct idempotent insert (for internal callers skipping the queue)

Regenerate Go code after editing the proto, then copy `gen/ltt/notification/v1/` to `basis-data-ltt/notification/notificationv1/`:

```bash
go run github.com/bufbuild/buf/cmd/buf@v1.76.0 generate
```

## Develop

```bash
go test ./...
```
