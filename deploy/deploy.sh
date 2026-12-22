#!/usr/bin/env bash
# Replaces the running ltt-notification container with IMAGE. Goes back to the
# previous container if the new one does not become healthy.
# Usage: deploy.sh IMAGE
set -euo pipefail

IMAGE=${1:?usage: deploy.sh IMAGE}
NAME=${CONTAINER_NAME:-ltt-notification}
NETWORK=${DOCKER_NETWORK:-baota_net}
VOLUME=${DATA_VOLUME:-ltt-notification-data}
BROKER=${RABBITMQ_HOST:-ltt-queue}
CHANNELS=${NOTIFICATION_CHANNELS:-inapp}
PREVIOUS="$NAME-previous"

: "${RABBITMQ_CONSUMER_PASSWORD:?is not set}"
: "${NOTIFICATION_GRPC_TOKEN:?is not set}"
export RABBITMQ_PASSWORD="$RABBITMQ_CONSUMER_PASSWORD" NOTIFICATION_GRPC_TOKEN

exists() { docker container inspect "$1" >/dev/null 2>&1; }

start() {
    # The port is not published: callers use ltt-notification:50052 on the network.
    docker run -d --name "$NAME" --restart=always \
        --network "$NETWORK" \
        -v "$VOLUME:/data" \
        -e GRPC_PORT=50052 \
        -e NOTIFICATION_DB_PATH=/data/notifications.db \
        -e NOTIFICATION_CHANNELS="$CHANNELS" \
        -e RABBITMQ_HOST="$BROKER" \
        -e RABBITMQ_PASSWORD \
        -e NOTIFICATION_GRPC_TOKEN \
        "$IMAGE"
}

healthy() {
    for _ in $(seq 60); do
        case "$(docker inspect -f '{{.State.Health.Status}}' "$NAME")" in
            healthy) return 0 ;;
            unhealthy) return 1 ;;
        esac
        sleep 2
    done
    return 1
}

docker image inspect "$IMAGE" >/dev/null 2>&1 || docker pull "$IMAGE"
docker network inspect "$NETWORK" >/dev/null 2>&1 || docker network create "$NETWORK"

# Recover from a deploy that was cut off between stopping and starting.
if exists "$PREVIOUS"; then
    if exists "$NAME"; then docker rm -f "$PREVIOUS"; else docker rename "$PREVIOUS" "$NAME"; fi
fi
if exists "$NAME"; then
    docker stop -t 15 "$NAME"
    docker rename "$NAME" "$PREVIOUS"
fi

if start && healthy; then
    if exists "$PREVIOUS"; then docker rm "$PREVIOUS"; fi
    echo "Deployed $IMAGE"
    exit 0
fi

echo "Deploy of $IMAGE failed. The service is healthy only when it can log in to $BROKER. Last logs:" >&2
docker logs --tail 50 "$NAME" >&2 || true
docker rm -f "$NAME" || true
if exists "$PREVIOUS"; then
    docker rename "$PREVIOUS" "$NAME"
    docker start "$NAME"
    echo "Went back to the previous container." >&2
fi
exit 1
