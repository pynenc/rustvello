#!/usr/bin/env bash
# Run Python tasks on a MongoDB replica set and RabbitMQ, both removed at the end.
set -euo pipefail
name=rustvello-python-services-$$
trap 'docker rm -fv "$name-mongo" "$name-rabbitmq" >/dev/null 2>&1 || true' EXIT
docker run -d --name "$name-mongo" -p 127.0.0.1::27017 mongo:7 --replSet rs0 >/dev/null
docker run -d --name "$name-rabbitmq" -p 127.0.0.1::5672 rabbitmq:3.13.7-alpine >/dev/null
port() { docker port "$1" "$2" | head -n 1 | sed 's/.*://'; }
ready() { # what, command...
  local what=$1; shift
  for _ in $(seq 90); do "$@" >/dev/null 2>&1 && return; sleep 1; done
  echo "$what did not start" >&2; docker logs --tail 20 "$name-$what" >&2; exit 1
}
ready mongo docker exec "$name-mongo" mongosh --quiet --eval \
  'try { rs.status() } catch { rs.initiate({_id: "rs0", members: [{_id: 0, host: "localhost:27017"}]}) }; if (!db.hello().isWritablePrimary) quit(1)'
ready rabbitmq docker exec "$name-rabbitmq" rabbitmq-diagnostics -q check_port_connectivity
export RUSTVELLO_MONGODB_URI="mongodb://127.0.0.1:$(port "$name-mongo" 27017)/?directConnection=true"
export RUSTVELLO_RABBITMQ_URI="amqp://guest:guest@127.0.0.1:$(port "$name-rabbitmq" 5672)/%2f"
uv run python -m pytest py-rustvello/tests/test_service_backends.py -p no:cacheprovider -v
