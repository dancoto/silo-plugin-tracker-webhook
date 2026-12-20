# silo-plugin-tracker-webhook

A lightweight Silo `event_consumer.v1` plugin that forwards Silo playback and catalog events to an external [`silo-tracker-sync`](https://github.com/dancoto/silo-tracker-sync) webhook receiver.

## Subscribed Events

- `session.started`
- `session.stopped`
- `catalog.library.changed`
- `catalog.item.changed`

Each event is delivered via HTTP `POST` with:

- `Content-Type: application/json`
- `X-Silo-Event-Id`: Silo's stable event ID (for deduplication)
- `X-Silo-Event-Name`: catalog event name
- `X-Webhook-Secret`: optional shared secret (when configured)

JSON body:

```json
{
  "event_id": "...",
  "event_name": "session.stopped",
  "sent_at": "2026-12-20T18:00:00Z",
  "payload": { ... }
}
```

Any non-2xx HTTP response returns a gRPC error to Silo so Silo's durable event outbox automatically retries delivery with backoff.

## Build & Install

```bash
make test
make build
./plugin manifest
```

For cross-platform static binaries (for example `linux/amd64` inside Docker):

```bash
make build-all
```

Upload the compiled binary directly in Silo's **Admin → Plugins → Upload Plugin** UI, enter your `silo-tracker-sync` `/webhook` URL and optional shared secret, click **Check Connection**, and enable the plugin.
