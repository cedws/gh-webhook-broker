# gh-webhook-broker

A daemon that subscribes to GitHub development webhooks and brokers events to local subscribers without requiring a publicly reachable endpoint.

> [!CAUTION]
> GitHub development webhooks are intended for local development and testing. Do not rely on them for critical or production workloads.
> GitHub allows only one person to use webhook forwarding at a time for each repository or organisation. Running another broker or `gh webhook forward` against the same scope will fail with a `Hook already exists` error.

## Overview

`gh-webhook-broker` is a multicall binary with four modes:

- **`gh-webhook-broker daemon`** — Runs the broker daemon. Creates GitHub dev webhooks on demand, maintains websocket connections to receive events, and fans them out to connected subscribers.
- **`gh-webhook-wait`** — Connects to the broker, subscribes to specific events, and exits when a matching event arrives.
- **`gh-webhook-subscribe`** — Connects to the broker, subscribes to specific event types, and streams matching events to stdout.
- **`gh-webhook-forward`** — Connects to the broker and forwards matching events as HTTP webhook requests to a local service.

The binary uses argv[0] dispatch: symlink or rename it to `gh-webhook-wait`, `gh-webhook-subscribe`, or `gh-webhook-forward` to invoke those modes directly. On systems where symlinks aren't available (e.g. Windows), the same functionality is available via subcommands:

```bash
gh-webhook-broker wait --event=push --repo=cedws/gh-webhook-broker
gh-webhook-broker subscribe --event=push --repo=cedws/gh-webhook-broker
gh-webhook-broker forward --event=push --repo=cedws/gh-webhook-broker --url=http://localhost:8080/webhooks
```

## Prerequisites

- A GitHub token provided through `GH_TOKEN` or `GITHUB_TOKEN`, or GitHub CLI (`gh`) authenticated with `gh auth login`.
- The token needs the `repo` scope for repository webhooks and the `admin:org_hook` scope for organisation webhooks.

## Usage

### Start the broker

```bash
gh-webhook-broker daemon --debug
```

By default the broker listens on a Unix socket at `$XDG_RUNTIME_DIR/gh-webhook-broker.sock`. You can override the listen address with `--socket` (repeatable), accepting `unix:///path/to/sock` or `tcp://host:port`:

```bash
# TCP only
gh-webhook-broker daemon --socket tcp://127.0.0.1:8080

# Both Unix socket and TCP
gh-webhook-broker daemon --socket unix:///tmp/ghwb.sock --socket tcp://127.0.0.1:8080
```

### Wait for a specific event

Block until a pull request is opened on a repo:

```bash
gh-webhook-wait --repo=cedws/iapc --event=pull_request \
  --match 'event.action == "opened" && !event.pull_request.draft'
```

Wait for CI to finish on a pull request (check run completes with a conclusion):

```bash
gh-webhook-wait --repo=cedws/iapc --event=check_run \
  --match 'event.action == "completed" && event.check_run.conclusion == "success"'
```

### Stream events to stdout

Stream all push events from an org:

```bash
gh-webhook-subscribe --org=acme-corp --event=push
```

Connect to a remote broker over TCP:

```bash
gh-webhook-subscribe --addr tcp://127.0.0.1:8080 --repo=cedws/iapc --event=push
```

### Forward events to a webhook receiver

Forward matching events to a service that expects GitHub webhook requests:

```bash
gh-webhook-forward --repo=cedws/iapc --event=push \
  --url=http://localhost:8080/webhooks
```

The broker verifies `X-Hub-Signature-256` before dispatching an event when a secret is configured. The wait, subscribe, and forward clients also verify the signature before consuming an event. Set `GH_WEBHOOK_SECRET` for the daemon and clients, or pass the same `--secret` value to each process:

```bash
export GH_WEBHOOK_SECRET="$(openssl rand -hex 32)"
gh-webhook-broker daemon
gh-webhook-forward --repo=cedws/iapc --event=push \
  --url=http://localhost:8080/webhooks
```

The forwarder sends an HTTP `POST` with the original JSON body and GitHub webhook headers, including `X-GitHub-Event`, `X-GitHub-Delivery`, and `X-Hub-Signature-256`. Signature verification remains valid for the receiving service because the payload bytes are not changed.

Forwarding stops and reports an error if the receiver cannot be reached or returns a non-2xx response.

### Flags

```
gh-webhook-broker daemon [--github-host=github.com] [--socket=ADDR] [--secret=SECRET] [--debug]
gh-webhook-wait      --event=TYPE [--event=...] [--repo=owner/repo] [--org=name] [--match=CEL] [--addr=ADDR] [--secret=SECRET] [--silent]
gh-webhook-subscribe --event=TYPE [--event=...] [--repo=owner/repo] [--org=name] [--match=CEL] [--addr=ADDR] [--secret=SECRET]
gh-webhook-forward   --event=TYPE --url=URL [--event=...] [--repo=owner/repo] [--org=name] [--match=CEL] [--addr=ADDR] [--secret=SECRET]
```

`--socket` (daemon) and `--addr` (wait/subscribe/forward) accept `unix:///path/to/sock`, `tcp://host:port`, or a bare path (treated as Unix). Both `--repo` and `--org` are repeatable to subscribe to multiple scopes at once.

### CEL matching

The `--match` flag takes a [CEL](https://cel.dev) expression evaluated against each event. Available variables:

- `type` — the GitHub event type (e.g. `"push"`, `"pull_request"`)
- `event` — the parsed JSON payload as a map
- `repo` — the scope name (e.g. `"cedws/iapc"`)
- `scope` — the full scope string (e.g. `"cedws/iapc"` or `"orgs/acme"`)

Examples:

```bash
# PR opened, not a draft
--match 'type == "pull_request" && event.action == "opened" && !event.pull_request.draft'

# Push to main
--match 'event.ref == "refs/heads/main"'

# Issue labeled "bug"
--match 'event.action == "labeled" && event.label.name == "bug"'
```

### Output format

`gh-webhook-subscribe` prints one JSON object per line, each containing the event type, scope, and payload:

```json
{"type":"push","scope":{"kind":"repo","name":"cedws/iapc"},"payload":{"ref":"refs/heads/main",...}}
```

`gh-webhook-wait` prints the matching event payload and exits. Pass `--silent` or `-s` to exit without output.

`gh-webhook-forward` sends each matching event to its configured URL as a GitHub-style webhook request and does not write event payloads to stdout.

## How it works

The broker manages GitHub dev webhooks (the same mechanism used by `gh webhook forward`). Dev webhooks provide a websocket URL alongside the standard webhook; GitHub streams events over the websocket without requiring a publicly reachable server.

When a subscriber connects to the broker:

1. The broker computes the union of event types needed across all active subscribers for that repo/org.
2. If no dev webhook exists, one is created with the desired events and activated.
3. As subscribers change, the broker patches its dev webhook with the updated event set.
4. Events arriving over the websocket are evaluated against each subscriber's CEL filter and delivered as newline-delimited JSON or forwarded as HTTP webhook requests.

When the last subscriber for a scope disconnects, the broker deletes the dev webhook.
