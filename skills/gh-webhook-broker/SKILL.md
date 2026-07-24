---
name: gh-webhook-broker
description: Operate the gh-webhook-broker CLI to receive GitHub development webhooks locally, wait for matching events, stream events as JSON, or forward events to an HTTP service. Use when an agent needs to start or connect to the broker, choose repository or organisation scopes and event types, write CEL event filters, configure Unix or TCP broker addresses, preserve webhook signatures, or troubleshoot broker authentication and subscriptions.
---

# GitHub Webhook Broker

Use `gh-webhook-broker` to create temporary GitHub development webhooks and distribute their events to local clients without exposing a public HTTP endpoint.

## Choose the operation

- Run `gh-webhook-broker daemon` to manage GitHub hooks and WebSocket connections.
- Run `gh-webhook-broker wait` to print the first matching event payload and then exit successfully.
- Run `gh-webhook-broker subscribe` to print matching events as newline-delimited JSON.
- Run `gh-webhook-broker forward` to reproduce matching events as HTTP `POST` requests to another service.

The standalone names `gh-webhook-wait`, `gh-webhook-subscribe`, and `gh-webhook-forward` provide the same client operations. Prefer subcommands when the standalone links may not be installed.

## Prepare authentication and signatures

Ensure the daemon can obtain a token from `GH_TOKEN`, `GITHUB_TOKEN`, or an existing `gh auth login`. The token must be able to administer webhooks for every requested repository or organisation.

Use one unpredictable webhook secret for the daemon and every client that must verify signatures:

```bash
export GH_WEBHOOK_SECRET="$(openssl rand -hex 32)"
```

Keep the value private and reuse it across separately launched processes. The daemon supplies it when creating the GitHub webhook. GitHub signs the exact payload in `X-Hub-Signature-256`; the daemon verifies it before dispatch, and clients verify it again before consuming or forwarding.

If neither `GH_WEBHOOK_SECRET` nor `--secret` is set, GitHub signing and local verification are disabled. Do not claim that an event was signature-verified in that configuration.

## Run the daemon

Start one daemon and keep it running while clients subscribe:

```bash
gh-webhook-broker daemon
```

Use `--debug` for diagnostic logging. Use `--github-host` or `GH_HOST` for a non-default GitHub host.

The default address is the Unix socket at `$XDG_RUNTIME_DIR/gh-webhook-broker.sock`, with a per-user fallback when `XDG_RUNTIME_DIR` is unset. Specify one or more listeners when required:

```bash
gh-webhook-broker daemon \
  --socket unix:///tmp/gh-webhook-broker.sock \
  --socket tcp://127.0.0.1:8080
```

Do not start another daemon on an active Unix socket or TCP address. Stop the daemon with `SIGINT` or `SIGTERM` so it can remove managed hooks cleanly.

## Select events and scopes

Every client requires at least one `--event` and at least one `--repo` or `--org`.

```bash
gh-webhook-broker subscribe \
  --repo owner/repository \
  --event push
```

Repeat flags to combine values:

```bash
gh-webhook-broker subscribe \
  --repo owner/api \
  --repo owner/web \
  --event push \
  --event pull_request
```

Use `--event '*'` for every supported event. Repository values must use `owner/repository`; organisation values must contain only the organisation name.

Pass `--addr` to a client when it should not use the default socket:

```bash
gh-webhook-broker subscribe \
  --addr tcp://127.0.0.1:8080 \
  --repo owner/repository \
  --event push
```

## Wait for one event

Use `wait` for shell workflows that only need to block until a condition becomes true:

```bash
gh-webhook-broker wait \
  --repo owner/repository \
  --event pull_request \
  --match 'event.action == "opened" && !event.pull_request.draft'
```

Expect the raw matching event payload on stdout. Pass `--silent` or `-s` when a workflow only needs the exit status:

```bash
gh-webhook-broker wait \
  --silent \
  --repo owner/repository \
  --event push
```

## Stream events

Use `subscribe` when another process or an agent needs event data:

```bash
gh-webhook-broker subscribe \
  --org example \
  --event push
```

Read one JSON object per line. Each object contains `type`, `scope`, and the original JSON `payload`.

## Forward events

Use `forward` when a local service already exposes a GitHub webhook handler:

```bash
gh-webhook-broker forward \
  --repo owner/repository \
  --event push \
  --url http://127.0.0.1:3000/github/webhooks
```

The forwarder preserves the original body and GitHub headers, including delivery identifiers and signatures. It stops if the receiver cannot be reached or returns a non-2xx response.

## Filter with CEL

Pass a CEL expression to `--match`. Use these variables:

- `type`: GitHub event type.
- `event`: decoded event payload.
- `repo`: repository scope name.
- `scope`: repository name or an `orgs/name` organisation scope.

Examples:

```bash
gh-webhook-broker wait \
  --repo owner/repository \
  --event check_run \
  --match 'event.action == "completed" && event.check_run.conclusion == "success"'
```

```bash
gh-webhook-broker subscribe \
  --repo owner/repository \
  --event push \
  --match 'event.ref == "refs/heads/main"'
```

Use GitHub webhook payload field names exactly as delivered. If uncertain about a payload shape, subscribe without `--match`, inspect a representative event, and then add the filter.

## Diagnose failures

- For missing authentication, set `GH_TOKEN` or run `gh auth login`, then confirm the token has webhook administration access.
- For signature failures, confirm the daemon and client use the identical `GH_WEBHOOK_SECRET` or `--secret` value.
- For connection failures, confirm the daemon is running and the client `--addr` matches a daemon `--socket`.
- For an invalid scope, use `owner/repository` with `--repo` or a bare organisation name with `--org`.
- For no matching events, verify the `--event`, scope, and CEL expression separately before combining them.
- For an HTTP forwarding failure, inspect the receiver response and confirm its route accepts `POST` requests.
