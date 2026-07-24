package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/alecthomas/kong"
	"go.cedwards.xyz/gh-webhook-broker/pkg/broker"
	"go.cedwards.xyz/gh-webhook-broker/pkg/version"
)

type mode string

const (
	daemonMode    mode = "daemon"
	waitMode      mode = "wait"
	subscribeMode mode = "subscribe"
	forwardMode   mode = "forward"
)

type cli struct {
	Debug bool `help:"Enable debug logging."`

	Daemon    daemonCmd    `cmd:"" name:"daemon" help:"Run the broker daemon."`
	Wait      waitCmd      `cmd:"" name:"wait" help:"Connect to the broker, print the first matching event payload, and exit."`
	Subscribe subscribeCmd `cmd:"" name:"subscribe" help:"Connect to the broker and stream matching events to stdout."`
	Forward   forwardCmd   `cmd:"" name:"forward" help:"Connect to the broker and forward matching events to a webhook URL."`
	Version   versionCmd   `cmd:"" name:"version" help:"Print the broker version."`
}

type daemonCmd struct {
	GitHubHost string   `name:"github-host" short:"H" default:"github.com" env:"GH_HOST" help:"GitHub host name."`
	Socket     []string `name:"socket" short:"s" help:"Listen address (repeatable). Accepts unix:///path/to/sock or tcp://host:port. Defaults to the Unix socket at $XDG_RUNTIME_DIR/gh-webhook-broker.sock."`
	Secret     string   `name:"secret" short:"S" env:"GH_WEBHOOK_SECRET" help:"Webhook secret for incoming events."`
}

type waitCmd struct {
	Events []string `name:"event" short:"E" required:"" help:"GitHub event types to wait for (repeatable). Use '*' for all events."`
	Repo   []string `name:"repo" short:"R" help:"Restrict to a repo (owner/repo). Repeatable."`
	Org    []string `name:"org" short:"O" help:"Restrict to an org. Repeatable."`
	Match  string   `name:"match" short:"M" help:"CEL expression to filter events."`
	Addr   string   `name:"addr" short:"a" help:"Broker address. Unix socket path (default) or tcp://host:port."`
	Secret string   `name:"secret" short:"S" env:"GH_WEBHOOK_SECRET" help:"Webhook secret used to verify incoming events."`
	Silent bool     `name:"silent" short:"s" help:"Exit without printing the matching event payload."`
}

type subscribeCmd struct {
	Events []string `name:"event" short:"E" required:"" help:"GitHub event types to subscribe to (repeatable). Use '*' for all events."`
	Repo   []string `name:"repo" short:"R" help:"Restrict to a repo (owner/repo). Repeatable."`
	Org    []string `name:"org" short:"O" help:"Restrict to an org. Repeatable."`
	Match  string   `name:"match" short:"M" help:"CEL expression to filter events."`
	Addr   string   `name:"addr" short:"a" help:"Broker address. Unix socket path (default) or tcp://host:port."`
	Secret string   `name:"secret" short:"S" env:"GH_WEBHOOK_SECRET" help:"Webhook secret used to verify incoming events."`
}

type forwardCmd struct {
	Events []string `name:"event" short:"E" required:"" help:"GitHub event types to forward (repeatable). Use '*' for all events."`
	Repo   []string `name:"repo" short:"R" help:"Restrict to a repo (owner/repo). Repeatable."`
	Org    []string `name:"org" short:"O" help:"Restrict to an org. Repeatable."`
	Match  string   `name:"match" short:"M" help:"CEL expression to filter events."`
	Addr   string   `name:"addr" short:"a" help:"Broker address. Unix socket path (default) or tcp://host:port."`
	URL    string   `name:"url" short:"U" required:"" help:"Webhook URL to receive forwarded events."`
	Secret string   `name:"secret" short:"S" env:"GH_WEBHOOK_SECRET" help:"Webhook secret used to verify incoming events."`
}

type versionCmd struct{}

const forwardRequestTimeout = 10 * time.Second

var forwardHTTPClient = &http.Client{Timeout: forwardRequestTimeout}

func (c *daemonCmd) Run(global *cli) error {
	ctx, stop := signalCtx()
	defer stop()

	cfg := broker.Config{
		GitHubHost: c.GitHubHost,
		Addrs:      c.Socket,
		Secret:     c.Secret,
		Debug:      global.Debug,
	}
	return broker.Run(ctx, cfg)
}

func (c *waitCmd) Run(global *cli) error {
	return runClient(c.Addr, c.Repo, c.Org, c.Events, c.Match, c.Secret, clientModeWait, c.Silent)
}

func (c *subscribeCmd) Run(global *cli) error {
	return runClient(c.Addr, c.Repo, c.Org, c.Events, c.Match, c.Secret, clientModeSubscribe, false)
}

func (c *forwardCmd) Run(global *cli) error {
	return runForwardClient(c.Addr, c.Repo, c.Org, c.Events, c.Match, c.URL, c.Secret)
}

func (c *versionCmd) Run(global *cli) error {
	fmt.Println(version.String())
	return nil
}

type clientMode int

const (
	clientModeWait clientMode = iota
	clientModeSubscribe
)

type eventClient interface {
	NextEvent(context.Context) (*broker.Event, error)
}

func runClient(addr string, repos, orgs []string, events []string, match, secret string, mode clientMode, silent bool) error {
	client, err := subscribeClient(addr, repos, orgs, events, match)
	if err != nil {
		return err
	}
	defer client.Close()

	return streamEvents(client, secret, mode, silent, os.Stdout)
}

func runForwardClient(addr string, repos, orgs []string, events []string, match, target, secret string) error {
	client, err := subscribeClient(addr, repos, orgs, events, match)
	if err != nil {
		return err
	}
	defer client.Close()

	return forwardEvents(client, target, secret, forwardHTTPClient)
}

func subscribeClient(addr string, repos, orgs []string, events []string, match string) (*broker.Client, error) {
	addr, err := resolveAddr(addr)
	if err != nil {
		return nil, err
	}

	req, err := buildSubscribeRequest(events, match, repos, orgs)
	if err != nil {
		return nil, err
	}

	client, err := broker.DialClient(addr)
	if err != nil {
		return nil, err
	}

	if err := client.Subscribe(req); err != nil {
		_ = client.Close()
		return nil, err
	}

	return client, nil
}

func resolveAddr(addr string) (string, error) {
	if addr != "" {
		return addr, nil
	}

	p, err := broker.DefaultSocketPath()
	if err != nil {
		return "", err
	}
	return p, nil
}

func buildSubscribeRequest(events []string, match string, repos, orgs []string) (broker.SubscribeRequest, error) {
	if len(repos) == 0 && len(orgs) == 0 {
		return broker.SubscribeRequest{}, fmt.Errorf("at least one --repo or --org is required")
	}

	req := broker.SubscribeRequest{Events: events, Match: match}

	for _, repo := range repos {
		owner, name, found := strings.Cut(repo, "/")
		if !found || owner == "" || name == "" || strings.Contains(name, "/") {
			return broker.SubscribeRequest{}, fmt.Errorf("invalid repo %q, expected owner/repo", repo)
		}
		req.Scopes = append(req.Scopes, broker.RepoScope(owner, name))
	}

	for _, org := range orgs {
		if org == "" || strings.Contains(org, "/") {
			return broker.SubscribeRequest{}, fmt.Errorf("invalid org %q, expected org name", org)
		}
		req.Scopes = append(req.Scopes, broker.OrgScope(org))
	}

	return req, nil
}

func streamEvents(client eventClient, secret string, mode clientMode, silent bool, output io.Writer) error {
	ctx, stop := signalCtx()
	defer stop()

	for {
		ev, err := client.NextEvent(ctx)
		if err != nil {
			return err
		}

		if err := broker.ValidateEventSignature(ev, secret); err != nil {
			return err
		}

		if mode == clientModeWait {
			if silent {
				return nil
			}

			return writeLine(output, ev.Payload)
		}

		data, err := json.Marshal(struct {
			Type    string          `json:"type"`
			Scope   broker.Scope    `json:"scope"`
			Payload json.RawMessage `json:"payload"`
		}{
			Type:    ev.Type,
			Scope:   ev.Scope,
			Payload: ev.Payload,
		})
		if err != nil {
			return fmt.Errorf("marshalling event: %w", err)
		}

		if err := writeLine(output, data); err != nil {
			return err
		}
	}
}

func writeLine(output io.Writer, data []byte) error {
	if _, err := output.Write(data); err != nil {
		return err
	}

	if len(data) > 0 && data[len(data)-1] == '\n' {
		return nil
	}

	_, err := output.Write([]byte("\n"))
	return err
}

func forwardEvents(client eventClient, target, secret string, httpClient *http.Client) error {
	ctx, stop := signalCtx()
	defer stop()

	for {
		ev, err := client.NextEvent(ctx)
		if err != nil {
			return err
		}

		if err := broker.ValidateEventSignature(ev, secret); err != nil {
			return err
		}

		if err := forwardEvent(ctx, httpClient, target, ev); err != nil {
			return err
		}
	}
}

func forwardEvent(ctx context.Context, client *http.Client, target string, ev *broker.Event) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(ev.Payload))
	if err != nil {
		return fmt.Errorf("creating forwarded webhook request: %w", err)
	}

	req.Header = make(http.Header, len(ev.Header))
	for key, values := range ev.Header {
		req.Header[key] = slices.Clone(values)
	}
	if req.Header.Get("X-GitHub-Event") == "" {
		req.Header.Set("X-GitHub-Event", ev.Type)
	}
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("forwarding %s event: %w", ev.Type, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4*1024))
		if len(body) == 0 {
			return fmt.Errorf("forwarding %s event: server returned %s", ev.Type, resp.Status)
		}
		return fmt.Errorf("forwarding %s event: server returned %s: %s", ev.Type, resp.Status, strings.TrimSpace(string(body)))
	}

	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

func Execute() {
	var c cli

	mode := daemonMode
	switch filepath.Base(os.Args[0]) {
	case "gh-webhook-wait":
		mode = waitMode
	case "gh-webhook-subscribe":
		mode = subscribeMode
	case "gh-webhook-forward":
		mode = forwardMode
	}

	args := os.Args[1:]
	if mode == waitMode || mode == subscribeMode || mode == forwardMode {
		args = append([]string{string(mode)}, args...)
	}

	parser := kong.Must(&c,
		kong.Name("gh-webhook-broker"),
		kong.Description("Broker for GitHub dev webhooks."),
		kong.UsageOnError(),
	)

	kctx, err := parser.Parse(args)
	if err != nil {
		parser.Fatalf("%s", err)
	}

	kctx.FatalIfErrorf(kctx.Run(&c))
}

func signalCtx() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}
