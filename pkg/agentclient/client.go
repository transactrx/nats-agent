// Package agentclient is the consumer side of the NATS Agent Protocol: UIs,
// services, and other agents use it to discover agents and run chat turns
// against them.
package agentclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	nats_service "github.com/transactrx/nats-service/pkg/nats-service"
	nats_service_client "github.com/transactrx/nats-service/pkg/nats-service-client"

	"github.com/transactrx/nats-agent/pkg/delegation"
	idtpkg "github.com/transactrx/nats-agent/pkg/idt"
	"github.com/transactrx/nats-agent/pkg/progress"
	"github.com/transactrx/nats-agent/pkg/wire"
)

const (
	// DefaultRequestTimeout bounds simple request/reply calls (card, ping,
	// chat ack, sessions).
	DefaultRequestTimeout = 10 * time.Second
	// DefaultDiscoverWindow is how long Discover collects scatter-gather
	// replies.
	DefaultDiscoverWindow = 2 * time.Second
	// DeadRunTimeout is how long a run may go without any event (agents
	// heartbeat every ≤15s) before the client declares it dead.
	DeadRunTimeout = 45 * time.Second
	// RenewTimeout bounds one renew request/reply. The agent's renew
	// handler may make up to two fresh identity checks (5 s each).
	RenewTimeout = 12 * time.Second
)

var (
	// ErrRenewUnsupported: the run (or agent) offers no renew subject.
	ErrRenewUnsupported = errors.New("agentclient: run does not support renew")
	// ErrRenewRejected: the agent answered and refused the token; the
	// wrapping error carries the agent's reason. Transport failures (no
	// responders, timeout) are returned as other errors so callers can retry.
	ErrRenewRejected = errors.New("agentclient: renew rejected")
	// ErrRenewTransport: the renew got no well-formed reply (no responders,
	// timeout, connection error, or only stray replies such as another
	// instance's error envelope); the wrapping error also carries the cause. The
	// outcome is unknown (on a timeout the agent may have applied the token
	// and the reply was lost); retrying with the same token is safe.
	ErrRenewTransport = errors.New("agentclient: renew transport error")
	// ErrNoInputSubject: the run offers no input subject (the agent or the
	// caller did not opt in to asks), so Answer has nowhere to go.
	ErrNoInputSubject = errors.New("agentclient: run does not accept answers (no input subject)")
	// ErrRunGone: the run is not live any more (no responders), or no reply
	// came in time. With no responders the answer was not delivered; on a
	// timeout it may still have been applied (the reply was lost), so the
	// caller must not assume either outcome: rely on askClosed or the
	// stored ask state. A parked ask is answered by the next ChatWith with
	// ChatOptions.Inputs instead.
	ErrRunGone = errors.New("agentclient: run is not live")
	// ErrDelegationNotAllowed: the calling turn's agent is not an
	// orchestrator, so it may not call other agents. Returned before
	// anything is published.
	ErrDelegationNotAllowed = errors.New("agentclient: this agent may not call other agents (not an orchestrator)")
)

// ServiceError is a protocol-level error reply from an agent (§9 envelope).
type ServiceError struct {
	nats_service.NatsServiceError
}

func (e *ServiceError) Error() string {
	return fmt.Sprintf("agent error %d (code %d): %s", e.Status, e.ApiStatusCode, e.ErrorMessage)
}

// Client talks to protocol agents. Create one per process and share it.
type Client struct {
	nc       *nats.Conn
	svc      *nats_service_client.Client
	ownsConn bool
	timeout  time.Duration
}

// New connects using the org env conventions (NATS_URL, NATS_JWT, NATS_KEY).
func New() (*Client, error) {
	svc, err := nats_service_client.NewClient()
	if err != nil {
		return nil, err
	}
	return &Client{nc: svc.GetNatsClient(), svc: svc, ownsConn: true, timeout: DefaultRequestTimeout}, nil
}

// NewFromConn wraps an existing connection; the caller keeps ownership.
func NewFromConn(nc *nats.Conn) *Client {
	return &Client{
		nc:      nc,
		svc:     nats_service_client.NewClientFromConnection(nc),
		timeout: DefaultRequestTimeout,
	}
}

// Close releases the connection if the client owns it.
func (c *Client) Close() {
	if c.ownsConn {
		c.nc.Close()
	}
}

// Conn exposes the underlying NATS connection.
func (c *Client) Conn() *nats.Conn { return c.nc }

// Discover scatter-gathers agent cards from every agent matching the filter.
// window <= 0 uses DefaultDiscoverWindow.
func (c *Client) Discover(ctx context.Context, filter wire.DiscoverFilter, window time.Duration) ([]wire.AgentCard, error) {
	if window <= 0 {
		window = DefaultDiscoverWindow
	}
	replies, err := scatterGather(ctx, c.nc, wire.AgentDiscoverSubject, filter, window)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var cards []wire.AgentCard
	for _, data := range replies {
		var card wire.AgentCard
		if err := json.Unmarshal(data, &card); err != nil || card.Name == "" || seen[card.Name] {
			continue
		}
		seen[card.Name] = true
		cards = append(cards, card)
	}
	return cards, nil
}

// scatterGather publishes a request and collects every reply that arrives
// within the window. Shared by agent and tool discovery.
func scatterGather(ctx context.Context, nc *nats.Conn, subject string, req any, window time.Duration) ([][]byte, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	inbox := nats.NewInbox()
	sub, err := nc.SubscribeSync(inbox)
	if err != nil {
		return nil, err
	}
	defer sub.Unsubscribe()
	if err := nc.PublishRequest(subject, inbox, body); err != nil {
		return nil, err
	}

	deadline := time.Now().Add(window)
	var replies [][]byte
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return replies, nil
		}
		if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
			remaining = time.Until(ctxDeadline)
			if remaining <= 0 {
				return replies, ctx.Err()
			}
		}
		msg, err := sub.NextMsg(remaining)
		if err != nil {
			return replies, nil // timeout: window closed
		}
		replies = append(replies, msg.Data)
	}
}

// WithIDT returns a context carrying the caller's Internal Delegation Token.
// Every authenticated call (Chat, Invoke, Sessions*) made with this context
// sends it as the X-TRX-IDT NATS header, as do tool runs made through
// toolclient. Empty idt is a no-op.
func WithIDT(ctx context.Context, idt string) context.Context {
	return idtpkg.WithToken(ctx, idt)
}

// WithIDTSource returns a context whose token is read from src on every
// call, so a long turn picks up a renewed token for its next request. It
// applies to everything that reads the token from ctx (Chat, Invoke,
// Sessions*, toolclient runs). When src returns "" the WithIDT value is used.
// A WithIDT/WithToken set on a derived context does not override the
// source. nil src is a no-op.
func WithIDTSource(ctx context.Context, src func() string) context.Context {
	return idtpkg.WithTokenSource(ctx, src)
}

// IDTFromContext returns the token from the WithIDTSource source, else the
// one set by WithIDT, or "".
func IDTFromContext(ctx context.Context) string {
	return idtpkg.TokenFromContext(ctx)
}

func idtHeader(ctx context.Context) nats_service_client.Header {
	return idtpkg.Header(ctx)
}

type userContextKey struct{}

// WithUserContext returns a context carrying the user's display context
// (time zone, name). Chat and Invoke made with it fill ChatRequest.Context
// when the request leaves it nil, so it follows the user from agent to agent.
// The agent runtime already puts the inbound turn's context on the handler
// ctx, so consults made with that ctx forward it automatically. nil is a no-op.
func WithUserContext(ctx context.Context, uc *wire.UserContext) context.Context {
	if uc = uc.Normalize(); uc == nil {
		return ctx
	}
	return context.WithValue(ctx, userContextKey{}, uc)
}

// UserContextFromContext returns the context set by WithUserContext, or nil.
func UserContextFromContext(ctx context.Context) *wire.UserContext {
	uc, _ := ctx.Value(userContextKey{}).(*wire.UserContext)
	return uc
}

func withContextFrom(ctx context.Context, req *wire.ChatRequest) {
	if req.Context == nil {
		if uc := UserContextFromContext(ctx); uc != nil {
			cp := *uc
			req.Context = &cp
		}
	}
}

// applyDelegation enforces the outbound delegation rule for a call made from
// inside a turn (ctx carries a delegation marker). No marker: no-op. A turn
// that may not delegate is refused. Otherwise req.Delegation.Depth becomes
// max(existing, marker.Depth+1) on a copy, never mutating the caller's
// pointer.
func applyDelegation(ctx context.Context, req *wire.ChatRequest) error {
	m, ok := delegation.From(ctx)
	if !ok {
		return nil
	}
	if !m.MayDelegate {
		return ErrDelegationNotAllowed
	}
	depth := m.Depth + 1
	if req.Delegation != nil && req.Delegation.Depth > depth {
		depth = req.Delegation.Depth
	}
	d := wire.Delegation{}
	if req.Delegation != nil {
		d = *req.Delegation
	}
	d.Depth = depth
	req.Delegation = &d
	return nil
}

// requestJSON does one documented request/reply against an agent endpoint.
func requestJSON[T any](ctx context.Context, c *Client, subject string, body any) (*T, error) {
	data, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	resp, svcErr, err := c.svc.DoRequest("", subject, idtHeader(ctx), data, c.timeout)
	if err != nil {
		return nil, fmt.Errorf("request to %s: %w", subject, err)
	}
	if svcErr != nil {
		return nil, &ServiceError{*svcErr}
	}
	var out T
	if err := json.Unmarshal(resp.Data, &out); err != nil {
		return nil, fmt.Errorf("decoding reply from %s: %w", subject, err)
	}
	return &out, nil
}

// Card fetches one agent's card directly. Unauthenticated by protocol: never
// sends X-TRX-IDT, even if the caller's ctx carries one via WithIDT.
func (c *Client) Card(ctx context.Context, agent string) (*wire.AgentCard, error) {
	return requestJSON[wire.AgentCard](context.Background(), c, wire.AgentSubject(agent, "card"), struct{}{})
}

// Ping checks agent liveness. Unauthenticated by protocol: never sends
// X-TRX-IDT, even if the caller's ctx carries one via WithIDT.
func (c *Client) Ping(ctx context.Context, agent string) (*wire.PingResponse, error) {
	return requestJSON[wire.PingResponse](context.Background(), c, wire.AgentSubject(agent, "ping"), struct{}{})
}

// Run is one live chat turn: the ack plus the event stream. The Events
// channel closes after the terminal event (which is always delivered last).
// Transport pings are consumed internally for liveness and not delivered.
// Events must be drained until the terminal event: the reader goroutine
// blocks on a full channel.
type Run struct {
	Ack    wire.ChatAck
	Events <-chan wire.AgentEvent
	// Caps is Ack.Caps, zero when the agent sent none (older agents).
	Caps wire.AckCaps

	client *Client
	agent  string
}

// Cancel asks the owning instance to cancel this run. The run still ends
// with a done event (stopReason "cancelled") on the stream.
func (r *Run) Cancel(ctx context.Context) (bool, error) {
	return r.client.Cancel(ctx, r.agent, r.Ack.RunID)
}

// CancelWithReason cancels this run as a cut by the caller's limits
// (wire.ReasonProgressIdle, ReasonTokenRotation, ReasonInterrupted,
// ReasonTimeCap, ReasonUnavailable): a 1.5 agent ends it with that reason instead of a user
// cancel. Older agents treat it as Cancel. Call it BEFORE cancelling the
// Chat context: that path publishes a plain cancel, and the first cancel
// to reach the agent decides how the run ends.
func (r *Run) CancelWithReason(ctx context.Context, reason string) (bool, error) {
	return r.client.CancelWithReason(ctx, r.agent, r.Ack.RunID, reason)
}

// Renew hands the running turn a fresh token (no expiry sent).
// ErrRenewUnsupported when the agent offered no renew subject.
func (r *Run) Renew(ctx context.Context, idt string) error {
	return r.RenewWithExpiry(ctx, idt, time.Time{})
}

// RenewWithExpiry is Renew carrying the new token's expiry (zero time = none).
// The ack's renew subject must be a renew subject of the agent this run was
// started on (ValidRenewSubject); otherwise ErrRenewUnsupported and nothing
// is sent.
func (r *Run) RenewWithExpiry(ctx context.Context, idt string, expiresAt time.Time) error {
	if r.Caps.RenewSubject == "" || !ValidRenewSubject(r.agent, r.Caps.RenewSubject) {
		return ErrRenewUnsupported
	}
	req := wire.RenewRequest{RunID: r.Ack.RunID, IDT: idt}
	if !expiresAt.IsZero() {
		req.ExpiresAtMs = expiresAt.UnixMilli()
	}
	return Renew(ctx, r.client.nc, r.Caps.RenewSubject, req)
}

// answerTimeout bounds one Answer request; tests shorten it.
var answerTimeout = 5 * time.Second

// Answer delivers the user's answer to the live ask askID of this run
// (action wire.InputActionSubmit, InputActionSkip, or InputActionSupersede
// with values {"text": ...}; values for a submit).
// The reply says whether it was accepted; a refusal (Accepted false) is a
// normal result carrying Reason (and Errors per field when invalid), not an
// error. ErrNoInputSubject when the run offers no input subject (or one that
// is not this agent's input subject: nothing is sent); ErrRunGone when no one
// answers (the run ended, or the wait for a reply timed out), in which case
// a parked ask is answered via ChatOptions.Inputs on the next turn.
func (r *Run) Answer(ctx context.Context, askID, action string, values map[string]any) (wire.InputResponse, error) {
	if r.Caps.InputSubject == "" || !ValidInputSubject(r.agent, r.Caps.InputSubject) {
		return wire.InputResponse{}, ErrNoInputSubject
	}
	data, err := json.Marshal(wire.InputRequest{RunID: r.Ack.RunID, AskID: askID, Action: action, Values: values})
	if err != nil {
		return wire.InputResponse{}, err
	}
	rctx, cancel := context.WithTimeout(ctx, answerTimeout)
	defer cancel()
	msg, err := r.client.nc.RequestWithContext(rctx, r.Caps.InputSubject, data)
	if err != nil {
		if errors.Is(err, nats.ErrNoResponders) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, nats.ErrTimeout) {
			if cerr := ctx.Err(); cerr != nil && !errors.Is(cerr, context.DeadlineExceeded) {
				return wire.InputResponse{}, cerr
			}
			return wire.InputResponse{}, ErrRunGone
		}
		return wire.InputResponse{}, err
	}
	var resp wire.InputResponse
	if err := json.Unmarshal(msg.Data, &resp); err != nil {
		return wire.InputResponse{}, fmt.Errorf("agentclient: input reply %q: %w", msg.Data, err)
	}
	return resp, nil
}

// ValidInputSubject reports whether subject is an input subject of agent:
// exactly trx.agent.<name>.input.<token>, token non-empty base64url
// characters. agent may be the base name or a regional alias; see
// ValidRenewSubject.
func ValidInputSubject(agent, subject string) bool {
	return validTokenSubject(agent, subject, "input.")
}

// ValidRenewSubject reports whether subject is a renew subject of agent:
// exactly trx.agent.<name>.renew.<token>, token non-empty base64url
// characters (no wildcard, whitespace or further dots). agent may be the
// base name or a regional alias <name>_<region>; the subject is built from
// the base name either way. Send a token only to a subject that passes.
func ValidRenewSubject(agent, subject string) bool {
	return validTokenSubject(agent, subject, "renew.")
}

func validTokenSubject(agent, subject, endpoint string) bool {
	if agent == "" {
		return false
	}
	names := []string{agent}
	if i := strings.LastIndexByte(agent, '_'); i > 0 {
		names = append(names, agent[:i]) // regional alias → base name
	}
	for _, name := range names {
		prefix := wire.AgentSubject(name, endpoint)
		if tok, ok := strings.CutPrefix(subject, prefix); ok && renewTokenRe.MatchString(tok) {
			return true
		}
	}
	return false
}

var renewTokenRe = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// Renew sends req to a run's renew subject (ChatAck.Caps.RenewSubject), for
// callers that hold the subject without a Run. Empty subject →
// ErrRenewUnsupported; refused (an explicit {"applied":false}) →
// ErrRenewRejected wrapping the reason; no well-formed reply within
// RenewTimeout → ErrRenewTransport wrapping the cause; ctx ended → the ctx
// error. A renew after the run ended gets no reply (a timeout, or no
// responders once nothing listens), so it also surfaces as ErrRenewTransport.
//
// The subject lies in the agent's subject space, which every instance of the
// agent also queue-subscribes. An instance without the silent renew endpoint
// (an older build) answers it with a framework error envelope, possibly
// before the run's own answer. Such replies (error status header, or a body
// without a boolean "applied") are skipped, never read as a rejection; if no
// well-formed reply follows, the outcome is unknown: ErrRenewTransport.
func Renew(ctx context.Context, nc *nats.Conn, subject string, req wire.RenewRequest) error {
	if subject == "" {
		return ErrRenewUnsupported
	}
	data, err := json.Marshal(req)
	if err != nil {
		return err
	}
	rctx, cancel := context.WithTimeout(ctx, renewTimeout)
	defer cancel()
	transport := func(err error) error {
		return fmt.Errorf("%w: renew request to %s: %w", ErrRenewTransport, subject, err)
	}
	inbox := nc.NewRespInbox()
	sub, err := nc.SubscribeSync(inbox)
	if err != nil {
		return transport(err)
	}
	defer func() { _ = sub.Unsubscribe() }()
	if err := nc.PublishMsg(&nats.Msg{Subject: subject, Reply: inbox, Data: data}); err != nil {
		return transport(err)
	}
	var stray []string
	for {
		msg, err := sub.NextMsgWithContext(rctx)
		if err != nil {
			if cerr := ctx.Err(); cerr != nil {
				return fmt.Errorf("renew request to %s: %w", subject, cerr)
			}
			if len(stray) > 0 {
				return fmt.Errorf("%w: renew request to %s: no well-formed reply (skipped %s): %w", ErrRenewTransport, subject, strings.Join(stray, "; "), err)
			}
			return transport(err)
		}
		if len(msg.Data) == 0 && msg.Header.Get(natsStatusHdr) == "503" {
			return transport(nats.ErrNoResponders)
		}
		resp, ok := decodeRenewResponse(msg)
		if !ok {
			stray = append(stray, describeReply(msg))
			continue
		}
		if !resp.Applied {
			return fmt.Errorf("%w: %s", ErrRenewRejected, resp.Reason)
		}
		return nil
	}
}

// Status headers: NATS's own (no responders) and nats-service's envelopes.
const (
	natsStatusHdr    = "Status"
	serviceStatusHdr = "status"
)

// replyStatus is a reply's status header, "" when none.
func replyStatus(msg *nats.Msg) string {
	if st := msg.Header.Get(natsStatusHdr); st != "" {
		return st
	}
	return msg.Header.Get(serviceStatusHdr)
}

// renewTimeout is RenewTimeout; tests shorten it.
var renewTimeout = RenewTimeout

// decodeRenewResponse accepts only a well-formed RenewResponse: no error
// status header and a JSON object with a boolean "applied".
func decodeRenewResponse(msg *nats.Msg) (wire.RenewResponse, bool) {
	var resp wire.RenewResponse
	if st := replyStatus(msg); st != "" && st != "200" {
		return resp, false
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(msg.Data, &fields); err != nil {
		return resp, false
	}
	var applied bool
	if raw, ok := fields["applied"]; !ok || json.Unmarshal(raw, &applied) != nil || string(raw) == "null" {
		return resp, false
	}
	if err := json.Unmarshal(msg.Data, &resp); err != nil {
		return resp, false
	}
	return resp, true
}

// describeReply summarizes a skipped reply for the error message.
func describeReply(msg *nats.Msg) string {
	body := msg.Data
	if len(body) > 120 {
		body = body[:120]
	}
	if st := replyStatus(msg); st != "" {
		return fmt.Sprintf("status %s %q", st, body)
	}
	return fmt.Sprintf("%q", body)
}

// ChatOptions tunes one chat turn. The zero value behaves exactly as Chat.
type ChatOptions struct {
	// IdleWindow > 0 cuts the run when no progress (any event but a ping)
	// arrives for this long: the client publishes a best-effort cancel
	// (reason progress_idle) and ends the stream with an error event,
	// Reason wire.ReasonProgressIdle. It applies only to agents whose ack
	// declares progress (Caps.Progress); for others it is ignored.
	// 0 = no idle cut.
	IdleWindow time.Duration
	// UserInput declares that the caller can show the user an ask form
	// (sets ChatRequest.userInput). Without it agents never ask.
	UserInput bool
	// UserInputFeatures (v1.8) are the newer ask components this caller can
	// draw (wire.Feature*, or wire.InputFeatures()); sent only with
	// UserInput.
	UserInputFeatures []string
	// Inputs are answers to asks parked by an earlier turn, delivered with
	// this one (ChatRequest.inputs). A chat may then carry no message text.
	Inputs []wire.AskInput
}

// Chat starts a streaming chat turn. If req.StreamSubject is empty, a unique
// inbox is generated. The returned Run's Events channel delivers everything
// from start through the terminal event; if the agent goes silent past
// DeadRunTimeout or ctx is cancelled, the client synthesizes a terminal
// error event (and, for ctx cancellation, fires a best-effort cancel).
func (c *Client) Chat(ctx context.Context, agent string, req wire.ChatRequest) (*Run, error) {
	return c.ChatWith(ctx, agent, req, ChatOptions{})
}

// ChatWith is Chat with options (see ChatOptions).
func (c *Client) ChatWith(ctx context.Context, agent string, req wire.ChatRequest, o ChatOptions) (*Run, error) {
	if len(req.Message.Content) == 0 && len(o.Inputs) == 0 {
		return nil, fmt.Errorf("chat request needs a message with content")
	}
	if o.UserInput {
		req.UserInput = &wire.UserInputSupport{Supported: true}
		if len(o.UserInputFeatures) > 0 {
			req.UserInput.Features = append([]string(nil), o.UserInputFeatures...)
		}
	}
	if len(o.Inputs) > 0 {
		req.Inputs = o.Inputs
	}
	if err := applyDelegation(ctx, &req); err != nil {
		return nil, err
	}
	if req.StreamSubject == "" {
		req.StreamSubject = nats.NewInbox()
	}
	withContextFrom(ctx, &req)

	msgs := make(chan *nats.Msg, 512)
	sub, err := c.nc.ChanSubscribe(req.StreamSubject, msgs)
	if err != nil {
		return nil, fmt.Errorf("subscribing to stream subject: %w", err)
	}

	ack, err := requestJSON[wire.ChatAck](ctx, c, wire.AgentSubject(agent, "chat"), req)
	if err != nil {
		sub.Unsubscribe()
		return nil, err
	}

	out := make(chan wire.AgentEvent, 64)
	run := &Run{Ack: *ack, Events: out, client: c, agent: agent}
	if ack.Caps != nil {
		run.Caps = *ack.Caps
	}

	// The no-progress cut applies only to agents that declared progress;
	// others promised pings only and run exactly as with Chat.
	window := o.IdleWindow
	if !run.Caps.Progress {
		window = 0
	}
	r := newStreamReader(ack.RunID, window, msgs, out)
	r.cancelRemote = func(reason string) {
		data, _ := json.Marshal(wire.CancelRequest{RunID: ack.RunID, Reason: reason})
		_ = c.nc.Publish(wire.AgentSubject(agent, "cancel"), data)
	}

	go func() {
		defer sub.Unsubscribe()
		defer close(out)
		defer r.stop()
		dead := time.NewTimer(DeadRunTimeout)
		defer dead.Stop()
		r.resetDead = func() {
			if !dead.Stop() {
				<-dead.C
			}
			dead.Reset(DeadRunTimeout)
		}

		for {
			select {
			case <-ctx.Done():
				// Best-effort server-side cancel, then end the local stream.
				r.cancelRemote("")
				r.terminate("context cancelled: "+ctx.Err().Error(), "")
				return
			case <-dead.C:
				r.terminate(fmt.Sprintf("run dead: no events for %s", DeadRunTimeout), "")
				return
			case <-r.idle:
				if r.onIdle() {
					return
				}
			case m := <-msgs:
				if r.onMsg(m) {
					return
				}
			}
		}
	}()

	return run, nil
}

// streamReader is the per-run state of ChatWith's reader goroutine. The
// idle decision lives here so every path applies the same rule: the run is
// cut only when the watcher has expired, no progress frame was handled since,
// and none is queued.
type streamReader struct {
	runID  string
	window time.Duration
	msgs   <-chan *nats.Msg
	out    chan<- wire.AgentEvent
	// watcher is one-shot; revive replaces it. nil (and idle nil, never
	// ready) without an idle window.
	watcher      *progress.Watcher
	idle         <-chan struct{}
	resetDead    func()
	cancelRemote func(reason string) // best-effort cancel publish
	// newWatcher builds every watcher of this run (test seam: a manual
	// clock). beforeObserve, nil outside tests, runs just before Observe.
	newWatcher    func(time.Duration) *progress.Watcher
	beforeObserve func()
}

func newStreamReader(runID string, window time.Duration, msgs <-chan *nats.Msg, out chan<- wire.AgentEvent) *streamReader {
	return newStreamReaderWith(runID, window, msgs, out, progress.NewWatcher)
}

func newStreamReaderWith(runID string, window time.Duration, msgs <-chan *nats.Msg, out chan<- wire.AgentEvent, newWatcher func(time.Duration) *progress.Watcher) *streamReader {
	r := &streamReader{runID: runID, window: window, msgs: msgs, out: out, resetDead: func() {}, cancelRemote: func(string) {}, newWatcher: newWatcher}
	if window > 0 {
		r.watcher = newWatcher(window)
		r.idle = r.watcher.Expired()
	}
	return r
}

// stop releases the current watcher.
func (r *streamReader) stop() {
	if r.watcher != nil {
		r.watcher.Stop()
	}
}

func (r *streamReader) expired() bool {
	if r.watcher == nil {
		return false
	}
	select {
	case <-r.watcher.Expired():
		return true
	default:
		return false
	}
}

// revive replaces an expired watcher with a fresh one for the same window,
// keeping the last stage. The one place that turns "expired, but progress
// arrived" back into a live window.
func (r *streamReader) revive() {
	old := r.watcher
	r.watcher = r.newWatcher(r.window)
	if stage := old.LastStage(); stage != "" {
		r.watcher.Touch(stage)
	}
	old.Stop()
	r.idle = r.watcher.Expired()
}

func (r *streamReader) terminate(message, reason string) {
	r.out <- wire.AgentEvent{
		RunID: r.runID, Type: wire.EventError,
		Error: message, ErrorStatus: wire.CodeUpstream, Reason: reason,
	}
}

// onMsg handles one stream frame; true when the run is over (terminal
// delivered). Progress after the watcher expired revives it.
func (r *streamReader) onMsg(m *nats.Msg) bool {
	var ev wire.AgentEvent
	if err := json.Unmarshal(m.Data, &ev); err != nil {
		return false
	}
	if ev.RunID != "" && ev.RunID != r.runID {
		return false // stray traffic on a shared stream subject
	}
	r.resetDead()
	if r.watcher != nil {
		if r.beforeObserve != nil {
			r.beforeObserve()
		}
		r.watcher.Observe(&ev)
		// Checked after Observe: the window may end right before it, and
		// Observe is then a no-op on the expired watcher.
		if ev.IsProgress() && r.expired() {
			r.revive()
			r.watcher.Observe(&ev)
		}
	}
	if ev.Type == wire.EventPing {
		return false
	}
	r.out <- ev
	return ev.IsTerminal()
}

// onIdle runs when the watcher expired. Frames already queued arrived in
// time (the reader was slow, not the agent), so they are handled first; a
// progress frame among them revives the watcher and the run goes on, a
// terminal ends it normally. Only with nothing (or only pings) queued is
// the run cut. true when the run is over.
func (r *streamReader) onIdle() bool {
	for r.expired() {
		select {
		case m := <-r.msgs:
			if r.onMsg(m) {
				return true
			}
		default:
			message := fmt.Sprintf("run idle: no progress for %s", r.window)
			if stage := r.watcher.LastStage(); stage != "" {
				message += " (last stage: " + stage + ")"
			}
			r.cancelRemote(wire.ReasonProgressIdle)
			r.terminate(message, wire.ReasonProgressIdle)
			return true
		}
	}
	return false
}

// Cancel asks all instances of an agent to cancel a run; the owner replies.
// Returns false (without error) when nothing owns the run — already
// finished, unknown, or the owner died.
func (c *Client) Cancel(ctx context.Context, agent, runID string) (bool, error) {
	return c.CancelWithReason(ctx, agent, runID, "")
}

// CancelWithReason is Cancel carrying a cut reason (see Run.CancelWithReason);
// "" = Cancel.
func (c *Client) CancelWithReason(ctx context.Context, agent, runID, reason string) (bool, error) {
	data, err := json.Marshal(wire.CancelRequest{RunID: runID, Reason: reason})
	if err != nil {
		return false, err
	}
	msg, err := c.nc.Request(wire.AgentSubject(agent, "cancel"), data, 2*time.Second)
	if err != nil {
		return false, nil // silence = nobody owns it
	}
	var resp wire.CancelResponse
	if err := json.Unmarshal(msg.Data, &resp); err != nil {
		return false, err
	}
	return resp.Cancelled, nil
}

// Invoke runs a synchronous turn (capability "sync").
func (c *Client) Invoke(ctx context.Context, agent string, req wire.ChatRequest) (*wire.InvokeResponse, error) {
	if err := applyDelegation(ctx, &req); err != nil {
		return nil, err
	}
	req.StreamSubject = ""
	withContextFrom(ctx, &req)
	return requestJSON[wire.InvokeResponse](ctx, c, wire.AgentSubject(agent, "invoke"), req)
}

// ─── Sessions (capability "sessions") ─────────────────────────────────────

func (c *Client) SessionsList(ctx context.Context, agent, userID string) (*wire.SessionsListResponse, error) {
	return requestJSON[wire.SessionsListResponse](ctx, c, wire.AgentSubject(agent, "sessionsList"), wire.SessionsListRequest{UserID: userID})
}

func (c *Client) SessionGet(ctx context.Context, agent, userID, sessionID string) (*wire.SessionGetResponse, error) {
	return requestJSON[wire.SessionGetResponse](ctx, c, wire.AgentSubject(agent, "sessionsGet"), wire.SessionGetRequest{UserID: userID, SessionID: sessionID})
}

func (c *Client) SessionDelete(ctx context.Context, agent, userID, sessionID string) (*wire.SessionDeleteResponse, error) {
	return requestJSON[wire.SessionDeleteResponse](ctx, c, wire.AgentSubject(agent, "sessionsDelete"), wire.SessionDeleteRequest{UserID: userID, SessionID: sessionID})
}

func (c *Client) SessionRename(ctx context.Context, agent, userID, sessionID, title string) (*wire.SessionRenameResponse, error) {
	return requestJSON[wire.SessionRenameResponse](ctx, c, wire.AgentSubject(agent, "sessionsRename"), wire.SessionRenameRequest{UserID: userID, SessionID: sessionID, Title: title})
}

// SessionSetCategory sets (or, with "", clears) a session's category. Only
// agents advertising Capabilities.SessionCategories serve it.
func (c *Client) SessionSetCategory(ctx context.Context, agent, userID, sessionID, category string) (*wire.SessionSetCategoryResponse, error) {
	return requestJSON[wire.SessionSetCategoryResponse](ctx, c, wire.AgentSubject(agent, "sessionsSetCategory"), wire.SessionSetCategoryRequest{UserID: userID, SessionID: sessionID, Category: category})
}

func (c *Client) SessionSetFavorite(ctx context.Context, agent, userID, sessionID string, favorite bool) (*wire.SessionSetFavoriteResponse, error) {
	return requestJSON[wire.SessionSetFavoriteResponse](ctx, c, wire.AgentSubject(agent, "sessionsSetFavorite"), wire.SessionSetFavoriteRequest{UserID: userID, SessionID: sessionID, Favorite: favorite})
}
