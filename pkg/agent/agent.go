// Package agent implements the server side of the NATS Agent Protocol
// (SPEC.md). Supply a card and a chat handler; the runtime provides the
// subject space, discovery, ack/stream/heartbeat plumbing, cancellation, and
// optional sync + session endpoints. Built on transactrx/nats-service, so
// every endpoint is also visible to nats-discover.
package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	nats_service "github.com/transactrx/nats-service/pkg/nats-service"

	"github.com/transactrx/nats-agent/pkg/agentclient"
	"github.com/transactrx/nats-agent/pkg/delegation"
	"github.com/transactrx/nats-agent/pkg/idt"
	"github.com/transactrx/nats-agent/pkg/wire"
)

var nameRe = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

// Names that would collide with the common discovery subjects.
var reservedNames = map[string]bool{"discover": true, "announce": true}

// Endpoint paths owned by the runtime; extensions may not use them.
var reservedEndpoints = map[string]bool{
	"card": true, "ping": true, "chat": true, "cancel": true, "invoke": true,
}

// Turn is one chat (or invoke) request as seen by the handler.
type Turn struct {
	wire.ChatRequest
	RunID  string
	Logger *log.Logger
	// Identity is the runtime's verdict on the caller (see IDTValidation).
	// When Identity.Verified, UserID has been replaced by the verified id.
	// Identity.IDT keeps the first token; see CurrentIDT for renewed ones.
	Identity Identity

	// DelegationDepth is the effective agent-to-agent hop depth of this turn
	// (max of the request's delegation field and legacy metadata.hops).
	DelegationDepth int

	// ValidInputs (v1.7) are the request's inputs (answers to parked asks)
	// that passed validation; bad ones are logged and dropped. Empty unless
	// Config.UserInput.
	ValidInputs []ValidInput

	tok *tokenHolder // current token (Config.Renew); nil = Identity.IDT
}

// Location is the user's time zone from the request context, or UTC.
func (t *Turn) Location() *time.Location { return t.Context.Location() }

// Now is the current time in the user's time zone (UTC when unknown).
func (t *Turn) Now() time.Time { return time.Now().In(t.Location()) }

// ContextLine is the standard sentence to put in the system prompt so the
// model knows who is asking and what "today" means for them (see
// wire.UserContext.Line). Display only, never authorization.
func (t *Turn) ContextLine() string { return t.Context.Line(time.Now()) }

// ChatHandler runs one streaming chat turn. Emit events through the stream;
// if the handler returns without emitting a terminal event, the runtime
// emits done (nil error), error (non-nil), or done/cancelled (run was
// cancelled); when the run ctx was cut (CutReason: budget ErrTimeCap,
// InterruptAll ErrInterrupted, or a cancel carrying a cut reason), the
// fallback is an error event carrying that reason. The context is cancelled when the run is
// cancelled or the agent shuts down.
type ChatHandler func(ctx context.Context, turn *Turn, stream *Stream) error

// InvokeHandler runs one synchronous turn (capability "sync").
type InvokeHandler func(ctx context.Context, turn *Turn) (*wire.InvokeResponse, error)

// Config describes the agent. Name and Description are required; everything
// else has sensible defaults. NATS connection settings fall back to the org
// conventions: NATS_URL, NATS_JWT, NATS_KEY.
type Config struct {
	Name string
	// Region adds a separately queued regional alias without advertising a second agent.
	Region        string
	DisplayName   string
	Description   string
	Version       string
	RepositoryURL string
	Tags          []string
	// Category is an optional, display-only grouping label for UIs (card
	// "category"); short preferred, single value.
	Category         string
	Skills           []wire.Skill
	InputModalities  []string // default ["text"]
	OutputModalities []string // default ["text"]
	Attachments      bool
	// UserContext advertises capability "userContext": this agent reads the
	// user's time zone and name (Turn.ContextLine) and answers in local time.
	UserContext bool
	// Progress (opt-in) advertises capability "progress": Stream.Progress
	// publishes progress frames and ChatRequest.budget is honored by
	// callers' idle rules. Default false = today's behavior.
	Progress bool
	// Renew (opt-in) advertises capability "renew": the agent accepts a
	// fresh IDT mid-run. Default false = today's behavior.
	Renew bool
	// UserInput (opt-in) advertises capability "userInput": handlers may ask
	// the user mid-turn (Stream.AskUser) when the request also supports it.
	// Default false = today's behavior.
	UserInput bool
	// AskWait is the live wait of an ask before it is parked. 0 = env
	// AGENT_ASK_WAIT (a Go duration), else 5m.
	AskWait  time.Duration
	Metadata map[string]any

	// Orchestrator (opt-in) lets this agent's handlers delegate to other
	// agents (agentclient Chat/Invoke). Default false = leaf. When false,
	// env AGENT_ORCHESTRATOR=true turns it on.
	Orchestrator bool
	// MaxDelegationDepth is the deepest inbound delegation depth this agent
	// accepts; deeper requests are refused (400, code 4003). ≤0 = 1.
	MaxDelegationDepth int

	// Access registers this agent with the identity model (card "access").
	// nil → read APP_ID / APP_FUNCTION_ID from the environment.
	Access *wire.AgentAccess
	// IDTValidation controls inbound token checks. nil → IDTValidationFromEnv().
	IDTValidation *IDTValidation

	// Optional NATS overrides (default: environment).
	NATSURL string
	NATSJWT string
	NATSKey string
}

// Agent is a running (or startable) protocol agent.
type Agent struct {
	cfg       Config
	svc       *nats_service.NatService
	regional  *nats_service.NatService
	nc        *nats.Conn
	chat      ChatHandler
	invoke    InvokeHandler
	sessions  SessionStore
	extra     []nats_service.EndpointRegistration
	startTime time.Time
	idt       *idt.Validator

	mu   sync.Mutex
	runs map[string]*run

	discoverSub       *nats.Subscription
	cancelSub         *nats.Subscription
	regionalCancelSub *nats.Subscription
}

type run struct {
	cancel    context.CancelCauseFunc
	cancelled bool
}

// ErrTimeCap is context.Cause of a run ctx whose ChatRequest.budget ran out.
var ErrTimeCap = errors.New("turn reached its time budget")

// ErrInterrupted is context.Cause of a run ctx cancelled by InterruptAll.
var ErrInterrupted = errors.New("turn interrupted by shutdown")

// CutError is context.Cause of a run ctx cancelled by a cancel request that
// carried a known cut reason (wire.Reason*): the caller's limits ended the
// turn, not the user.
type CutError struct{ Reason string }

func (e *CutError) Error() string { return "turn cut: " + e.Reason }

// cutReasons are the cancel reasons treated as a cut; any other reason is a
// plain cancel.
var cutReasons = map[string]string{ // reason → fallback error text
	wire.ReasonProgressIdle:  "stopped: no progress",
	wire.ReasonTokenRotation: "stopped: access could not be renewed",
	wire.ReasonInterrupted:   "interrupted",
	wire.ReasonTimeCap:       "time limit reached",
	wire.ReasonUnavailable:   "stopped: a required service was unavailable",
}

// CutReason is the wire reason for why ctx (a run ctx) was cut: time_cap
// for ErrTimeCap, interrupted for ErrInterrupted, the reason of a *CutError,
// else "" (not cut, or cancelled by the user).
func CutReason(ctx context.Context) string {
	cause := context.Cause(ctx)
	var cut *CutError
	switch {
	case cause == nil:
		return ""
	case errors.Is(cause, ErrTimeCap):
		return wire.ReasonTimeCap
	case errors.Is(cause, ErrInterrupted):
		return wire.ReasonInterrupted
	case errors.As(cause, &cut):
		return cut.Reason
	}
	return ""
}

// BudgetMargin is how much earlier than the caller's budget the run ctx
// ends, so the handler can still send a clean terminal frame.
const BudgetMargin = 5 * time.Second

// minBudget is the shortest deadline a budget can produce.
const minBudget = time.Second

// runContext builds the ctx of one run: the user context, cancellable with a
// cause, plus a deadline (cause ErrTimeCap) when the request carries a
// budget. Without a budget the ctx has no deadline, as before.
func runContext(turn *Turn) (context.Context, context.CancelCauseFunc) {
	parent := agentclient.WithUserContext(context.Background(), turn.Context)
	if turn.Budget == nil || turn.Budget.RemainingMs <= 0 {
		return context.WithCancelCause(parent)
	}
	d := time.Duration(turn.Budget.RemainingMs)*time.Millisecond - BudgetMargin
	if d < minBudget {
		d = minBudget
	}
	dctx, stop := context.WithDeadlineCause(parent, time.Now().Add(d), ErrTimeCap)
	ctx, cancel := context.WithCancelCause(dctx)
	return ctx, func(cause error) {
		cancel(cause)
		stop()
	}
}

// ackCaps is ChatAck.caps: nil unless the agent opted into a capability.
func (a *Agent) ackCaps() *wire.AckCaps {
	if !a.cfg.Progress && !a.cfg.Renew {
		return nil
	}
	return &wire.AckCaps{Progress: a.cfg.Progress}
}

// applyDelegationDefaults fills MaxDelegationDepth (≤0 = 1) and the
// AGENT_ORCHESTRATOR env fallback (only when the field is false).
func applyDelegationDefaults(cfg *Config) {
	if cfg.MaxDelegationDepth <= 0 {
		cfg.MaxDelegationDepth = 1
	}
	if !cfg.Orchestrator {
		cfg.Orchestrator = strings.EqualFold(strings.TrimSpace(os.Getenv("AGENT_ORCHESTRATOR")), "true")
	}
}

// withMarker stamps the run ctx with this agent's delegation marker so the
// agentclient can refuse (leaf) or stamp depth+1 (orchestrator).
func (a *Agent) withMarker(ctx context.Context, turn *Turn) context.Context {
	return delegation.With(ctx, delegation.Marker{Depth: turn.DelegationDepth, MayDelegate: a.cfg.Orchestrator})
}

// New creates an agent. The NATS connection is established immediately
// (fail-fast); endpoints are registered on Start.
func New(cfg Config) (*Agent, error) {
	if !nameRe.MatchString(cfg.Name) {
		return nil, fmt.Errorf("invalid agent name %q: must match %s", cfg.Name, nameRe)
	}
	if cfg.Region != "" && !nameRe.MatchString(cfg.Region) {
		return nil, fmt.Errorf("invalid agent region %q", cfg.Region)
	}
	if reservedNames[cfg.Name] {
		return nil, fmt.Errorf("agent name %q is reserved", cfg.Name)
	}
	if cfg.Description == "" {
		return nil, fmt.Errorf("agent description is required")
	}
	if len(cfg.InputModalities) == 0 {
		cfg.InputModalities = []string{"text"}
	}
	if len(cfg.OutputModalities) == 0 {
		cfg.OutputModalities = []string{"text"}
	}
	applyDelegationDefaults(&cfg)
	cfg.AskWait = resolveAskWait(cfg.AskWait)
	if cfg.Access == nil {
		cfg.Access = accessFromEnv()
	}
	// A caller-supplied Access must be complete regardless of whether IDT
	// validation is enabled: a partial Access still ends up on the public
	// card, and downstream identity checks treat an empty functionId as
	// BAD_REQUEST for every caller.
	if cfg.Access != nil && (cfg.Access.AppID == "" || cfg.Access.FunctionID == "") {
		return nil, fmt.Errorf("agent %q: Access requires both AppID and FunctionID (got appId=%q functionId=%q)",
			cfg.Name, cfg.Access.AppID, cfg.Access.FunctionID)
	}
	if cfg.IDTValidation == nil {
		v := IDTValidationFromEnv()
		cfg.IDTValidation = &v
	}
	if cfg.IDTValidation.Enabled && (cfg.Access == nil || cfg.Access.AppID == "" || cfg.Access.FunctionID == "") {
		return nil, fmt.Errorf("agent %q: IDT_VALIDATION=true requires Access.AppID and Access.FunctionID (env APP_ID / APP_FUNCTION_ID)", cfg.Name)
	}

	url := cfg.NATSURL
	if url == "" {
		url = os.Getenv("NATS_URL")
	}
	if url == "" {
		return nil, fmt.Errorf("NATS_URL is not set")
	}
	jwt := cfg.NATSJWT
	if jwt == "" {
		jwt = os.Getenv("NATS_JWT")
	}
	key := cfg.NATSKey
	if key == "" {
		key = os.Getenv("NATS_KEY")
	}

	svc, err := nats_service.NewLowLevel(
		wire.AgentPrefix+"."+cfg.Name, "agent."+cfg.Name, url, jwt, key,
		1024*2, 1024*300,
	)
	if err != nil {
		return nil, fmt.Errorf("connecting agent %q to NATS: %w", cfg.Name, err)
	}
	svc.SetDescription(cfg.Description)
	if cfg.RepositoryURL != "" {
		svc.SetRepositoryURL(cfg.RepositoryURL)
	}

	var regional *nats_service.NatService
	if cfg.Region != "" {
		alias := cfg.Name + "_" + cfg.Region
		regional, err = nats_service.NewLowLevel(wire.AgentPrefix+"."+alias, "agent."+alias, url, jwt, key, 1024*2, 1024*300)
		if err != nil {
			return nil, fmt.Errorf("connecting regional agent: %w", err)
		}
		regional.SetDescription("Regional route for " + cfg.Name + " in " + cfg.Region)
	}
	validator := idt.NewValidator(svc.GetNatsService(), cfg.Access, *cfg.IDTValidation, nil)
	if cfg.IDTValidation.Enabled {
		// Log the validator's effective (defaulted) subject, not
		// cfg.IDTValidation.Subject, which may still be "" here.
		log.Printf("agent %q: IDT validation enabled (subject=%s appId=%s functionId=%s observeOnly=%v failOpen=%v cacheTTL=%s)",
			cfg.Name, validator.Config().Subject, cfg.Access.AppID, cfg.Access.FunctionID, cfg.IDTValidation.ObserveOnly, cfg.IDTValidation.FailOpen, cfg.IDTValidation.CacheTTL)
	}

	return &Agent{
		cfg:      cfg,
		svc:      svc,
		regional: regional,
		nc:       svc.GetNatsService(),
		runs:     map[string]*run{},
		idt:      validator,
	}, nil
}

// OnChat sets the streaming chat handler (required).
func (a *Agent) OnChat(h ChatHandler) { a.chat = h }

// OnInvoke sets the synchronous handler and advertises capability "sync".
func (a *Agent) OnInvoke(h InvokeHandler) { a.invoke = h }

// UseSessionStore wires the session endpoints and advertises capability
// "sessions".
func (a *Agent) UseSessionStore(s SessionStore) { a.sessions = s }

// categorizer reports whether the session store keeps categories.
func (a *Agent) categorizer() bool {
	_, ok := a.sessions.(SessionCategorizer)
	return ok
}

// AddEndpoint registers an agent-specific extension endpoint in the agent's
// subject space, documented for nats-discover. Must be called before Start.
func (a *Agent) AddEndpoint(reg nats_service.EndpointRegistration) error {
	if reservedEndpoints[reg.Path] {
		return fmt.Errorf("endpoint path %q is reserved by the agent protocol", reg.Path)
	}
	a.extra = append(a.extra, reg)
	return nil
}

// Conn exposes the underlying NATS connection (e.g. for a tool registry
// sharing the connection).
func (a *Agent) Conn() *nats.Conn { return a.nc }

// Authorize checks msg's X-TRX-IDT header against this agent's configured
// access function. Use from AddEndpoint handlers that expose user data;
// returns the 403 envelope to hand back on deny. Built-in chat/invoke/
// sessions endpoints call this automatically.
func (a *Agent) Authorize(msg *nats_service.NatsMessage, sessionID string) (Identity, *nats_service.NatsServiceError) {
	return a.idt.Authorize(msg.Header.Get(wire.HeaderIDT), sessionID)
}

// Card builds the agent card from the config and wired capabilities.
func (a *Agent) Card() wire.AgentCard {
	endpoints := []string{"card", "ping", "chat", "cancel"}
	if a.invoke != nil {
		endpoints = append(endpoints, "invoke")
	}
	if a.sessions != nil {
		endpoints = append(endpoints, "sessionsList", "sessionsGet", "sessionsDelete", "sessionsRename", "sessionsSetFavorite")
		if a.categorizer() {
			endpoints = append(endpoints, "sessionsSetCategory")
		}
	}
	for _, e := range a.extra {
		endpoints = append(endpoints, e.Path)
	}
	return wire.AgentCard{
		ProtocolVersion: wire.ProtocolVersion,
		Kind:            wire.KindAgent,
		Name:            a.cfg.Name,
		DisplayName:     a.cfg.DisplayName,
		Description:     a.cfg.Description,
		Version:         a.cfg.Version,
		RepositoryURL:   a.cfg.RepositoryURL,
		Tags:            a.cfg.Tags,
		Category:        a.cfg.Category,
		Access:          a.cfg.Access,
		Capabilities: wire.Capabilities{
			Streaming:   true,
			Sync:        a.invoke != nil,
			Sessions:    a.sessions != nil,
			Attachments: a.cfg.Attachments,
			UserContext: a.cfg.UserContext,
			Progress:    a.cfg.Progress,
			Renew:       a.cfg.Renew,
			UserInput:   a.cfg.UserInput,

			SessionCategories: a.categorizer(),
		},
		InputModalities:  a.cfg.InputModalities,
		OutputModalities: a.cfg.OutputModalities,
		Skills:           a.cfg.Skills,
		Endpoints:        endpoints,
		Metadata:         a.cfg.Metadata,
	}
}

// Start registers all endpoints and subscriptions and begins serving.
func (a *Agent) Start() error {
	if a.chat == nil {
		return fmt.Errorf("agent %q has no chat handler", a.cfg.Name)
	}
	a.startTime = time.Now()

	regs := []nats_service.EndpointRegistration{
		{
			Path:        "card",
			Description: "Agent card: self-description with capabilities, skills, and endpoints (agent protocol v" + wire.ProtocolVersion + ").",
			Response:    &nats_service.ResponseDoc{Description: "AgentCard", ContentType: "application/json"},
			Handler:     a.handleCard,
		},
		{
			Path:        "ping",
			Description: "Liveness probe.",
			Response:    &nats_service.ResponseDoc{Description: "PingResponse", ContentType: "application/json"},
			Handler:     a.handlePing,
		},
		{
			Path:        "chat",
			Description: "Streaming chat turn. Request: {sessionId?, userId?, message, streamSubject, metadata?, context?}. Replies with an ack; events stream to streamSubject until a terminal done/error event.",
			Response:    &nats_service.ResponseDoc{Description: "ChatAck", ContentType: "application/json"},
			Handler:     a.handleChat,
		},
		{
			Path:        "cancel",
			Description: "Cancel a run by runId. Broadcast to all instances; the owning instance replies {cancelled:true}.",
			Response:    &nats_service.ResponseDoc{Description: "CancelResponse", ContentType: "application/json"},
			// The queue-balanced delivery must stay silent: the real work
			// happens on the broadcast subscription below, which every
			// instance (including this one) receives. Responding here would
			// race the owner's reply.
			Handler: func(msg *nats_service.NatsMessage) *nats_service.NatsServiceError {
				fwd := nats_service.NewForwardedError(msg.Path)
				return &fwd
			},
		},
	}
	if a.cfg.Renew {
		regs = append(regs, nats_service.EndpointRegistration{
			Path:        "renew.>",
			Description: "Per-run renew subjects (trx.agent.<name>.renew.<random>), announced in the chat ack. Answered only by the owning run's own subscription.",
			// The service's queue subscription on trx.agent.<name>.> also
			// receives renew requests; stay silent so the owning run's reply
			// (or no reply once it ended) is the only answer.
			Handler: func(msg *nats_service.NatsMessage) *nats_service.NatsServiceError {
				fwd := nats_service.NewForwardedError(msg.Path)
				return &fwd
			},
		})
	}
	if a.cfg.UserInput {
		regs = append(regs, nats_service.EndpointRegistration{
			Path:        "input.>",
			Description: "Per-run input subjects (trx.agent.<name>.input.<random>) for answers to asks, announced in the chat ack. Answered only by the owning run's own subscription.",
			// Same as renew.>: stay silent so only the owning run answers.
			Handler: func(msg *nats_service.NatsMessage) *nats_service.NatsServiceError {
				fwd := nats_service.NewForwardedError(msg.Path)
				return &fwd
			},
		})
	}
	if a.invoke != nil {
		regs = append(regs, nats_service.EndpointRegistration{
			Path:        "invoke",
			Description: "Synchronous single-shot turn. Request: chat request without streamSubject; reply is the complete result.",
			Response:    &nats_service.ResponseDoc{Description: "InvokeResponse", ContentType: "application/json"},
			Handler:     a.handleInvoke,
		})
	}
	if a.sessions != nil {
		regs = append(regs, a.sessionRegistrations()...)
	}
	regs = append(regs, a.extra...)

	if err := a.svc.AddEndpointWithDocs(regs); err != nil {
		return err
	}

	if a.regional != nil {
		if err := a.regional.AddEndpointWithDocs(regs); err != nil {
			return err
		}
		if err := a.regional.Start(); err != nil {
			return err
		}
	}

	// Common discovery: one reply per agent (queue group), card on match.
	discoverSub, err := a.nc.QueueSubscribe(wire.AgentDiscoverSubject, "agent."+a.cfg.Name, func(msg *nats.Msg) {
		if msg.Reply == "" {
			return
		}
		var filter wire.DiscoverFilter
		if len(msg.Data) > 0 {
			if err := json.Unmarshal(msg.Data, &filter); err != nil {
				return // malformed filters get silence, like a non-match
			}
		}
		card := a.Card()
		if !card.MatchesFilter(filter) {
			return
		}
		data, _ := json.Marshal(card)
		_ = a.nc.Publish(msg.Reply, data)
	})
	if err != nil {
		return fmt.Errorf("subscribing to %s: %w", wire.AgentDiscoverSubject, err)
	}
	a.discoverSub = discoverSub

	// Cancel broadcast: every instance listens; only the run owner replies.
	cancelHandler := func(msg *nats.Msg) {
		var req wire.CancelRequest
		if err := json.Unmarshal(msg.Data, &req); err != nil || req.RunID == "" {
			return
		}
		a.mu.Lock()
		r, ok := a.runs[req.RunID]
		if ok {
			if _, cut := cutReasons[req.Reason]; cut {
				// The caller's limits ended the turn: not a user cancel.
				r.cancel(&CutError{Reason: req.Reason})
			} else {
				r.cancelled = true
				r.cancel(nil)
			}
		}
		a.mu.Unlock()
		if ok && msg.Reply != "" {
			data, _ := json.Marshal(wire.CancelResponse{Cancelled: true})
			_ = a.nc.Publish(msg.Reply, data)
		}
	}
	cancelSub, err := a.nc.Subscribe(wire.AgentSubject(a.cfg.Name, "cancel"), cancelHandler)
	if err != nil {
		return fmt.Errorf("subscribing to cancel broadcast: %w", err)
	}
	a.cancelSub = cancelSub
	if a.regional != nil {
		a.regionalCancelSub, err = a.nc.Subscribe(wire.AgentSubject(a.cfg.Name+"_"+a.cfg.Region, "cancel"), cancelHandler)
		if err != nil {
			return err
		}
	}

	if err := a.svc.Start(); err != nil {
		return err
	}
	// Start returns only after both subscription sets are registered. Callers
	// may immediately issue requests from another connection.
	if err := a.nc.FlushTimeout(5 * time.Second); err != nil {
		return err
	}
	if a.regional != nil {
		if err := a.regional.GetNatsService().FlushTimeout(5 * time.Second); err != nil {
			return err
		}
	}
	log.Printf("agent %q serving on %s.> (instance %s)", a.cfg.Name, wire.AgentPrefix+"."+a.cfg.Name, a.svc.GetInstanceId())
	return nil
}

// ActiveRuns reports how many chat/invoke runs this instance is serving.
func (a *Agent) ActiveRuns() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.runs)
}

// Drain prepares this instance to stop without dropping work: it stops
// taking new requests (the queue group routes them to other instances),
// keeps cancel subscribed so users can still stop their runs, and waits
// until in-flight runs finish or ctx ends. Call Shutdown afterwards. Returns
// the number of runs still active when it gave up (0 = clean).
func (a *Agent) Drain(ctx context.Context) int {
	if a.regional != nil {
		_ = a.regional.Shutdown()
	}
	if a.discoverSub != nil {
		_ = a.discoverSub.Drain()
	}
	_ = a.svc.Shutdown()
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		n := a.ActiveRuns()
		if n == 0 {
			return 0
		}
		select {
		case <-ctx.Done():
			return n
		case <-tick.C:
		}
	}
}

// InterruptAll cancels every run this instance is serving with cause
// ErrInterrupted (e.g. when Drain gave up before shutdown) and returns how
// many. Not a user cancel: a chat handler that returns without a terminal
// frame ends with an error event of reason "interrupted".
func (a *Agent) InterruptAll() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, r := range a.runs {
		r.cancel(ErrInterrupted)
	}
	return len(a.runs)
}

// Shutdown drains subscriptions. In-flight runs keep their contexts until
// the process exits; use Drain first to let them finish.
func (a *Agent) Shutdown() error {
	if a.regional != nil {
		_ = a.regional.Shutdown()
	}
	if a.discoverSub != nil {
		_ = a.discoverSub.Drain()
	}
	if a.regionalCancelSub != nil {
		_ = a.regionalCancelSub.Drain()
	}
	if a.cancelSub != nil {
		_ = a.cancelSub.Drain()
	}
	return a.svc.Shutdown()
}

func (a *Agent) handleCard(msg *nats_service.NatsMessage) *nats_service.NatsServiceError {
	data, err := json.Marshal(a.Card())
	if err != nil {
		e := nats_service.NewServerError("marshaling card", wire.CodeInternal, err)
		return &e
	}
	msg.ResponseBody = data
	return nil
}

func (a *Agent) handlePing(msg *nats_service.NatsMessage) *nats_service.NatsServiceError {
	data, _ := json.Marshal(wire.PingResponse{
		Status:        "ok",
		Name:          a.cfg.Name,
		InstanceID:    a.svc.GetInstanceId(),
		Version:       a.cfg.Version,
		UptimeSeconds: int64(time.Since(a.startTime).Seconds()),
	})
	msg.ResponseBody = data
	return nil
}

func (a *Agent) parseTurn(msg *nats_service.NatsMessage, needStream bool) (*Turn, *nats_service.NatsServiceError) {
	var req wire.ChatRequest
	if err := json.Unmarshal(msg.Body, &req); err != nil {
		e := nats_service.NewValidationError("invalid request body", wire.CodeInvalidBody, err)
		return nil, &e
	}
	// Answer-only turns (no message text) need an opted-in agent and at
	// least one valid input. The cheap gate runs here; the inputs are
	// validated (patterns compiled) only after Authorize, below.
	withInputs := a.cfg.UserInput && len(req.Inputs) > 0
	if len(req.Message.Content) == 0 && !withInputs {
		e := nats_service.NewValidationError("message with content is required", wire.CodeMissingField, nil)
		return nil, &e
	}
	if req.Message.Role == "" {
		req.Message.Role = "user"
	}
	if needStream && req.StreamSubject == "" {
		e := nats_service.NewValidationError("streamSubject is required", wire.CodeMissingField, nil)
		return nil, &e
	}
	if req.SessionID == "" {
		req.SessionID = uuid.New().String()
	}
	// Display-only context: bad values are dropped, never fatal.
	req.Context = req.Context.Normalize()
	depth := delegation.Depth(req.Delegation, req.Metadata)
	if depth > a.cfg.MaxDelegationDepth {
		e := nats_service.NewValidationError(
			fmt.Sprintf("delegation depth exceeded (depth=%d, max %d)", depth, a.cfg.MaxDelegationDepth),
			wire.CodeDelegationDepth, nil)
		return nil, &e
	}
	id, aerr := a.Authorize(msg, req.SessionID)
	if aerr != nil {
		return nil, aerr
	}
	if id.Verified {
		req.UserID = id.UserID
	}
	var inputs []ValidInput
	if withInputs {
		logger := msg.Logger
		if logger == nil {
			logger = log.Default()
		}
		inputs = validateInputs(req.Inputs, logger)
	}
	if len(req.Message.Content) == 0 && len(inputs) == 0 {
		e := nats_service.NewValidationError("message with content is required", wire.CodeMissingField, nil)
		return nil, &e
	}
	return &Turn{
		ValidInputs:     inputs,
		ChatRequest:     req,
		RunID:           "run_" + uuid.New().String(),
		Logger:          msg.Logger,
		Identity:        id,
		DelegationDepth: depth,
		tok:             &tokenHolder{current: id.IDT, userID: id.UserID, accountID: id.AccountID},
	}, nil
}

func (a *Agent) handleChat(msg *nats_service.NatsMessage) *nats_service.NatsServiceError {
	turn, verr := a.parseTurn(msg, true)
	if verr != nil {
		return verr
	}

	ack := wire.ChatAck{
		Accepted:      true,
		RunID:         turn.RunID,
		SessionID:     turn.SessionID,
		Agent:         a.cfg.Name,
		InstanceID:    a.svc.GetInstanceId(),
		StreamSubject: turn.StreamSubject,
		Caps:          a.ackCaps(),
	}
	// Private renew subject, subscribed before the ack goes out on this
	// same connection so the caller can use it right away.
	var renewSub *nats.Subscription
	if a.cfg.Renew {
		subject, sub, err := a.subscribeRenew(turn)
		if err != nil {
			turn.Logger.Printf("run %s: renew unavailable: %v", turn.RunID, err)
		} else {
			ack.Caps.RenewSubject = subject
			renewSub = sub
		}
	}
	// Private input subject (v1.7), only when both sides opted in.
	var inputSub *nats.Subscription
	var asker *asker
	if a.cfg.UserInput && turn.UserInput != nil && turn.UserInput.Supported {
		subject, k, sub, err := a.subscribeInput(turn)
		if err != nil {
			turn.Logger.Printf("run %s: user input unavailable: %v", turn.RunID, err)
		} else {
			if ack.Caps == nil {
				ack.Caps = &wire.AckCaps{Progress: a.cfg.Progress}
			}
			ack.Caps.InputSubject = subject
			inputSub, asker = sub, k
		}
	}
	endRenew := func() {
		turn.tok.close()
		if renewSub != nil {
			_ = renewSub.Unsubscribe()
		}
		if inputSub != nil {
			_ = inputSub.Unsubscribe()
		}
	}
	data, err := json.Marshal(ack)
	if err != nil {
		endRenew()
		e := nats_service.NewServerError("marshaling ack", wire.CodeInternal, err)
		return &e
	}
	msg.ResponseBody = data

	ctx, cancel := runContext(turn)
	ctx = a.withMarker(ctx, turn)
	r := &run{cancel: cancel}
	a.mu.Lock()
	a.runs[turn.RunID] = r
	a.mu.Unlock()

	stream := newStream(a.nc, turn.StreamSubject, turn.RunID, turn.Logger, a.cfg.Progress)
	stream.asker = asker

	go func() {
		defer func() {
			endRenew()
			a.mu.Lock()
			delete(a.runs, turn.RunID)
			a.mu.Unlock()
			cancel(nil)
		}()
		defer func() {
			if rec := recover(); rec != nil {
				turn.Logger.Printf("chat handler panic (run %s): %v", turn.RunID, rec)
				stream.Error(fmt.Sprintf("agent panic: %v", rec), wire.CodeInternal)
			}
		}()

		stream.start(turn.SessionID)
		err := a.chat(ctx, turn, stream)

		a.mu.Lock()
		wasCancelled := r.cancelled
		a.mu.Unlock()

		switch {
		case stream.terminated():
			// handler already ended the run
		// The first cause decides: a cut keeps its reason even if a user
		// cancel arrives later; a user cancel that came first leaves cause
		// context.Canceled, so CutReason is "".
		case CutReason(ctx) != "":
			// Fixed text per reason: the handler's raw error is not shown.
			reason := CutReason(ctx)
			text, ok := cutReasons[reason]
			if !ok {
				text = "turn cut: " + reason
			}
			stream.ErrorWithReason(text, wire.CodeInternal, reason)
		case wasCancelled:
			stream.Done(wire.StopCancelled, nil)
		case err != nil:
			stream.Error(err.Error(), wire.CodeInternal)
		default:
			stream.Done(wire.StopEndTurn, nil)
		}
	}()

	return nil
}

func (a *Agent) handleInvoke(msg *nats_service.NatsMessage) *nats_service.NatsServiceError {
	turn, verr := a.parseTurn(msg, false)
	if verr != nil {
		return verr
	}

	ctx, cancel := context.WithCancelCause(agentclient.WithUserContext(context.Background(), turn.Context))
	ctx = a.withMarker(ctx, turn)
	defer cancel(nil)
	a.mu.Lock()
	a.runs[turn.RunID] = &run{cancel: cancel}
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		delete(a.runs, turn.RunID)
		a.mu.Unlock()
	}()

	resp, err := a.invoke(ctx, turn)
	if err != nil {
		e := nats_service.NewServerError(err.Error(), wire.CodeInternal, err)
		return &e
	}
	if resp.RunID == "" {
		resp.RunID = turn.RunID
	}
	if resp.SessionID == "" {
		resp.SessionID = turn.SessionID
	}
	data, merr := json.Marshal(resp)
	if merr != nil {
		e := nats_service.NewServerError("marshaling response", wire.CodeInternal, merr)
		return &e
	}
	msg.ResponseBody = data
	return nil
}
