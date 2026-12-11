package agent

import (
	"context"
	"encoding/json"
	"testing"

	nats_service "github.com/transactrx/nats-service/pkg/nats-service"

	"github.com/transactrx/nats-agent/pkg/idt"
	"github.com/transactrx/nats-agent/pkg/wire"
)

// plainStore implements SessionStore only.
type plainStore struct{}

func (plainStore) List(context.Context, string) ([]wire.SessionMeta, error) { return nil, nil }
func (plainStore) Get(context.Context, string, string) (*wire.SessionGetResponse, error) {
	return nil, nil
}
func (plainStore) Delete(context.Context, string, string) error            { return nil }
func (plainStore) Rename(context.Context, string, string, string) error    { return nil }
func (plainStore) SetFavorite(context.Context, string, string, bool) error { return nil }

// catStore also implements SessionCategorizer.
type catStore struct {
	plainStore
	got string
	err error
}

func (s *catStore) SetCategory(_ context.Context, _, _, category string) error {
	s.got = category
	return s.err
}

// newCatAgent builds an Agent directly (New() needs NATS); IDT disabled.
func newCatAgent(s SessionStore) *Agent {
	return &Agent{
		cfg:      Config{Name: "x", Description: "d"},
		sessions: s,
		idt:      idt.NewValidator(nil, nil, idt.Validation{}, nil),
	}
}

func catMsg(body string) *nats_service.NatsMessage {
	return &nats_service.NatsMessage{Body: []byte(body)}
}

func TestCardAdvertisesSessionCategoriesOnlyWithCategorizer(t *testing.T) {
	if newCatAgent(plainStore{}).Card().Capabilities.SessionCategories {
		t.Fatal("plain store must not advertise sessionCategories")
	}
	card := newCatAgent(&catStore{}).Card()
	if !card.Capabilities.SessionCategories {
		t.Fatal("categorizer must advertise sessionCategories")
	}
	found := false
	for _, e := range card.Endpoints {
		if e == "sessionsSetCategory" {
			found = true
		}
	}
	if !found {
		t.Fatalf("endpoints = %v, want sessionsSetCategory", card.Endpoints)
	}
	for _, e := range newCatAgent(plainStore{}).Card().Endpoints {
		if e == "sessionsSetCategory" {
			t.Fatal("plain store must not list sessionsSetCategory")
		}
	}
}

func TestSetCategoryRegisteredOnlyWithCategorizer(t *testing.T) {
	has := func(a *Agent) bool {
		for _, r := range a.sessionRegistrations() {
			if r.Path == "sessionsSetCategory" {
				return true
			}
		}
		return false
	}
	if has(newCatAgent(plainStore{})) {
		t.Fatal("registered without categorizer")
	}
	if !has(newCatAgent(&catStore{})) {
		t.Fatal("not registered with categorizer")
	}
}

func TestSetCategoryNormalizesAndCallsStore(t *testing.T) {
	s := &catStore{}
	a := newCatAgent(s)
	msg := catMsg(`{"userId":"u","sessionId":"s1","category":"  Ops\u202e "}`)
	if err := a.handleSessionsSetCategory(msg); err != nil {
		t.Fatalf("err: %+v", err)
	}
	if s.got != "Ops" {
		t.Fatalf("store got %q, want Ops", s.got)
	}
	var resp wire.SessionSetCategoryResponse
	if err := json.Unmarshal(msg.ResponseBody, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.SessionID != "s1" || resp.Category != "Ops" {
		t.Fatalf("resp = %+v", resp)
	}
}

func TestSetCategoryEmptyClears(t *testing.T) {
	s := &catStore{got: "old"}
	a := newCatAgent(s)
	if err := a.handleSessionsSetCategory(catMsg(`{"userId":"u","sessionId":"s1","category":""}`)); err != nil {
		t.Fatalf("err: %+v", err)
	}
	if s.got != "" {
		t.Fatalf("store got %q, want empty", s.got)
	}
}

func TestSetCategoryNotFound(t *testing.T) {
	a := newCatAgent(&catStore{err: ErrSessionNotFound})
	err := a.handleSessionsSetCategory(catMsg(`{"userId":"u","sessionId":"nope","category":"Ops"}`))
	if err == nil || err.Status != 404 || err.ApiStatusCode != wire.CodeUnknownSession {
		t.Fatalf("err = %+v, want 404/CodeUnknownSession", err)
	}
}

func TestSetCategoryRequiresIds(t *testing.T) {
	a := newCatAgent(&catStore{})
	for _, body := range []string{
		`{"sessionId":"s1","category":"Ops"}`,
		`{"userId":"u","category":"Ops"}`,
	} {
		err := a.handleSessionsSetCategory(catMsg(body))
		if err == nil || err.ApiStatusCode != wire.CodeMissingField {
			t.Fatalf("body %s: err = %+v, want missing-field", body, err)
		}
	}
}
