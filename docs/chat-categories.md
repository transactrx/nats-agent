# Chat categories and titles (protocol 1.9)

A session can carry a short label, the **category**, so UIs can group chats.
A tool that starts a chat for a user (for example a scheduler) can tag it.

## Metadata keys

Two keys in the chat-creation metadata (`wire.MetaChatCategory` =
`"chatCategory"`, `wire.MetaChatTitle` = `"chatTitle"`):

- `chatCategory`: the category the new session gets.
- `chatTitle`: the title the new session gets.

Both apply **only when the session is created**. Later turns that carry the
keys do not change an existing session; use `sessionsSetCategory` / rename.

## Verified token

The host honors the keys only when the request carries a verified identity
token (IDT). An unverified caller cannot tag a user's chats; the keys are
ignored.

## Normalization

Every label goes through `wire.NormalizeChatLabel`: control, bidi and
zero-width characters removed, whitespace collapsed and trimmed, cut to
`wire.MaxChatLabelRunes` (60) runes. An empty result means "no label".
The agent normalizes on `sessionsSetCategory` before it reaches the store.

## Tools never read categories

Each tool picks a stable, meaningful pattern for its labels (see the
scheduler example below) and never reads the user's existing categories.
Categories flow tool -> chat, not back.

## Endpoint and capability

Optional. A `SessionStore` that also implements

```go
type SessionCategorizer interface {
	SetCategory(ctx context.Context, userID, sessionID, category string) error
}
```

gets the endpoint `sessionsSetCategory` (`{userId, sessionId, category}` ->
`{sessionId, category}`; `""` clears) and the card advertises
`capabilities.sessionCategories = true`. Not found -> 404 /
`wire.CodeUnknownSession`. Client: `Client.SessionSetCategory`.
`SessionMeta.Category` and `SessionGetResponse.Category` carry the value.

## Example: scheduler

The scheduler creates a fresh chat for each run over a verified token with
metadata `{"chatCategory": "<job name>", "chatTitle": "<scheduled time>"}`:
the category is the job's name, the title the run's scheduled time formatted
`"Jan 2, 3:04 PM MST"` in the job's time zone (e.g. `"Dec 10, 7:00 AM EST"`).
So every run of a job lands under that job's name in the user's chat list.
