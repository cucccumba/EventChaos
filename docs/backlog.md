### Unify initialization response matching

Refactor WebSocket initialization to separate response matching from response classification.

- Replace `Matcher` in `InitializationStep` with `SuccessMatcher` and optional `RejectMatcher`.
- Remove `RejectConditions` from `JSONMatcher` to make all matcher implementations responsible exclusively for matching.
- Move response classification into `awaitResponse()`, checking `RejectMatcher` before `SuccessMatcher`.
- Return `ErrInitializationRejected` immediately when a rejection is matched.
- Preserve unmatched messages in `pendingBuffer`.
- Support independent combinations of Exact, Contains, Regex and JSON matchers for success and rejection responses.
- Update YAML scenario configuration and validation.
- Consider backward compatibility with existing scenarios.
- Add unit and integration tests covering successful initialization, explicit rejection, overlapping matchers, unmatched messages and response timeout.

**Goal:** provide consistent rejection handling across all matcher types, improve separation of concerns and eliminate unnecessary response timeouts when the server explicitly rejects an initialization request.
