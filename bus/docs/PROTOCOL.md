## 1. Wire

### 1.1 Roles and connection model

A session is one JSON-RPC 2.0 connection. A peer is a session opened by a
product. A lane is a session spawned by the daemon with a one-use launch token
and therefore also accepts daemon-directed session and turn methods. The same
connection carries presence, tools, message delivery, lane control, and turn
results. There is no child presence connection and no relay connection to the
daemon.

Each frame is one UTF-8 JSON object followed by a newline and is at most 1 MiB;
an oversized frame is closed silently because no request ID can be assumed.
Request IDs are integers in `[1, 2^53-1]`, with each direction counting from
one in its independent ID space; gaps are allowed, and only range and
per-direction uniqueness matter. When JSON repeats a member, the last value
wins on both Go and JavaScript implementations. Notifications, batches,
unknown fields and explicit nulls are invalid. The first request is
`session.hello`. A worker sends it exactly once. A live peer may re-hello under
the identity-transition rule below. The daemon admits no other request from a spawned
worker until `session.open` has returned its session ID and that ID is durably
committed. Request admission captures the source identity and groups from the
exact current connection once; later identity changes cannot rewrite authority
for a request already admitted.

A request with a usable ID whose params or method are invalid receives its
correlated `invalid_frame` response, or `invalid_hello` for `session.hello`,
before the reader closes the connection. Without a usable ID the reader closes
without writing. The reader never dispatches a later frame after either case.
Cancellation retains the same outstanding correlation until its reply or connection
closure, with its observer and caller result target disabled. Late replies are
validated and drained. A reply already claimed by the reader wins cancellation.
Already-cancelled calls submit nothing. Drains count toward the existing
256-operation bound; no polling or eviction creates room.
A response whose ID does not match an outstanding call is also an invalid frame:
the receiver closes the connection and fails its pending calls once.

> **0.5.0 scope — local Unix-socket TLS is specified but NOT implemented.**
> `SESSIONBUS_LOCAL_KEY` is reserved; both kits consume and scrub it and reject
> a nonempty value. The implemented local transport boundary is filesystem
> ownership and modes: an owner-checked `0700` directory and `0600` socket.
> Host-to-hub TLS remains implemented and required. See the worker-kit
> environment boundary below. This amendment is co-signed by fable-architect
> and astra-architect.

The reserved local Unix-socket TLS extension specifies that, when the daemon's
optional `local_key` is configured, every peer and worker connection instead
uses TLS 1.3 on that same socket. The R1 key derivation and public-key pinning
apply with fixed labels `client` for the connecting side and `daemon` for the
listener; one shared key replaces federation's SNI lookup. A keyed daemon never
accepts plain frames. A kit without the required key reports `daemon requires
local key`; a keyed client connecting to a plain daemon reports the TLS
handshake failure. The key is never a wire field, argument, or log value.
Clients read the daemon Unix-socket path from `SESSIONBUS_SOCKET` first. When
it is absent, the path is `$XDG_RUNTIME_DIR/sessionbus/presence.sock`, or the
short `/tmp/sessionbus-<uid>/presence.sock` fallback when the runtime variable
is absent (including launchd on Darwin). The selected directory is absolute,
current-user-owned, and mode `0700`; sockets are mode `0600`. Startup rejects
a presence path or sibling `lanes/<32hex>.sock` path beyond the platform's Unix
socket usable limit (107 bytes on Linux, 103 on Darwin), naming the limit and
path. Lane basenames are fixed at 32 hex characters by hashing the qualified
session ID, so product and federated identifier length cannot change this bound.
Durable tables remain in the XDG state root. Every spawned lane receives the
selected socket alongside `SESSIONBUS_LAUNCH_TOKEN` and, when configured,
`SESSIONBUS_LOCAL_KEY`.

A product is a binary; started with a launch token in its environment it is a
lane worker, with no mode argument. Lane-only workers such as non-AI tools are
never started without a token, so a worker flag would be dead syntax for them.
A flag plus a token would also create two sources of truth and require errors
for both disagreement cases; the token alone leaves one fact and zero
consistency checks. Per-spawn tokens are single-use and expiring, so an
ordinary human shell never contains one.

Every session has one canonical ID `id@host` and, when named, one canonical
name `name@host`; every output uses those forms on the session's own daemon and on
every federated host. The product owns the ID part because it owns the session
primitive that can address it; the daemon mints no session IDs. A caller may
use a bare ID or bare name as shorthand for its own daemon's host.
Resolution splits a qualified name on its last `@`. Name parts are 1–128
printable Unicode characters, including spaces, with control characters excluded;
`/` and `@` are allowed. Name values are preserved exactly: no trimming,
whitespace collapse, tokenization on whitespace, or Unicode normalization. The
128-character limit counts Unicode code points. ID parts remain 1–128 printable
characters with no whitespace or control character. The last `@` is always the
canonical host boundary. Host parts match
`^[a-z0-9][a-z0-9-]{0,31}$`. For identity input, no `@` means a bare local part:
the daemon appends the caller's host, then tries exact ID before exact name. An
input containing `@` is always split at the last one, and an unknown right part
is `unknown_host` rather than a bare name. The schema carries the printable-name
pattern and code-point bounds; the daemon separately checks name, ID, product,
and host grammar so changing one does not loosen another. Overlong or
control-bearing product titles are rejected visibly and are never rewritten.
The wire has no generic tool frame: after hello, a peer or committed worker
originates the ordinary client-to-daemon methods in this section. Product-facing
start/wait/status/interrupt/list/send tools are caller-kit sugar over them.

Turn input and result strings, `message.send.message`, and
`message.deliver.body` are each limited to 262,144 decoded characters through
the closed generated types. The raw 1 MiB framing guard remains an earlier,
independent byte limit because UTF-8 width and JSON escaping are not character
counts. Before retention, the worker validates native results against the schema
and the full reply envelope using the largest permitted request ID. Invalid or
oversized output becomes `unavailable`; the kit neither fabricates a failed native
terminal nor truncates a successful answer. Product-reported `truncated:true`
remains permitted when it describes native output. Both kits emit compact JSON.

The closed parameter and result shapes are authoritative in
`bus/sdk/go/protocol/session.schema.json`, exported as bytes by each public SDK.
An implementation validates each frame against that schema with a small
interpreter and no validation library, then decodes it into the closed types.
Unknown fields, missing or null required fields, and out-of-range values are
rejected before product code runs. The shared fixture file tests the same
definitions in Go and JavaScript. Optional product discovery is list data, never
launch authority. The same schema defines independent lane policy and stable
run collection within its existing **440-line cap**.

Authorization is visibility: a session may start, read, acknowledge, interrupt,
close, or message a lane exactly when it can see it through a shared group in
`session.list`. Lifetime ownership is separate: it determines cleanup on owner
exit, never an additional per-caller access restriction.
Peer identity and groups are asserted rather than attested on the trusted local
socket, and federation trusts the remote daemon's assertions. No peer
credentials, signatures, or other security machinery belong in this protocol.

There are eighteen methods.

#### `session.hello`

The session sends `session.hello` first. The request is one closed union. A peer
supplies its product-native bare `session_id` and an optional unqualified `name` part, plus
`groups` and `info`; the name part may itself contain `@` or `/`. The daemon
qualifies the ID and any present name with its effective host before installing the peer. A worker instead supplies a
one-use `launch_token`, its supported non-identity open fields, its ordered
extra-argument descriptions, optionally the product version, and optional
`supports_message_run`. Every managed worker must advertise this capability;
the daemon rejects spawning a worker without it before native Open. The branches are mutually
exclusive: a request with both discriminants or neither is invalid. A worker
sends hello only after its product and plugin are app-ready, so hello success is
the sole readiness fact. A peer ID matching a durable lane row is invalid. A
worker's product must equal the product recorded by its launch-token
reservation. The result is `{}`.

A peer publishes its authoritative native session ID, launch groups and product information once known. The native name is optional. Omit name when the product has not reported one; an empty string or generated stand-in is not a name. An unnamed peer is live and addressable by its session ID and normal groups. Name lookup does not match unnamed peers. A subsequent native title report updates the same peer identity using the existing rehello operation. Absence of a title field on an unrelated product event is not a title-removal assertion.

Name absence survives summaries, delivery-source metadata, and federation; it
is never qualified into `@host`. Go `PeerIdentity.Name` uses the empty string
in memory for absence and omits it on the wire. Go `Rehello(ctx, "", info)`
and JavaScript `rehello(signal, undefined, info)` explicitly remove a name.
Every rehello is a complete identity assertion: an omitted name means no name
now. The adapter sends that assertion only when the product reports removal.
An explicit empty string on the wire is invalid. Lane names remain required
and follow the daemon naming contract; names are not unique.

A live peer may send another hello. With the same `session_id`, it updates the
product-owned name and `info` in place; `groups` must equal the original
declared slice exactly, including order, or the daemon returns `invalid_hello`
and closes the connection. With a
different `session_id`, identity replacement is atomic: the old transient
entry and private group are removed, its reply sinks are detached, and pending
inbound deliveries fail once before the new hello is acknowledged; the new
identity is then installed with its own private group and the new hello's
groups. Requests already admitted retain their captured old source. This
same-connection transition sends no `session.superseded`. A worker never sends
a second hello.

#### `session.superseded`

The daemon sends the displaced connection the ID-bearing request
`session.superseded` with `{}` when a new peer connection claims the same
canonical identity. The displaced client marks that identity terminal before its
best-effort `{}` response, closes, and never reconnects that identity. The new
connection is already current, so every request from the displaced connection,
including another hello, is rejected. After the directory replaces the exact
entry and releases its mutex, the old connection's owner writes the supersession request once with
`supersedeWriteBound = 1s`, closes the old local socket, and never waits for an
acknowledgement. A writable socket returns immediately; the bound only stops a
dead client from blocking this path. If a displaced client races one final reconnect, that new claim
may cause one more swap; because each displaced instance becomes terminal, the
race is bounded and cannot flap indefinitely.

#### `session.list`

A connected session sends `session.list` with an optional `session_id` filter.
Without `session_id`, including a host-only request, the result contains only
visible sessions with an active connection. An explicit `session_id` filter is
record lookup: an exact ID returns its visible row in either state; otherwise
all visible records with that name are returned, including archived lanes. Each item reports canonical `id@host` and, when named,
`name@host`, whether its one
connection is open, and whether one run admission is active. Lane summaries also include normalized
`policy`; peers have no lane policy. The host is already carried by both canonical identities, so no
separate summary host field exists. This single method
replaces peer listing, lane listing, and lane status. Its optional `hosts` array advertises product names by host. Whenever
the local optional non-empty product list is configured, the daemon's effective
local host identity is present; an empty list is treated as absent. Federated
hosts contribute their published lists.
Advertisement never gates launch: the service PATH remains authoritative.

Every successful list also returns `self_info`: the originating caller's canonical
`session_id`, optional canonical `name`, `product`, and `groups`, captured when the
request is admitted. It is independent of the selected rows: a host or session
filter can exclude the caller without removing `self_info`. Federated lists keep
the originating caller, including directed queries to another host. This is the
same public identity used for message sources; credentials and owner tokens are
never included. Use `self_info.session_id` to recognize self, not a name or list
position. An unfiltered list includes the connected caller.

Identity is unique by ID, never by name. Fresh spawn permits equal names even
while another lane is connected. Active commands resolve IDs and names only
in the connected-entry map, including idle workers; archived records are not
candidates. Exact ID takes precedence. One matching name selects that entry;
several return send's `rejected/ambiguous` or a control's `unknown_session`.
With no active match, the target is `unknown_session`, even if a retained row
has that ID or name. A name-filtered list supplies all visible IDs for choosing
among duplicates. Control selectors retain the ID-part grammar; list filters
accept names as send does, including whitespace.

| Command | Candidate set |
| --- | --- |
| send, run/start, status, wait, ack, interrupt, plain close | Active connections only, by name or ID; group sends also exclude archives. |
| list without `session_id`, including host-only list | Active connections only. |
| list with explicit name/ID `session_id` | Visible records in both connection states; exact ID wins, name enumerates all matches. |
| forget (`session.close`, `forget:true`) | Visible records in either state, by ID or unambiguous name. |
| resume, trace | Existing exact-ID record paths; no by-name resume or trace. |


Updated SDKs accept an absent `self_info` from older daemons; that means identity
is unavailable in this response and must not be guessed. Previous SDKs reject
unknown response fields, so upgrade clients before deploying a daemon that emits
`self_info`.

Lane-row identity is immutable. Peers have no durable rows and follow the
re-hello and connection-supersession rules above. A session outside the caller's visibility is indistinguishable
from a missing session and yields `unknown_session`. Federation forwards
canonical identities unchanged; receiving daemons never relabel them. Host
qualification is a daemon invariant rather than a JSON-schema constraint.

#### `message.send`

A connected session sends `message.send` to exactly one `target`, one explicit
`targets` list, or one `group`. The daemon resolves recipients from current
connections, sends each one `message.deliver`, and returns one truthful receipt
per attempted delivery. The request retains one message body; explicit
multicast and group expansion do not create another protocol method.
Resolution validates the target name-part grammar, then tries exact canonical
session ID and canonical visible name. Bare input is first qualified with the
caller's own host. Each label yields its own receipt: an unknown session,
unknown host, or ambiguous name is rejected with that reason, while every
resolvable target is delivered. Resolved recipients are deduplicated by session
ID. Deliveries run concurrently, and one response returns their receipts in
label order after deduplication. There is no multicast timeout.

#### `message.deliver`

**Product boundary.** The target session's endpoint is part of the recipient
product. It may be built into the native application or supplied by a helper,
MCP server, plugin or extension; Sessionbus neither distinguishes these
implementations nor needs their internal delivery details. Delivery to that
endpoint is delivery to the product. Below, "adapter" and "integration" name
that endpoint as part of the product. The receipt reports that protocol handoff,
with the evidence described by its disposition below. There is no second
Sessionbus delivery stage or receipt for the product's internal steering or for
model consumption or reaction in the current protocol.

An acknowledgment of actual model consumption could be considered in future
as a separate receipt, without extending or delaying the delivery receipt. It
is explicitly outside the current implementation effort and is not a prerequisite for delivery, wake or steering. No intermediate internal
handoff acknowledgment is required by Sessionbus.

The product integration is responsible for actually queueing input, waking an
idle agent and feeding a busy agent's next supported model call. These are
required product behaviors behind the endpoint, not additional daemon delivery
stages. A receipt or a clean failure report does not implement them. Their
implementation and testing must not be replaced by a stronger receipt protocol.

The daemon sends `message.deliver` to the target session with the message ID,
authoritative canonical `id@host`, optional `name@host` source identity, and body.
Every product implements delivery while idle and while a turn is running.
Delivery is a request for work: an idle agent must start a native turn without
a human prompt or a separate `run`. Active delivery joins native processing;
an input crossing the active-to-idle boundary must still be processed
automatically. Admission refusal, capacity failure, and uncertain transport
must remain explicit; none may be disguised as successful passive storage.

**Required active-work delivery.** This is the original product requirement,
not an optional adapter policy: every agent product, in both interactive and
lane modes, MUST make a message arriving during ongoing work available to that
work at the next supported native input/steering boundary. The product MUST NOT
hold it until the entire task, agent run, or lane Run reaches its final terminal
or becomes idle. An hour-long task must be able to receive corrections and
coordinate with peers while it is still working. A native processing boundary
may occur between model responses or tool steps; this does not require interrupting
an in-flight model response or tool call instantaneously.

A receipt is the product endpoint's answer, not evidence of model consumption
or an exemption from this scheduling requirement. In particular,
`queued_for_next_turn` MUST NOT be interpreted as
permission to defer every busy message until after the whole current task.
Products with no suitable native mechanism have a conformance gap to resolve
or report explicitly; documenting eventual delivery does not make them conforming.
Idle wake and recovery of an input that actually crosses completion remain
required, but do not replace delivery during active work. Queue ownership,
interruption loss, capacity, identity and no-replay remain separate obligations.
Forced abort/restart or replay of an uncertain submission is not a substitute
for active-work delivery.

**Acceptance (BUSY-MID).** On each product's interactive and lane surfaces,
start a multi-step task, send a unique message while that task remains active,
and observe the agent consume and react to it before the original task's final
terminal. Record the native identity, message, active-work evidence, reaction,
and terminal ordering. A transport receipt, retained queue item, reply in a
later Run, or automatic turn after final idle is insufficient. Existing evidence
may be reused only if it demonstrates this ordering; otherwise the property is
unverified. Retain historical tests and fixes, but do not carry their PASS labels
from a weaker acceptance criterion.

This is a product behavior test, not a runtime acknowledgment required by
Sessionbus. The daemon does not inspect model calls or wait for this reaction
before reporting delivery to the product.

The [owner's verbatim requirement and the recorded acceptance failure](../../docs/requirements/ACTIVE-WORK-MESSAGING.md) are part of this requirement's
provenance. Product implementation limitations, receipt terminology, test fixtures and release
reviews must not silently weaken it. A proposed relaxation must identify the
behavior lost and obtain an explicit owner decision; a generic merge/release
approval is not such a decision.

Its result is exactly one closed receipt: `written`, `injected`,
`queued_for_next_turn`, or `rejected` with a nonempty reason.

The dispositions are the product endpoint's truthful reports. They do not
expose another endpoint for the daemon to deliver to or wait on.

> `written` reports that the product endpoint completed one local transport write of the complete frame to its captured session, with no explicit error observed before answering. This is the endpoint's report of its internal handoff, not a separate Sessionbus delivery stage. It acknowledges only that write, not parsing, session-ID acceptance, retention, scheduling, presentation or model consumption. EOF without response bytes adds no acknowledgment; absence of an observed rejection is not proof of acceptance.
>
> `injected` reports an identity-bound admission acknowledgment observed by the product endpoint. `queued_for_next_turn` acknowledges input retained for automatic processing. For peers, the product must actually schedule that processing; for lanes it can also acknowledge the daemon's bounded queue after a definite pre-submission refusal. Queueing does not establish injection, durability or model consumption. It must not mean waiting for another human prompt or explicit Run. Products must preserve idle wake and the active-to-idle handoff; passive retention alone is not conforming. A local write alone qualifies only as `written`; an explicit retention undertaking is distinct from a write, and `accepted` is not an additional receipt disposition.
>
> The product preserves the captured session identity and frame contents across asynchronous work; a later identity report never retargets the frame. A product `rejected` result requires an observed refusal or failure before submission, with a reason identifying that boundary. An uncertain write or post-submission transport loss must not be represented as a refusal or proof of non-consumption.

For every non-rejected sender receipt, `session_id` and `delivery_id` are
required and `reason` is absent. For an uncertain submission, the product
callback returns/throws the existing public `ProtocolError` with code `-32603`
(`internal`) and a diagnostic string in `data` identifying that uncertainty.
Both Peer and Worker kits preserve that RPC error instead of converting it to
a product rejection. The daemon reports its existing `rejected/no_receipt`:
no product receipt was obtained, and whether the product acted is unknown.
When the destination daemon rejects a delivery before enqueueing it because the
selected target has no current connection, it instead reports
`rejected/not_submitted`. That reason proves only this delivery attempt was not
dispatched; it says nothing about an earlier attempt or a future connection.
A connection lost after dispatch, a stale response, or an uncertain native
admission still reports `no_receipt`. A remote destination can return the same
proven `not_submitted` receipt; loss of the federation response cannot establish
that fact. Older daemons may still use `no_receipt` for an offline target, so
callers must not infer non-submission from connection state alone.
A completed write followed by native EOF without response bytes may report
`written`; EOF itself adds no acknowledgment. Partial or uncertain completion
must use the error path, not `written`. Neither path retries or replays.

BN01/BD01 require a coordinated upgrade: install the compatible daemon, both
public kits, and all federated/caller validators before enabling unnamed peers
or `written` callbacks. This amendment keeps protocol number 1; the closed old
validators are incompatible. Package previews are pinned to the reviewed PR
commit; a compatible published kit must get a new package version before
consumer release. There is no negotiation or fallback to `injected`/`accepted`.

#### `lane.describe`

A session sends `lane.describe` with a product token and optional `host`.
Absent `host`, or `host` equal to the local daemon, runs locally; another
connected host forwards the identical request one hop and performs the complete
probe there. The authoritative daemon starts `<product>` from its service PATH
with empty argv and a rowless one-use launch token in its environment, consumes its worker hello, returns the declared open
fields, extra arguments, and optional product version, then closes it without
sending `session.open`. The hello is emitted only after app-ready. Exit before
hello fails with the exit code and bounded trailing stderr; there is no
readiness object or readiness phase.

#### `lane.models`

A session sends `lane.models` with `product` and optional `host`, using the
same host selection and federated lane policy as `lane.describe`. The
authoritative daemon replies with its canonical `host`, the requested
`product`, a `state`, and an array of native selectors `models`.

```json
{"product":"example-peer","host":"workstation","state":"available","models":["provider/model"]}
```

- `available` means the worker returned its native catalog. The array may be
  empty. Pass a returned string unchanged as `lane.spawn.open.model`.
- `unsupported` means the installed worker or native build has no catalog
  source. `unavailable` means the source failed, returned invalid data, or
  the catalog does not fit the worker hello or result frame.
  Both states carry an empty array.
- Unknown hosts and products, policy refusals, launch failures and transaction
  timeouts use their normal RPC errors.

The list reflects the service account's default lane configuration and
working directory at query time. It does not preflight a later request's
workspace, provider override, login, quota, or model availability. Only the
native IDs are returned. The maximum is 1024 unique selectors, each up to 192
characters. Over-limit or malformed catalogs fail without a partial result.

The daemon launches the product using the existing rowless worker transaction.
The one-use token with prefix `sbt1:av1:fp1:ut1:lm1:query:` requests a catalog in
`session.hello.model_catalog` with `state` and `models`. A worker that cannot
supply it may omit that field. There is no `session.open`, lane registration,
native prompt, or completion record. The probe ends at worker hello or at the
existing launch bound. Abandoning the call stops waiting for the reply, and
the daemon still cleans up the admitted probe.

The Go and JavaScript SDKs negotiate `lane-models/1` on local hello before
sending the call. Peers opt in through `info.sessionbus_lane_models` and
workers through `supports_model_discovery` on an `lm1:` token. Only a
`query:` token requests catalog work. An older product worker can still say
hello to a current daemon. Upgrade the hub and participating daemons before
using this new method across hosts.

#### `lane.spawn`

A session sends `lane.spawn` either with a caller-chosen name leaf, product, open
options, optional `extra_groups`, and optional `host` for a new lane, or with
`resume_session_id` for a durable offline lane. Both forms accept the independent
policy fields below and optional live `trace` mode `off`, `events`, or
`content`; native open options cannot be overridden on resume. A peer's private group is
`session:<id@host>`. A lane's private group is `<parent private group>/<leaf>`;
its default groups are exactly its parent's private group and that new private
group, plus `extra_groups`. The parent's other memberships are not inherited,
and the daemon permits any explicit extra group without checking the parent's
membership. The daemon composes the lane's canonical name as `<parent name
part>/<leaf>@<target host>`. Nested spawns extend both paths: peer `pA@pdev`
with ID `u@pdev` has private group `session:u@pdev`; after it spawns `pD` and
that lane spawns `pE`, the grandchild is named `pA/pD/pE@host` and has private
group `session:u@pdev/pD/pE`. Each level sees exactly one level down by
default; granting the grandparent's private group or a shared group through
`extra_groups` widens visibility explicitly. The leaf itself may contain `/` or
`@`, and the last `@` remains the host boundary. A composed name
part beyond 128 characters is invalid request data. Absent `host`, or `host` equal to the local daemon, spawns locally;
another connected host forwards the identical request one hop and performs the
entire transaction there. The row exists only on that authoritative target.
Resume never carries `host`: its session ID already selects the host. The
authoritative daemon resolves and starts the worker, waits for hello, sends
`session.open`, durably
commits the product-returned session ID, and only then returns `{session_id,policy}`. The row
stores the original closed open-options object as one JSON value. Resume replays
that stored value unchanged, preserving `arguments` order, with
`resume_session_id`; policy selection is separate from immutable native open options. The one
spawn/open transaction timeout covers all of those steps.
Unsupported supplied
open fields, an invalid session ID, exit, or timeout fail truthfully and do not
publish a live session.

One lane owner processes the open result, exit, timeout, and shutdown in event
order, so exactly one outcome finishes the request. A fresh spawn has no ID;
its name is not reserved. The launch token, not a speculative ID, keys the
provisional worker until open returns.
Resume requires the returned ID
to equal `resume_session_id`. A fresh open returning an ID already held by an
existing row fails with `spawn_failed` and the exact text `session id already
exists`. The lane owner commits while handling the open response, before it
handles the next inbox frame. An exit drains the closed socket first, so an
already-written valid open response can commit; EOF first fails the spawn.

The normalized `policy` contains `persistent`, `auto_close_ms`,
`notify`, and, when applicable, `owner_session_id` or `notify_target`.
Fresh defaults are `persistent:false` and `auto_close_ms:60000`.
Idle wake is mandatory, not a policy choice. Zero disables auto-close; positive values are milliseconds
up to 9223372036854. Persistence controls owner-exit cleanup independently of
terminal auto-close. All four persistence/auto-close
combinations are supported. Open performs no input and arms no deadline.

On resume, persistence survives and may be promoted, never demoted. A
nonpersistent lane acquires the resuming owner. Omitted auto-close resets to
60000; custom or disabled grace must be supplied again. Parent-owned lanes notify their current owner by default;
`notify:false` disables that delivery. An explicit `notify_target` may name that
same owner; a different target is rejected.
Fresh persistent lanes have no implicit target: `notify_target` enables it,
`notify:true` requires a target, and `notify:false` clears it. A simultaneous
false and target is invalid. Persistent resume preserves an omitted target;
promotion preserves the prior enabled owner destination as its explicit target.

Completion pointers are messages and wake idle recipients. To bound automatic
notification chains, a run seeded by a completion pointer emits no automatic
completion pointer of its own. Its output is still retained and collectable,
including by a third-party owner who consequently receives no automatic notice
for that run. Explicit sends made by the woken product remain ordinary messages.
A trace-seeded run keeps the existing completion behavior.

Completion origin is daemon-owned metadata, absent from public message params.
The authenticated federation envelope carries `completion:true` only for a
single-target generated pointer. It survives delivery hold/reseed, but is not
inherited by the product's explicit sends. Updated links negotiate TLS ALPN
`sessionbus-wake/1`, which also supports trace and roster. Across an older link,
a marked completion forward returns `forward_lost` without dropping the marker
or closing healthy federation; ordinary sends continue. Deploy the matching hub
and host daemons to preserve cross-host completion notifications.

The authenticated spawning caller owns nonpersistent lifetime. Same-ID peer
supersession atomically transfers that lifetime before retiring the old
attachment. Name updates preserve it; different-ID replacement or actual detach
ends it. A subsequent reconnect cannot revive cleanup already admitted.
Publication rechecks owner lifetime, including loss during provisional Open.
The worker launch-token claimant and visibility groups are not lifetime owners.

#### `trace.configure`

A parent sends `trace.configure {session_id,mode}` with mode `off`, `events`,
or `content` for one direct child. The result is the effective
`{session_id,mode}` at the live observation boundary. Only the daemon-validated
live parent relationship grants this authority; visibility, group membership,
or a claimed session ID does not. The setting defaults to `off`, is held only
in memory, and is neither `LanePolicy` nor durable row state. An omitted
`lane.spawn.trace`, including on resume, selects `off`; a former parent's
setting is never inherited.

The initial `events` scope covers Sessionbus message-send and settled-delivery
metadata. `content` additionally includes the message body. Run/lane lifecycle
events and native prompt or result content are outside this slice. A parent copy
uses ordinary `message.send` / `message.deliver` body delivery, with no new
delivery fields or event transport. Copies are live and best-effort: there is no
trace persistence, replay, catch-up, or recovery after restart.

This remains protocol 1, but the method and spawn field extend closed request
schemas. Daemon, SDK validators, and tool declarations therefore require a
coordinated upgrade. Older daemons reject unsupported trace requests through
their existing closed decoder; a trace-aware daemon returns `unsupported_trace`
when an involved federated host or hub cannot carry the requested control.
Callers must not interpret either failure as enabled tracing. Upgrade every
daemon and hub involved before requesting tracing again.

#### `session.open`

The daemon sends `session.open` only to a token-authenticated worker. It carries
always-present canonical composed `name` and `groups`, optional
`resume_session_id`, and one closed `open` object containing only the
non-identity options accepted by `lane.spawn`, plus normalized `policy` outside
that native options object. Values of `permission_mode`,
`model`, and `reasoning_effort` are product-native strings passed through
verbatim: the daemon checks only shape and declared field support, while the
worker rejects an unsupported value as `spawn_failed` with
`stderr_tail:["unsupported value <field>=<value>"]`. `arguments` is an ordered
array passed verbatim to the product integration. Hello's `extra_arguments`
entries document those strings for callers; the daemon never interprets or
enforces them. The worker applies `name` as the product's session title wherever
the product exposes a title primitive, creates or resumes the native session,
and returns `{session_id}`. A successful result is
the commit point that turns the provisional worker connection into lane
presence. A probe never receives this method.

#### `turn.start`, `turn.run`, and `turn.execute`

A caller sends `turn.start {session_id,input}`. The daemon reserves its one run
slot and sends `turn.execute {session_id,run_id,input}` to the resident worker.
The worker reserves capacity before native dispatch and acknowledges a canonical
`RunRef` `{session_id,run_id}`. This is worker acceptance, not native message
admission or a terminal. `turn.run` has the same caller input and composes that
admission with a non-consuming terminal wait, returning `RunStatus` below.
Neither operation consumes the result. New admission cancels the previous
terminal deadline; a proven pre-admission refusal restores the exact prior
deadline and reuses its provisional sequence. Receipt failure after admission
never rolls back the run.

Run IDs are an opaque worker-lifetime generation plus contiguous positive
sequence (`generation/1`, `generation/2`, ...), allocated by the daemon and
validated by the kit before native dispatch. Only refused provisional IDs may
be reused. Returned session IDs remain canonical across federation. Resume
starts a new generation and does not recover answers from the retired worker.

For every idle lane delivery, the daemon reserves the ordinary run slot
and adds its private `run_id` to the original `message.deliver`. There is no
passive delivery mode and no additional caller command is required. The Worker
invokes `RunInput` with exactly one text input or full delivery seed. The seed
preserves original message ID, source and body; its private transport run ID may
be removed before the callback. `Run.ReportDelivery` answers that original RPC
once with the product's receipt and may block on its transport write.
Products must call it outside their internal reader locks. Missing or uncertain receipt
uses Internal/no_receipt, not a guessed refusal. Invalid receipt encoding or
write failure closes the connection so the original request cannot hang.
Active delivery keeps the ordinary native admission path and Run token and
follows the required active-work delivery contract above. An automatic later
Run is not a substitute for consumption during ongoing work.
At the final native handoff, the product synchronizes delivery with native turn
completion. If the turn ended and nothing was written, steered or queued, it
returns `ProtocolError(-32004, not_running)`. This refusal must precede any
native submission. The kit also returns this error
without invoking the product when the run is already absent or its context is
cancelled. The product check is still required: completion may race the kit's
check. Never return this error after native admission or an uncertain write.

**Current implementation gap.** Existing adapters may also return `not_running`
while native work is still active because they lack an active-delivery path.
The daemon fallback described below preserves automatic eventual processing;
it does not satisfy active-work delivery in that case. That adapter behavior
requires correction. The valid completion-race fallback and its no-replay
protections must be preserved when correcting it.

This fallback schedules work after the product's definite refusal; it is not
a further delivery stage inside the product.

For this pre-submission refusal on an ordinary lane delivery, if ready already
arrived, the daemon immediately admits the message as new work and returns its
product receipt. Otherwise it reserves one future worker record, retains the
message under its existing 256-call bound, and immediately answers the sender
`queued_for_next_turn`. It must not hold the sender RPC until the recipient's
turn ends: two active agents awaiting each other's send would deadlock.

After the current `turn.ready` acknowledgment, the daemon automatically starts
one retained message as a new Run; subsequent retained messages start FIFO after
each preceding Run ends. No human prompt, public Run, or sender retry is needed.
Message ID, source, body and daemon origin markers are preserved. Future record
reservations count alongside all unacknowledged Run records against the worker's
256-record bound; completion does not free a record. Successful matching-worker
`turn.ack` releases capacity. A full queue or record budget returns Busy before
queue acknowledgment, and explicit starts cannot consume reserved slots.

Queue admission is in-memory, not durable or a native receipt. Close, disconnect,
and daemon loss discard queued work; the original receipt is not retracted.
When communication logging is enabled, later native admission or queue loss is
recorded on the recipient daemon with the original message ID. There is no second
sender receipt. The new Run retains its result and follows the normal completion
notification rule. Peers and already-seeded runs never enter this retry path.
Internal/no-receipt uncertainty is never retried.

#### `turn.status`, `turn.wait`, and `turn.ack`

The Worker SDK owns one ordered cursor, at most 256 run records, with terminal
bodies held only there. The daemon keeps admission/policy metadata and routes
reads; the Caller keeps no run map. `turn.status {session_id,run_id?}` reads a
snapshot; an omitted run ID selects the oldest unconsumed record.
`turn.wait {session_id,run_id?,timeout_ms?}` waits for that same non-consuming
snapshot to become terminal. An explicit timeout may return running; omission
waits without a local polling limit. Both return `{session_id,run_id,state}`:
`running` has no result, `done` includes the native terminal `result`, and
`unavailable` includes a nonempty `reason` without a fabricated native terminal.
A missing or retired record or initially disconnected lane is `unknown_session`; loss after active selection uses
`not_connected`. At most 256 active reads are admitted, independently of the
existing transport correlation bound. Capacity is reserved before new work and
older output is never silently evicted. A full 256-record cursor rejects new
message-triggered work with explicit Busy backpressure; owners must collect and
acknowledge records. Delivery does not silently evict or auto-ack results.

`turn.ack {session_id,run_id}` consumes only the oldest terminal record and
returns `{}`. A repeat acknowledgment of an issued, already consumed ID in the
same generation is idempotent; future/nonexistent IDs are not consumed IDs.
Acknowledging a later retained record is busy. Status, wait, cancellation and
collector replacement do not consume output or reset grace. CLI/stdio callers
acknowledge after successful complete output emission. Pre-cancelled ack submits
nothing; once submitted, the kit settles acknowledgment despite later caller
cancellation. A lost ack response leaves consumption uncertain. Ack means cursor
consumption, not proof a native model or display received the answer.

#### `turn.ready`

The worker sends `{session_id,run_id,state,outcome? ,reason?}` with terminal
metadata only: done includes native outcome, unavailable includes reason.
The daemon releases that admission and, for a native terminal including failed
or interrupted, arms the independent auto-close deadline. `unavailable` without
an observed native terminal releases the slot but arms no new grace. The worker publishes
its cursor on the control acknowledgment, before dispatching a subsequent frame.
No terminal body is copied into the daemon. The control acknowledgment certifies
processing, not native receipt or output collection.

When notification is enabled, the daemon sends an ordinary peer message under
the actual lane identity to its owner or persistent notify target. The body is
only a lane/run collection pointer, never the answer or admission receipt.
The receiving product's normal native delivery policy applies, including mandatory idle wake. No-notify omits it. Failed/unavailable delivery consumes
nothing, extends no deadline and creates no retained notification or retry.

#### `turn.interrupt`

Either a caller sends `turn.interrupt` to the daemon or the daemon forwards it
to the addressed lane. The request carries only `session_id`.

A successful turn.interrupt RPC records or coalesces the interrupt request for the outstanding run. Its empty result does not certify native acceptance or completion. Concurrent requests during an attempt and later requests after a successful callback return `{}` without another native call. A failed callback clears the captured run's interrupt mark, emits the prescribed quoted diagnostic, and answers its initiating request with `internal` (`-32603`) and string data `product interrupt failed`; a later explicit request may try again. There is no automatic retry, including after partial native effects. Only the native run terminal supplies the stopping outcome. Idle remains not_running.

There is no interrupt grace timer and no `timed_out` outcome: if the native run
remains unresponsive, the caller closes the session.

#### `session.close`

Either a caller sends `session.close` to the daemon or the daemon sends it to
the addressed lane. The request has optional `forget`, default false. The
worker asks the product to close and always returns `{}`; a product cleanup
error is one quoted line on worker stderr. One constant `closeBound = 10s`, measured from when the daemon sends `session.close` to the Worker, bounds the entire close path. A result before the bound makes the
daemon close the socket, send TERM, and reap; expiry makes it close the socket,
send KILL, and reap with no second waiting period. The spawn/open transaction
bound and `closeBound` remain the two operation bounds; the independent
terminal auto-close deadline is lifecycle policy.

If close arrives during a run, the worker kit interrupts once, awaits that same
run's terminal result, and then closes natively; the whole sequence must fit
inside `closeBound`. If the
bound forces a kill, worker EOF fails the outstanding caller exactly once; the daemon never
fabricates an interrupted result.

After orderly close or unrequested EOF, the durable row is offline and
resumable. Plain close targets active connections only, so a later close of
that archived ID or name returns `unknown_session`. `forget:true` deletes the
offline durable
row directly; for a connected row it deletes only after the worker is stopped.
Neither path opens or deletes product-owned native history. There is no closed
row state. Independent terminal auto-close uses this same Close path; product
adapters own no archival timer.

### 1.2 Edge rules

- A hello with both `session_id` and `launch_token`, with neither, or with fields
  from the other branch is invalid and closes the connection.
- A peer re-hello with the same ID updates name and info only; changed groups
  or group order are `invalid_hello`. A different-ID re-hello ends the old transient identity
  once, detaches its reply sinks, fails pending deliveries once, and installs
  the new peer, private group, and groups before acknowledging on the same
  connection, without a supersession frame. Already-admitted requests retain
  their captured source identity and groups. A worker re-hello is invalid.
- A peer hello whose ID belongs to a lane row is invalid. A worker hello whose
  product differs from its token reservation is invalid; the token lookup is
  the authority for both facts.
- A rowless describe token can authenticate hello but can never authorize
  `session.open`; EOF after describe is the worker's normal exit.
- Worker-originated session methods before the session ID commit are rejected.
  The lane owner commits while handling the successful open response, before
  handling the next inbox frame; commit failure closes the provisional
  connection. The kit adds no additional commit buffer, gate, or
  acknowledgement. After commit, the same connection is the lane's presence
  and uses those ordinary methods; there is no tool frame.
- A second explicit start/run while the native slot is occupied returns busy.
  Message wake uses that same slot, never a second scheduler.
- `lane.spawn` with `resume_session_id` naming a connected row returns
  `already_connected`; lanes never use supersession to manufacture a second
  worker connection.
- New `lane.spawn` never checks name uniqueness. Equal names may identify
  different native IDs, whether connected or archived. Durable load retains
  all of them while continuing to reject duplicate IDs and invalid rows.
- A peer private group is `session:<id@host>`; a lane private group recursively
  appends `/<leaf>` to its parent's. A new lane receives exactly its parent's
  private group, its own private group, and explicit `extra_groups`; no other
  parent group is inherited. With no extra group, only its parent sees it by
  default. The trusted daemon accepts any explicit extra group.
- Composed lane names and recursive private groups record creation ancestry.
  A later peer or parent rename does not cascade into existing child names or
  group paths, and attached lane titles stay fixed.
- A lane row is claimed for resume, close, or forget until that operation's
  cleanup finishes. New run, interrupt, close, resume, or forget requests for a
  claimed connected row return `busy`; nothing waits on a row. Resume and
  forget also reject a claimed archived row as `busy`. Active commands never
  resolve that archived row. Delivery to a claimed but still attached lane
  proceeds. Fresh spawn's launch token remains claimed through cleanup.
- Resume acquires product-side exclusive ownership before touching the existing
  native session and holds it through cleanup. Fresh open does the same before
  create when the wrapper chooses the ID; when only the product can allocate the
  ID, there is no pre-existing identified resource to fence, so it acquires the
  ID-keyed lock immediately after allocation and before every later mutation.
  Wrappers pass the wrapper host's flock file description into the native
  child, so abrupt wrapper death cannot free the lock while a surviving child
  writes; contention is `spawn_failed` with `session busy`. A native product's
  own mechanism qualifies only when it excludes competing processes.
- Active commands addressed to an archived lane by name or ID return the
  existing unknown answer; they never read the record corpus. Forget is the
  offline row operation described above. Resume is explicit `lane.spawn`
  with `resume_session_id`; the caller kit does not automatically resume it.
- `turn.interrupt` while no run is outstanding returns not-running. An accepted
  interrupt does not promise that the native product has already stopped.
- Collector timeout/disappearance leaves the Worker cursor intact while the
  worker remains active. Actual lifetime-owner exit separately closes a
  nonpersistent lane and invalidates its cursor. Persistence does not disable
  auto-close or enable wake.
- Worker EOF cancels every callback, never invokes interrupt afterward, calls
  native close once if open committed, fails pending calls exactly once, and
  leaves the durable row offline.
- `session.close` has one 10-second deadline from close admission through process
  reap. Deadline expiry closes the socket, sends KILL, and adds no grace period.
- Same-identity replacement atomically makes the new peer current, sends
  `session.superseded` to the old exact connection, and prevents reconnection by
  that displaced identity instance.
- Delivery is mandatory during active work as well as at idle. Products must
  meet the active-work delivery and BUSY-MID requirements in `message.deliver`.
  A wrapper or daemon queue that waits for the entire active Run to finish is
  not a conforming substitute. Receipt vocabulary is not a capability waiver.
- A worker binary absent from PATH fails as `unknown_product`. A binary that
  starts but exits before hello fails describe or spawn with bounded trailing
  stderr and its exit code when one exists. Neither fabricates readiness.
- Optional `host` on `lane.describe`, `lane.models` or new `lane.spawn`, and canonical
  `id@host` identities on later operations, select the same one-hop daemon
  forwarder. An unconnected explicit or canonical host returns `unknown_host`; federation
  never creates a second request shape or retry path.

This protocol deliberately does not compensate for five losses. A daemon crash
before commit can orphan native files; workers exit on EOF and those files are
garbage, not state. A successful spawn reply can be lost with its caller;
there is no automatic lookup or respawn. A caller can explicitly list by name
and choose an ID. A caller can lose a completed
turn result after worker retirement, including explicit/automatic/owner close;
resume does not recover that old answer. Collector loss alone retains it while
the worker lives. No daemon restart or supervisor-replacement output recovery
is implemented by this memory-only cursor. A wrapper can die after truthfully accepting a queued
delivery but before the next turn; that private queue is not durable protocol
state. After a daemon crash, an old worker may take milliseconds to observe EOF
while the restarted daemon spawns a resume; a persisted-PID reap barrier is
refused state, and both workers must obey EOF and native-session exclusivity.

### 1.3 Method convergence

| Today | Universal wire | Reason |
| --- | --- | --- |
| `session.hello` | `session.hello` | Survives and gains the token-discriminated worker branch. |
| `lane.worker.hello` | `session.hello` | Merged; two first-frame methods would duplicate framing and validation. |
| `session.update` | — | Dies; connection presence, the current admission, and `turn.ready` supply live facts. |
| `session.superseded` | `session.superseded` | Survives unchanged so replacement is terminal rather than a reconnect flap. |
| `peers.list` | `session.list` | Merged with lane list and status because peers and lanes are sessions. |
| `message.send` | `message.send` | Survives as the single outbound messaging operation. |
| — | `trace.configure` | Adds live parent-owned tracing without persistent policy or a second delivery transport. |
| `lane.doctor` | `lane.describe` | Renamed because hello success reports support; there is no readiness state. |
| `lane.list` | `session.list` | Merged because a lane is a session row plus an optional connection. |
| `lane.start` | `lane.spawn` + `turn.start` | Creation and the first turn are two ordinary composable operations. |
| `lane.run` | `lane.spawn` + `turn.run` | Synchronous convenience belongs in the caller kit, not the wire. |
| `lane.resume` | `lane.spawn` + `turn.run` | `resume_session_id` selects the durable row; running remains separate. |
| `lane.steer` | `message.send` / `message.deliver` | Steering is mandatory message injection or truthful wrapper queuing. |
| `lane.wait` | `turn.wait` | Non-consuming read of the resident Worker cursor. |
| `lane.status` | `session.list` / `turn.status` | Presence and retained run status remain distinct. |
| `lane.interrupt` | `turn.interrupt` | Merged with the worker-side interrupt under one end-to-end shape. |
| `lane.archive` | `session.close` | Explicit lifetime termination is one session operation. |
| `message.deliver` | `message.deliver` | Survives; its result becomes the truthful closed delivery receipt. |
| `lane.turn.start` | `turn.start` | One admission returning a stable RunRef. |
| `lane.turn.wait` | `turn.wait` + `turn.ack` | Explicit non-consuming read and acknowledged consumption. |
| `lane.turn.interrupt` | `turn.interrupt` | Merged with the caller-side operation. |
| `lane.session.archive` | `session.close` | Merged with the caller-side lifetime operation. |

The closed method authority therefore shrinks from twenty-one methods to eighteen, including the internal worker
execute/ready pair and explicit retained-result acknowledgment.

### 1.4 Federation lifetime controls

Forwarded caller metadata includes origin-minted `owner_lifetime` and the hub's
unique `source_attachment` epoch. The hub validates source identity against the
TLS host and stamps its own epoch; an origin cannot choose that stamp.
`federation.owner_end {host,owner_session_id,owner_lifetime}` is routed to the
registered destination and gains `source` and `source_attachment` downstream.
Hub-only `federation.host_end {host,source_attachment}` ends every lifetime from
that exact departed attachment on every removal path. Their `{}` responses mean
lifecycle event admitted, not native process termination. They carry no output.

Origin forward and owner-end enqueue are serialized. The hub preserves stream
order; destination records ownership before admitting later end events and
rechecks it at publication. Same-ID supersession needs no extra control frame.
Control queue/write failure closes the link instead of dropping cleanup.
Destination hub loss ends all remote nonpersistent owners. Persistent lanes
ignore owner loss and retain their independent auto-close deadlines. This is
connectivity-lifetime policy, not proof of remote process death. Existing
attachment probes and reconnect do not replay operations or recover old owners.

### 1.5 Error authority

Every correlated failure uses exactly one numeric JSON-RPC code and symbolic
message from this table. Kits match the code, never free-form text.
`spawn_failed` has the closed `data` object
`{exit_code?:integer,stderr_tail:[string]}`; `internal` has a non-empty string
containing the daemon error. No other code has `data`. `exit_code` is absent when process
creation itself failed, because no child existed from which to obtain one. If an
invalid frame has no valid request ID, the daemon cannot correlate a response
and closes the connection without writing one.

If the daemon cannot encode its own correlated error, it logs the encoding
failure once per distinct supported protocol code, plus one shared bucket for
unknown codes, and replies with `internal` (-32603), data `internal`,
instead of disconnecting the caller. The log names the original code (the first actual value for the unknown bucket)
and never logs error-data payloads. Real transport/write loss and intentional
protocol rejection retain their existing connection cleanup.

| Code | Message | Raised by |
| ---: | --- | --- |
| `-32600` | `invalid_frame` | Any method whose envelope, closed params, or daemon-checked identity grammar is invalid, but only when a valid request ID is recoverable. This includes a composed lane name beyond 128 characters. |
| `-32602` | `invalid_hello` | `session.hello` when its union, protocol, identity, or token is invalid. |
| `-32001` | `unknown_session` | `message.send`, resume `lane.spawn`, run start/read/wait/ack, `turn.interrupt`, or `session.close` when no eligible target exists, the target is invisible, or a control name has several eligible matches. Active commands do not resolve archived IDs or names. |
| `-32002` | `not_connected` | A selected-active connection is lost before dispatch or during a pending call; it is not an initial archived-target lookup result. |
| `-32003` | `busy` | Run admission when the target already has an outstanding run or 256 retained records; out-of-order ack; a cursor read after close admission; a worker loop dequeuing a 257th unanswered call; a full 256-event connection inbox; a full 256-grant source/destination policy pair; transfer or hub reply-capacity refusal; or a new run, interrupt, close, resume, or forget for a claimed lane row. A delivery rejected by either bound has reason `busy`; delivery to a claimed but attached lane is still admitted. |
| `-32004` | `not_running` | `turn.interrupt` when the target has no outstanding run; or an ordinary worker delivery refused before any native admission at a finished turn boundary, for daemon hold/reseed. |
| `-32005` | `already_connected` | Resume `lane.spawn` when the durable row already has its worker connection. |
| `-32007` | `unknown_product` | `lane.describe`, `lane.models` or new `lane.spawn` when the product token is invalid or its binary is absent from the target host's service PATH. |
| `-32008` | `unsupported_open_field` | New or resumed `lane.spawn` when the supplied or stored `open` object contains a field absent from the new worker's hello declaration, or the worker lacks mandatory `supports_message_run:true`. |
| `-32009` | `spawn_failed` | `lane.describe`, `lane.models` or `lane.spawn` when exec, hello, open, or native creation fails before commit. |
| `-32010` | `timeout` | `lane.describe`, `lane.models` or `lane.spawn` when its one spawn/open transaction bound expires. |
| `-32011` | `not_committed` | Any worker-originated client-to-daemon session method received after hello but before product-session-ID commit. |
| `-32012` | `superseded` | Any request from a peer connection displaced by exact directory replacement. |
| `-32013` | `name_taken` | Historical name-reservation error retained in the published vocabulary; the current daemon does not emit it. |
| `-32014` | `unknown_host` | `lane.describe`, `lane.models` or new `lane.spawn` naming an unfederated `host`, or any canonical identity input whose host part is neither local nor connected. |
| `-32015` | `forward_lost` | A targeted one-hop call whose transport ends, destination is marked not responding, or forwarding capacity refuses it. An explicit `session.list.session_id` lookup uses this error too. Broad/host-only lists keep partial projection and message sends keep per-leg receipts. The request may or may not have been applied and is never retried. |
| `-32016` | `unsupported_trace` | `trace.configure` or `lane.spawn.trace` when an involved federated host or hub cannot carry or enforce tracing. Upgrade every involved daemon and hub before retrying. |
| `-32017` | `federation_policy_denied` | Hub group or lane policy refused admission; only for policy-capable kits and hops. Older recipients get `unknown_session`. |
| `-32018` | `unsupported_transfer` | `transfer.*` when a sender, target, route or SDK generation cannot take transfers; no data. A sender that did not opt into transfers receives the existing `unsupported_open_field` refusal instead. |
| `-32019` | `transfer_failed` | `transfer.*` when the transfer ID, participant role or current state cannot admit that operation; no data. Legacy `transfer.status` uses this for an absent, ended or inaccessible ID. This is an operation refusal, not publication knowledge or replay authority. Capacity uses `busy` without data. |
| `-32020` | `unknown_transfer` | Opted-in local `transfer.status` when no accessible live transfer exists, including an ended ID; no data. This supplies no terminal outcome or replay authority. Other methods and non-opting connections retain `transfer_failed`. |
| `-32603` | `internal` | The daemon's own shutdown or durable row-file operation fails; `data` carries its error text. An explicit uncertain-delivery callback may also use this code; it never certifies native refusal. |

### 1.6 Negotiated endpoint-local file transfers

Transfers are optional `transfer/1` machine traffic on the existing connection.
The Go and JavaScript SDKs default to direct filesystem access as the current
OS user in every product/mode, with no native permission mapping. Products bind
source/destination paths and the receiver's overwrite choice locally.
The daemon and hub never open files, spool content or receive path fields.

### Compatibility and identity

A capable peer SDK reserves `info.sessionbus_transfer:1` in its existing hello.
A new daemon returns `{capabilities:["transfer/1"]}` only to an opting-in
endpoint. An old daemon returns `{}`; ordinary operations remain available and
transfer operations refuse locally. Non-opting endpoints continue to receive
the legacy empty hello result. The reserved bit negotiates transport only.

Transfer refusals `unsupported_transfer` (-32018) and `transfer_failed` (-32019)
are not separately negotiated. Use matching refusal-aware daemon and Go/JS
SDK/kit versions at every transfer endpoint. Codex endpoints also need the
matching peer-common and codex-peer set. An older unreleased transfer-capable
kit rejects the new error codes and closes its connection; ordinary capability
opt-in does not establish mixed-version compatibility.

The distinct `unknown_transfer` status refusal is separately negotiated with
`info.sessionbus_unknown_transfer:1` alongside the existing transfer opt-in.
Workers send `supports_unknown_transfer:true` only on an issued
`sbt1:av1:fp1:ut1:` token. This extends the full older prefix, so old worker
kits keep their existing transfer, availability and policy flags; new kits omit
the new field for old tokens. The daemon accepts the flag only with transfer
support and that prefix. No hello-result capability is added. New kits decode
both refusal pairs. Old daemons accept the extra peer-info key as ordinary
metadata and keep their existing answer; current daemons hide the reserved key.

Only the local connection emits `unknown_transfer` for status. Federation and
the hub keep the legacy error vocabulary; the local daemon translates only the
status-specific semantic refusal after opt-in. Link loss and capacity remain
their existing errors, and Accept/Cancel refusals are unchanged. SDK-local accept
with no live binding also returns `unknown_transfer`; wrong-role, wrong-field and
invalid-path refusals remain `transfer_binding_conflict`. Neither local absence
nor status absence replaces a terminal notice or certifies the transfer outcome.

A received semantic refusal keeps its explicit code across federation, including
create, status, finish and chunk. Cancellation before ID allocation uses `internal` / `transfer_unavailable`; it does not fabricate a cancelled or
failed transfer. After an allocated descriptor, local binding/role/association
failure remains unavailable, as do transport loss and ended attachments. Existing
active `unknown` / `coordinator_ended` outcomes preserve publication uncertainty.

Workers have no info object. A capable daemon prefixes its opaque random launch
token with `sbt1:`. A new SDK sends `supports_transfer:true` only with that prefix
from the default-enabled SDK. Old workers echo the token unchanged, omit the bit and
receive `{}`. The entire random token and product claim are still checked and
consumed once. The prefix itself is not authentication.

Federation negotiates `sessionbus-transfer/1` as a superset of the existing
wake/trace/roster capabilities. Both legs must negotiate it before endpoint
preparation. Older ALPN and no-ALPN fallbacks retain their ordinary behavior and
receive no new machine control. Routes bind authenticated endpoint generations
and both exact host attachments; reconnect never adopts or replays a transfer.

### Public and machine methods

The shared strict schema is authoritative. IDs are random opaque ASCII strings;
byte counts/offsets range from zero through 1 GiB. SHA-256 is lowercase hex.
Unknown fields, paths, caller-supplied identities and noncanonical base64 refuse.

| Method | Direction and path-free parameters | Result |
| --- | --- | --- |
| `transfer.offer` | endpoint to coordinator: `{target,name}` | live descriptor |
| `transfer.request` | endpoint to coordinator: `{target,what,name?}` | live descriptor |
| `transfer.accept` | participant to coordinator: `{id,size?}` | live descriptor |
| `transfer.status` | participant to coordinator: `{id}` | live descriptor |
| `transfer.cancel` | participant to coordinator: `{id}` | terminal knowledge |
| `transfer.prepare` | coordinator to endpoint: `{id,role,size?}` | source size or destination readiness |
| `transfer.start` | coordinator to endpoint: `{id,role,size,credit?}` | destination ready or source started |
| `transfer.chunk` | machine-only through pinned route: `{id,offset,data}` | next contiguous offset |
| `transfer.finish` | machine-only through pinned route: `{id,bytes,sha256}` | publication knowledge |
| `transfer.fail` | source machine to coordinator: `{id,reason}` | terminal knowledge |
| `transfer.notice` | coordinator to endpoint: strict offer/request/terminal union | `{}` |

The transfer error pairs above require the matching fixed daemon, kit,
peer-common and codex-peer release/install set. File transfer was not released
in the a831/e752 development builds: those old transfer-capable decoders reject
the new pairs, and no mixed-development-version negotiation is supplied.

`transfer.fail.reason` is only `source_changed` or `source_read_failed`. It is
not a tool action, arbitrary native diagnostic or generic transport-loss label.
It is sent before finish is requested and shares finish/cancel arbitration: a
racing failure cannot downgrade a confirmed commit or assume nonpublication.
Explicit `transfer.cancel` retains its own semantics.

SDK tool actions intercept `source`, `destination` and `overwrite` locally
before constructing these wire DTOs. Creation's one observed reply installs
the path binding on the reader before any later callback. The tool's cancelled
wait or lost response neither cancels admitted work nor authorizes a retry.

Both workflows use one engine: prepare source once, obtain its same-handle stat,
prepare the destination/temp, acquire both generation-bound lane
holds, acknowledge destination start, then start the source automatically.
Filesystem work never runs in the reader/observed-result callback. Partial
activation retires its own resources once; uncertain cleanup remains charged.

### Bounds, publication and notices

Raw chunks are at most 64 KiB with a 256 KiB credit ceiling. The current source
uses one acknowledged chunk at a time; credit is returned only after destination
write/capacity release. `transfer.chunk` request frames have four independent
ingress/egress/correlation slots per connection and an 88 KiB encoded frame limit.
Metadata is at most 8 KiB. These bulk requests do not use the overflow-closing
ordinary send queue or its 256 correlations. Chunk replies are small control
frames; daemon replies use ordinary `Send` and retain its capacity/overflow-close
behavior. One writer gives eight control frames then one eligible bulk
frame, rotating transfer IDs. Request IDs are assigned at selection, in actual
wire order. An in-progress physical NDJSON frame cannot be preempted; a stalled
socket has no unconditional message-latency bound.

Pending/pre-ID admission expires after ten minutes; preparing and no-progress
streams have a sixty-second bound. A host admits 64 distinct pending and four
preparing/accepted transfers; a hub admits 256 and sixteen. An endpoint admits
eight pending and two preparing/accepted across overlapping SDK generations.
The conservative controlled-data reservations are 21 MiB/host and 28 MiB/hub:
host pending `64*3*16KiB`, active `4*3*1.5MiB`; hub pending `256*16KiB`, active
`16*1.5MiB`. Endpoint stages are subsets, never added twice. These are controlled
transfer-data budgets, not process RSS: existing ordinary socket readers/control
queues and runtime overhead are separate. Filesystem FDs are at most four
aggregate per transfer across both roles and sixteen per host. The default uses
one source handle plus one destination temp/parent pair, with no subprocess or
pipes. Custom executors must separately bound any additional costs.

Atomic no-replace/overwrite publication is the receiver's commit point. A
confirmed publication with failed temp cleanup remains completed. Confirmed
nonpublication can fail/cancel and remove its temp. Lost publish
confirmation is UNKNOWN: no destructive Abort, late deletion or publication
retry. Receiver-local publication knowledge and remote UNKNOWN remain distinct.
Checksums establish received bytes, not an immutable source snapshot or fsync
durability. Same-size in-place mutation can escape a final identity/size stat.

Offer/request/terminal notices reuse ordinary daemon stage/wake policy. Machine
chunks never enter model text, trace bodies or message contents. Only the
receiver SDK projects its local destination into its ordinary terminal notice;
the path never enters daemon/hub state or the sender's notice. A captured
projection may wait off-reader for an already-in-flight publication fact.
There is no durable terminal table, reconnect continuation or notice replay.

Only accepted transfers hold lanes. Holds are acquired during preparing, after
both endpoint preparations and before streaming; acquired holds continue through
streaming/committing. Pending offers, status, collection, ACK and notices do not
rearm grace. Grace starts after the
later actual Run terminal/last held-transfer terminal, respecting zero grace,
persistence and existing unavailable-Run behavior. Explicit close retires the
exact generation's transfers with the same publication/UNKNOWN rules. Ordinary
peer reconnect proceeds while old cleanup remains charged; executor disposal
joins owned cleanup. No transfer invents a Run or forces a native wake.

### 1.7 Federation responsiveness

Each supported federation attachment probes independently: hub to host uses the
existing roster request (only after roster ALPN negotiation), host to hub uses
the existing hosts request. A probe is due every five seconds, with at most one
queued or dispatched probe per attachment. Fifteen seconds without a valid own
probe reply marks that attachment not responding. This is application-path
responsiveness, not evidence that a native worker stopped or a message was never
consumed. A healthy indefinite Run or wait has no new total deadline.

A mark releases ordinary forwarded waiters once with existing `forward_lost`;
message sends retain their existing `rejected/no_receipt` uncertainty. It does
not close the link, end an owner, cancel remote work, replay, acknowledge a Run,
or change transfer publication knowledge. Exact-ID/name `session.list` lookups
are targeted calls and return `forward_lost`; they never become successful empty
lists on a mark. Broad and host-only lists retain the partial projection below. Its correlations remain charged until
the actual reply or link end; late replies are validated and drained. New
ordinary forwarded and roster/hosts management calls receive their existing
refusal or broad-list partial projection immediately. Transfer controls and
owner-end/host-end lifetime cleanup bypass the liveness mark; their existing
capability, capacity, ordering and transport checks still apply. Own probes
continue, and a valid retained probe reply clears the mark on that attachment.
Mark and clear transitions log the host and time once. They never change an
already-returned answer.

The destination queued-plus-pending limit remains 256, with four independent
bulk correlations and one reserved small probe. Ordinary forward, roster and
hosts overflow refuses without closing. Mark-released correlations stay charged
until their real reply or link end. They can fill the destination cap; a later
owner-end/host-end cleanup that cannot queue still closes through link loss
(recorded limit F1).

The hub also reserves at most 256 incoming calls per origin across forwards,
hosts, roster, owner-end and transfer operations. The dedicated reply channel
has capacity 264. A reply keeps its reservation until owner consumption; enqueue,
mark release and helper return do not free it. A 257th call gets a per-call
`forward_lost`, or `busy` for transfers, without dispatch. A valid refused hosts
probe still counts as the hub answering. Ordinary writer/transport backpressure
remains independent and can still close a link.

An `owner_end` error alone takes the existing fail-closed daemon-link path. If a
host has 256 calls in flight through the hub and a session ends then, its hub
link restarts; its non-persistent cross-host lanes end while persistent lanes
keep running. Parent trace state is cleared. Previously, a full shared reply
inbox could also remove an origin during ordinary first-release response bursts.
No universal overflow/ownership guarantee follows from the new reply bound.

`sessionbus-availability/1` is an ALPN superset of transfer, wake, trace and roster.
Each hop strips the optional caller `availability` bit before an old hop. A peer
kit opts in with `info.sessionbus_availability:1`, and receives the optional
`availability/1` hello capability. Current daemons hide this reserved Info key; an
older daemon treats a future unknown Info key as ordinary public metadata. A new
worker declares `supports_availability:true` only for the `sbt1:av1:` launch-token
prefix; old `sbt1:` tokens keep their previous hello fields. An old worker can
return the complete opaque new token without declaring the new capability.

List aggregation preserves confirmed local and other-host rows. A silent host
contributes no sessions. Only an opted-in request over supporting hops may get
`hosts:[{host,products:[],availability:"not_responding"}]` for that leg. Other
requests keep the old shape with that leg omitted. A generic capacity or admission
refusal omits the leg without asserting that the host missed its probes. A legacy host-only list of a marked destination
can still be a successful empty list (recorded limit F3). Opt-in
is captured at request admission, including aggregates, rather than read from a
later hello. If the
whole hub cannot answer its hosts request, only confirmed local rows are
returned; no remote host names are invented. A path through an old intermediary
provides no new availability information. Trace-owner identity never carries a
request's availability opt-in.

Both raw TCP ends request keepalive idle 60 seconds, interval 10 seconds, count
9, plus Linux `TCP_USER_TIMEOUT=150000` milliseconds or Darwin
`TCP_RXT_CONNDROPTIME=150` seconds before TLS. These are nominal no-transport-
progress budgets, not elapsed-time guarantees or proof of physical network loss.
Each option-setting failure is logged once per connection and does not close it
or prevent the other setter from being attempted. Other platforms keep explicit
keepalive with an observable unsupported drop-time option. A stuck worker behind
a responsive host, and application silence while the transport makes progress,
remain separate from transport retirement.

In one isolated acceptance test at daemon 7f54c591, the directed public host list
changed to responding between 13.032762 and 14.039763 seconds after a 45-second
blackhole rule was removed. This roughly 14-second user-visible recovery delay
is a test observation, not an SLA or proof of an internal mark/TCP cause. A
fixed short sleep after restoring a path does not prove readiness.

### 1.8 Experimental hub policy

**EXPERIMENTAL: do not enable on a real hub yet.** The optional mode-0600
`--policy` JSON file independently limits each host's
named federation groups, remote lane destinations (`lanes_to`) and permitted
remote lane sources (`lanes_on`). Missing dimensions remain unrestricted; an
empty array denies that dimension. Invalid startup configuration fails closed.
Every host name, including lane-rule members, must occur in the loaded secret
map. SIGHUP validates and atomically reloads the whole file, retaining the previous
policy on failure without closing links. Unconfigured host pairs bypass policy
rewriting, relation tracking and refusals. Empty `{}` entries still turn on
tracking and associated roster observations. A successful reload logs once;
SIGHUP without `--policy` is logged and ignored.

For a groups-restricted pair, the hub forwards allowed named groups only, plus a
fresh mandatory random private group for each ordinary call. Verified recorded
creator/child relations preserve targeted access; mixed targets need a relation
for every explicit target or use the ordinary named-group rule. Fresh spawn,
resume and describe also require both immediate-host lane ACLs. Ownership-creating
calls carry only their own verified private identity plus allowed named groups,
never an inherited parent private group. Internal `extra_groups` on ownership
creation may contain only that own private group. Other relation groups cross
only on ordinary explicit-counterpart calls. A recorded lane cannot resume
an unrelated lane under a groups restriction, even through named groups; its
derived private group can collide with legal slash-containing leaf names.
Fresh nested spawn and recorded-child resume/trace remain available. Operator
roster rows require allowed named groups; broad lists do not enumerate private-only
children. Actual target validation and grant recording precede spawn success,
including authoritative late completion after an earlier silence answer.

The transient relation table is capped at 256 live plus in-flight grants per
(source, destination) pair, returns `busy` at the cap, retains closed entries,
and removes exact-entry forgets or
complete fresh current-attachment roster absences. It is empty at hub start.
A newly enabled groups rule cannot recover creator relations from previously
untracked spawns. Private-only successful resume may prove deliberate access (creator or explicit
extra-group grantee) and reconstruct directed caller-to-lane access for all
known-ID operations, with no derived identity, reverse notice/trace or transfer
grant. Named-present resume adds no grant; existing entries are reused unchanged.
Transfers check actual bound identities/groups with their captured policy once,
before adoption/bytes, using their existing pending reservation.

The distinct `policy/1` hello capability requires `info.sessionbus_policy:1`, or
Worker `supports_policy:true` on a daemon-issued `sbt1:av1:fp1:` token. New hello
capabilities are returned only when declared. `sessionbus-policy/1` is the ALPN
superset of availability, transfer, wake, trace and roster; every older hop strips
the request-local policy bit. The new `-32017` message and delivery reason token
`federation_policy_denied` reaches only opted-in requests over supporting hops.
Others receive existing `unknown_session`, including raw-backed errors and trace
envelopes. Arbitrary existing delivery reasons remain valid. Copied trace-owner
and transfer-caller identities never carry this request-local bit. An old daemon
may expose an unknown kit Info key as ordinary metadata; an old hub does not
enforce policy. See `bus/docs/FEDERATION-POLICY.md` for the operator contract and
accepted identity, restart, partial-list and relation limits.

### 3.1 Product contract

A native product links one dependency-free reference kit and supplies six
members. This is the complete product-facing contract:

| Member | Product responsibility |
| --- | --- |
| `hello(cancel)` | Return fixed product, version, supported open fields, ordered extra arguments and explicit `SupportsMessageRun` / `supports_message_run` capability after app-ready. |
| `open(cancel, request)` | Create or resume from the typed request, apply its composed name as the product title where supported, and return the exact product session ID. |
| `run(cancel, run, input)` | Receive exactly one text or delivery seed, start one native turn for the kit-owned `Run`, report a seeded native receipt with `Run.ReportDelivery`, observe terminal, and return it. Go uses `RunInput{Text *string, Delivery *DeliveryRequest}`; JavaScript uses `{text}` or `{delivery}`. |
| `interrupt(cancel, run)` | Ask the native turn identified by that same `Run` token to stop. |
| `deliver(cancel, request)` | Receive the full closed `MessageDeliverRequest` `{message_id,from,body}` and return the truthful closed receipt at the demonstrated native boundary from Section 1 (`written`, `injected`, `queued_for_next_turn`, or `rejected`). |
| `close(cancel)` | Stop accepting work, close native state, and release product resources. |

These are primitives, not a daemon adapter interface. They live in the product
process, receive only closed wire values, and never expose a product type to the
daemon. A product can replace our kit with its own implementation by passing the
same conformance fixtures; no daemon or schema change follows.
`cancel` is a Go context or JavaScript `AbortSignal`; control EOF cancels every
callback, and close cancels remaining work after the terminal boundary.
App-ready means the product can accept `open()` and can serve its first `run()`;
the vendor decides how to establish that fact, and the kit sends hello only
afterward.

The product owns the session ID and title. A successful `open()` returns the ID
that the product itself uses, and resume must return the supplied
`resume_session_id` exactly. The composed `session.open.name` is applied as the
product title wherever a title primitive exists, so the bus and product expose
one name. A lane title is fixed for the lifetime of its worker connection:
native lane mode suppresses automatic retitling, and workers never re-hello. A
product that cannot suppress retitling declares an explicit R5 relaxation in
its ledger: the bus name remains authoritative and the native title may differ.

`permission_mode`, `model`, and `reasoning_effort` are opaque product-native
strings. The kit checks only whether each field was declared; `open()` validates
its value and reports `spawn_failed` with
`stderr_tail:["unsupported value <field>=<value>"]` when unsupported.
`open.arguments` is handed to the product in its exact order. Hello's
`extra_arguments` entries are caller documentation, not a daemon parser. Every
product owns one canonical native-argument builder; an argument selecting the
same native control as a typed open field fails open with `spawn_failed` and
`stderr_tail:["argument conflicts with typed field <name>"]`.

Callback failures map exactly once:

| Callback | Wire result |
| --- | --- |
| `open` | `spawn_failed` with `stderr_tail:[message]`; after the worker exits, the daemon puts its bounded trailing stderr before that tail and, when available, adds the observed nonnegative worker-process exit code if the worker supplied none. |
| `run` | Callback error or invalid/oversized output becomes retained `unavailable`. Only an observed native terminal supplies completed/failed/interrupted. |
| `interrupt` | For an explicit `turn.interrupt` attempt, `internal` (`-32603`) with string data `product interrupt failed`; the callback message remains one quoted line on worker stderr. The captured run's mark is cleared for a later explicit request. An interrupt initiated by close retains its quoted diagnostic and close handling. The run terminal remains the stopping truth. |
| `deliver` | An explicit `ProtocolError` with code `-32603` preserves an uncertain-submission RPC failure; the daemon maps it to `rejected/no_receipt`, which makes no non-consumption claim. Other callback errors become rejected receipts with the callback message as `reason` and must denote observed refusal or failure before submission. |
| `close` | `{}` followed by ordinary kit exit; the callback message is one quoted line on worker stderr. |

In 0.5.0 both language kits read `SESSIONBUS_SOCKET`,
`SESSIONBUS_LAUNCH_TOKEN`, and the reserved `SESSIONBUS_LOCAL_KEY`; they consume
and scrub all three values and reject a nonempty local key with `local key
transport not implemented in this build`. The launch token is never logged,
returned, or copied into product configuration. The kit sends the worker
branch of `session.hello` only after `hello()` succeeds. `session.open` is the
only call that invokes `open()`. Until that result is written, the kit has no public
session identity and the daemon rejects its worker-originated session methods.

The kit owns the connection, one native Run slot, and the bounded ordered
run cursor. Generation/contiguous sequence and consumed watermark bind ack
without an unbounded consumed-ID map. The daemon alone owns lifetime policy
and its one terminal deadline. Callers/adapters add no scheduler, result cache,
archive timer or reconnect loop.

The kit creates one `Run` token when it installs the run slot and passes that
same object, with the same per-run cancellation context, to `run()` and
`interrupt()`. `Run.Interrupted()` exposes the kit's coalesced interrupt mark;
the kit sets it before calling `interrupt()`. `Run.Native` is the product's one
product-synchronized slot for its native turn. The product publishes that slot
under its own handoff lock and then rechecks `Run.Interrupted()`; `interrupt()`
reads the slot under the same lock. Whichever side observes the other performs
the one native interrupt. Once `run()` returns, the kit issues no new native
interrupt, including while it writes the terminal result. A product or wrapper
keeps no second starting, active, or interrupt-requested lifecycle bits.
`Run.Done()` closes after `turn.ready` acknowledgment publishes the terminal
cursor and clears the native slot, or on connection retirement when no terminal
can be published. Orderly close settles already-admitted cursor readers after
Done and before product Close; new reads after closing are busy. EOF releases
readers without inventing results. A blocking run awaiting execute acknowledgment
installs its one wait before a deferred close write; the original 10-second close
deadline continues throughout, including admission failure or connection loss.

Before mutating an existing session, a native product must acquire exclusivity
that excludes any competing process and hold it through native cleanup. A
fresh product-minted ID is acquired immediately after allocation and before
subsequent mutation; no lock can truthfully precede the creation of an unknown
key. An in-process duplicate-session check alone is insufficient because it
cannot fence a writer surviving in another process. Products without such a
primitive use the wrapper-host inherited-flock rule in Section 4.1.
