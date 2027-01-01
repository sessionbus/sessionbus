# Sessionbus Go SDK

## Lane model discovery

A connected caller can query the installed lane product before spawning.

```go
catalog, err := caller.Models(ctx, sessionkit.LaneModelsRequest{
    Product: "codex-peer",
    Host:    "workstation",
})
```

When `catalog.State == "available"`, choose an ID from `catalog.Models` and
pass it unchanged as `OpenOptions.Model` on the same host. Omitting `Host`
uses the caller's local daemon. Tool adapters can use the equivalent
`Caller.Action(ctx, "models", arguments)` operation.

Raw owners using `Transfers.HelloObserved` negotiate model discovery on their
own connection before publishing it. Without the capability, a model query
returns `ErrModelDiscoveryUnsupported` and other calls remain available.

Implement the optional `WorkerModels` interface to supply the native
catalog. Return an empty slice or nil with no error for an available empty
catalog. Use `ErrModelDiscoveryUnsupported` when the native build has no
catalog. Other errors produce the unavailable state without exposing native
diagnostics. Honor the supplied context and reap any native child before
returning. Catalog discovery runs without opening a native lane.
[Protocol reference](https://github.com/sessionbus/sessionbus/blob/main/bus/docs/PROTOCOL.md#lanemodels)
