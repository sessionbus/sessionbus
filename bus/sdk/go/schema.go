// SPDX-License-Identifier: MIT

package sessionkit

import (
	"github.com/antst/sessionbus/bus/sdk/go/protocol"
)

type (
	LanePolicy  = protocol.LanePolicy
	RunRef      = protocol.RunRef
	ReadRequest = protocol.ReadRequest
	RunStatus   = protocol.RunStatus

	ExtraArgument       = protocol.ExtraArgument
	HelloDescription    = protocol.HelloDescription
	OpenOptions         = protocol.OpenOptions
	OpenRequest         = protocol.OpenRequest
	OpenResult          = protocol.OpenResult
	TurnResult          = protocol.TurnResult
	DeliverySource      = protocol.DeliverySource
	DeliveryRequest     = protocol.DeliveryRequest
	DeliveryReceipt     = protocol.DeliveryReceipt
	SessionSummary      = protocol.SessionSummary
	HostProducts        = protocol.HostProducts
	ProtocolError       = protocol.RPCError
	Identity            = protocol.PeerHello
	PeerIdentity        = Identity
	SessionListRequest  = protocol.SessionListRequest
	SessionListResult   = protocol.SessionListResult
	SessionSelfInfo     = protocol.SessionSelfInfo
	MessageSendRequest  = protocol.MessageSendRequest
	MessageSendResult   = protocol.MessageSendResult
	LaneDescribeRequest = protocol.LaneDescribeRequest
	LaneDescribeResult  = protocol.LaneDescribeResult
	LaneModelsRequest   = protocol.LaneModelsRequest
	LaneModelsResult    = protocol.LaneModelsResult
	LaneSpawnRequest    = protocol.LaneSpawnRequest
	LaneSpawnResult     = protocol.LaneSpawnResult
	TurnRunRequest      = protocol.TurnRunRequest
	SessionTarget       = protocol.SessionTarget
	SessionCloseRequest = protocol.SessionCloseRequest
)

type TraceConfigureRequest = protocol.TraceConfigureRequest
type TraceConfigureResult = protocol.TraceConfigureResult

// SessionSchema returns a private copy of the universal wire schema.
func SessionSchema() []byte { return append([]byte(nil), protocol.SessionSchema...) }
