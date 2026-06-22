// Copyright 2026 The A2A Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package a2anats provides internal constants and subject-building utilities
// for the A2A over NATS transport layer.
package a2anats

const (
	// NATSTransportProtocol is the A2A transport protocol identifier for NATS.
	NATSTransportProtocol = "nats"

	// DefaultStreamName is the default JetStream stream name for A2A_REGISTRY.
	DefaultStreamName = "A2A_REGISTRY"

	// DefaultStreamMaxAge is the default MaxAge for heartbeat messages.
	DefaultStreamMaxAge = 90 // seconds

	// DefaultHeartbeatInterval is the default interval for publishing heartbeats.
	DefaultHeartbeatInterval = 25 // seconds

	// DefaultFetchInterval is the default interval for Client Fetch operations.
	DefaultFetchInterval = 30 // seconds

	// DefaultRequestTimeout is the default timeout for NATS Request/Reply.
	DefaultRequestTimeout = 30 // seconds
)

// NATS Header constants for Envelope transport metadata.
const (
	HeaderMsgID         = "Nats-Msg-Id"
	HeaderContentType   = "Nats-Content-Type"
	HeaderTaskID        = "Nats-Task-Id"
	HeaderCorrelationID = "Nats-Correlation-Id"
	HeaderError         = "Nats-Error"
	HeaderTaskInstance  = "X-Task-Instance"
	HeaderOperation   = "Nats-Operation"
	HeaderStreamDone  = "Nats-Stream-Done"
)

// Default content types.
const (
	ContentTypeA2AJSON     = "application/a2a+json"
	ContentTypeJSON        = "application/json"
	ContentTypeA2AProtobuf = "application/a2a+protobuf"
)
