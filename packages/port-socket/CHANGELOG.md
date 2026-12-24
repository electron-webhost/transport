# Changelog

## Unreleased

- Require Node 24 or newer.

## 0.1.2

- Close the socket when Node 22's WebSocket fails to connect; it never emits `close`.
- Report the underlying connection error in `onClose` when the WebSocket provides one.
- Deliver frames that arrived while the event loop was blocked before applying `idleTimeoutMs`.
- Relay a WebSocket close without a code (1005) as a normal close.

## 0.1.1

- Published from GitHub Actions through npm trusted publishing, with provenance attestations.

## 0.1.0

- ESM message port and WebSocket adapters with drain notification and an ordered, bidirectional relay.
- Message port ACK batching and end-to-end WebSocket credit with the negotiated `port-socket.credit.v1` subprotocol.
