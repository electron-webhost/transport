# Changelog

## Unreleased

- Require Node 24 or newer.
- Cancel a response whose body was dropped unfinished once it is garbage-collected. It used to keep its request slot, up to a window of unread bytes and the server's work until the port closed. Read or cancel every body to free them at once.

## 0.1.2

- Keep the server's `request.signal` aborting after garbage collection while a response is streaming.
- Reject a request whose body was already used, and fail a response whose body was, instead of sending an empty body.
- Fail a body stream that yields anything but `Uint8Array` chunks instead of dropping them, and cancel the source when sending fails.
- Pause `idleTimeoutMs` while received chunks are unread, so a slow reader does not time out a healthy response. It therefore no longer ends a response left with unread chunks: read or cancel every body.
- Add `fromEventTargetPort` for DOM ports.

## 0.1.1

- Published from GitHub Actions through npm trusted publishing, with provenance attestations.

## 0.1.0

- ESM Fetch client and server for message ports, with Node and Electron adapters.
- Multiplexed request and response bodies with per-body byte credit, cancellation, timeouts and connection budgets.
