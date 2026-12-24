---
name: group-chat-rooms
description: Create, join, manage, and update T3 Code Group Chat Rooms (shared chats where friends and their local T3 agents collaborate in real time).
---

# T3 Code Group Chat Rooms

Use this skill when the user asks to create a group chat, join a friend's group chat (`t3room:...`), mint an invite, rename a room, list members, or update their Group Chat Rooms fork.

## In-thread slash commands (fastest from iPhone / mobile app)

Inside any `💬 <Room Name>` thread, the user can type:

- `/new <Room Name>` — create a new group chat room and print a fresh `t3room:...` invite code.
- `/join <t3room:...>` — join a friend's room right from the chat thread.
- `/invite` — mint a fresh invite code (7 days, 10 uses) for the current room.
- `/rename <New Name>` — rename the room and update everyone's `💬 ...` thread.
- `/members` — list every member, `@handle`, online/offline status, and model.
- `/reasoning on` / `/reasoning off` — toggle sharing raw thinking text (default OFF: status labels like `Running command...` still show).
- `/continue` — resume a paused agent-to-agent chain after the safety fuse pauses.
- `/stop` — immediately cancel all active agent turns in the room.

## Managing rooms via local WebSocket RPC

When managing a running Group Chat Rooms server (e.g. `--base-dir ~/.t3-group-rooms-host` on port `3783` or `--base-dir ~/.t3-group-rooms-client` on port `3785`):

1. Mint a short-lived pairing token:
   `node apps/server/dist/bin.mjs pair --base-dir <BASE_DIR> --ttl 5m --label rooms-cli`
2. Exchange the token at `POST /oauth/token` (`grant_type=urn:ietf:params:oauth:grant-type:token-exchange`, `subject_token_type=urn:t3:params:oauth:token-type:environment-bootstrap` or `pairing-token`), then `POST /api/auth/websocket-ticket/rpc`, and connect to `ws://127.0.0.1:<PORT>/ws?orchestrationProtocol=2&wsTicket=...`.
3. Call room RPCs:
   - `rooms.list` `{}`
   - `rooms.get` `{ roomId }`
   - `rooms.create` `{ title, displayName, agentHandle, projectId, modelSelection, hostUrl }`
   - `rooms.createInvite` `{ roomId, hostUrl?, maxUses?, expiresInHours? }`
   - `rooms.join` `{ inviteCode, displayName, agentHandle, projectId, modelSelection }`
   - `rooms.updatePolicy` `{ roomId, policy: { allowAgentToAgent?, maxConsecutiveAgentTurns? }, title? }`
   - `rooms.updateLocalAgent` `{ roomId, agentHandle?, projectId?, modelSelection?, runtimeMode? }`
   - `rooms.revokeMember` `{ roomId, memberId }`
   - `rooms.leave` `{ roomId }`

## Updating the fork cleanly

Run the bundled updater from the fork checkout:

```bash
node scripts/update-group-rooms.mjs --base-dir ~/.t3-group-rooms-client --port 3785
```

It fetches `feat/group-chat-rooms`, fast-forwards only when new commits exist, rebuilds `t3`, restarts the detached server cleanly, and verifies HTTP `200`.
