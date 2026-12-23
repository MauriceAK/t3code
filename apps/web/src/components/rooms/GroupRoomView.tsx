import {
  activeMentionQuery,
  applyMentionSelection,
  buildMentionCandidates,
  filterMentionCandidates,
  normalizeGroupRoomDraftForSend,
  splitLiveMentions,
} from "@t3tools/client-runtime/state/groupRooms";
import {
  tokenizeGroupRoomMessage,
  type EnvironmentId,
  type GroupRoomId,
  type GroupRoomMessage,
} from "@t3tools/contracts";
import { useNavigate } from "@tanstack/react-router";
import { AsyncResult } from "effect/reactivity";
import * as Cause from "effect/Cause";
import { useGT } from "gt-react";
import {
  BotIcon,
  CheckIcon,
  CopyIcon,
  ExternalLinkIcon,
  PlayIcon,
  SendIcon,
  Settings2Icon,
  SquareIcon,
  UserIcon,
  UsersIcon,
} from "lucide-react";
import { type KeyboardEvent, useEffect, useRef, useState } from "react";

import { groupRoomsEnvironment, useGroupRoomDetail } from "../../state/groupRooms";
import { useAtomCommand } from "../../state/use-atom-command";
import { cn, randomUUID } from "~/lib/utils";
import { Badge } from "../ui/badge";
import { Button } from "../ui/button";
import { Input } from "../ui/input";
import { SidebarInset } from "../ui/sidebar";
import { Textarea } from "../ui/textarea";
import { GroupRoomSettingsDialog } from "./GroupRoomDialogs";

interface FailedDraftEntry {
  readonly id: string;
  readonly clientMessageId: string;
  readonly text: string;
  readonly error: string;
}

function renderLiveTextSegment(segmentKey: string, text: string) {
  const parts = splitLiveMentions(text);
  let partOffset = 0;
  return parts.map((part) => {
    const partKey = `${segmentKey}:${partOffset}`;
    partOffset += part.text.length;
    if (part.isMention) {
      return (
        <span
          key={partKey}
          className="rounded bg-primary/12 px-1 py-0.5 font-mono text-sm font-medium text-primary"
        >
          {part.text}
        </span>
      );
    }
    return <span key={partKey}>{part.text}</span>;
  });
}

function renderMessageText(text: string) {
  const segments = tokenizeGroupRoomMessage(text);
  let offset = 0;
  return segments.map((segment) => {
    const segKey = `${offset}:${segment.kind}`;
    offset += segment.text.length;
    if (segment.kind === "code_block") {
      return (
        <span
          key={segKey}
          className="my-1 block whitespace-pre-wrap rounded bg-muted px-2 py-1 font-mono text-sm text-muted-foreground"
        >
          {segment.text}
        </span>
      );
    }
    if (segment.kind === "blockquote") {
      return (
        <span
          key={segKey}
          className="my-0.5 block whitespace-pre-wrap border-l-2 border-border pl-2.5 text-muted-foreground"
        >
          {segment.text}
        </span>
      );
    }
    if (segment.kind === "code_span") {
      return (
        <code
          key={segKey}
          className="whitespace-pre-wrap rounded bg-muted px-1 py-0.5 font-mono text-sm"
        >
          {segment.text}
        </code>
      );
    }
    return (
      <span key={segKey} className="whitespace-pre-wrap">
        {renderLiveTextSegment(segKey, segment.text)}
      </span>
    );
  });
}

function MessageRow(props: {
  readonly message: GroupRoomMessage;
  readonly isLocalHuman: boolean;
  readonly isLocalAgent: boolean;
}) {
  const { message } = props;
  if (message.senderType === "system") {
    return (
      <div className="flex justify-center py-1">
        <div className="rounded-full bg-muted/60 px-3 py-1 text-xs text-muted-foreground">
          {message.text}
        </div>
      </div>
    );
  }

  const isAgent = message.senderType === "agent";
  return (
    <div
      className={cn(
        "flex flex-col gap-1 rounded-xl border px-3.5 py-2.5",
        isAgent
          ? props.isLocalAgent
            ? "border-primary/25 bg-primary/5"
            : "border-border bg-card"
          : props.isLocalHuman
            ? "border-border/70 bg-muted/40"
            : "border-border bg-background",
      )}
    >
      <div className="flex items-center gap-2 text-xs">
        <span className="inline-flex items-center gap-1.5 font-medium text-foreground">
          {isAgent ? (
            <BotIcon className="size-3.5 text-primary" />
          ) : (
            <UserIcon className="size-3.5 text-muted-foreground" />
          )}
          <span>{message.senderName}</span>
        </span>
        {message.senderHandle ? (
          <Badge size="sm" variant={props.isLocalAgent ? "info" : "secondary"}>
            @{message.senderHandle}
          </Badge>
        ) : null}
        {isAgent && message.hopCount > 0 ? (
          <span className="text-2xs text-muted-foreground">hop {message.hopCount}</span>
        ) : null}
        <span className="ml-auto text-2xs text-muted-foreground">
          {new Date(message.createdAt).toLocaleTimeString([], {
            hour: "2-digit",
            minute: "2-digit",
          })}
        </span>
      </div>
      <div className="whitespace-pre-wrap break-words text-sm leading-relaxed text-foreground">
        {renderMessageText(message.text)}
      </div>
    </div>
  );
}

export function GroupRoomView(props: {
  readonly environmentId: EnvironmentId;
  readonly roomId: GroupRoomId;
}) {
  const gt = useGT();
  const navigate = useNavigate();
  const { detail, isLoading } = useGroupRoomDetail(props.environmentId, props.roomId);

  const sendMessage = useAtomCommand(groupRoomsEnvironment.sendMessage, { reportFailure: false });
  const stopAll = useAtomCommand(groupRoomsEnvironment.stopAll);
  const continueChain = useAtomCommand(groupRoomsEnvironment.continueChain);
  const createInvite = useAtomCommand(groupRoomsEnvironment.createInvite, { reportFailure: false });

  const [draft, setDraft] = useState("");
  const draftRef = useRef("");
  const restoredDraftOriginRef = useRef<{
    readonly normalizedText: string;
    readonly clientMessageId: string;
  } | null>(null);
  const [failedDrafts, setFailedDrafts] = useState<ReadonlyArray<FailedDraftEntry>>([]);
  const [sending, setSending] = useState(false);
  const [sendError, setSendError] = useState<string | null>(null);
  const [copiedInvite, setCopiedInvite] = useState(false);
  const [issuedInviteCode, setIssuedInviteCode] = useState<string | null>(null);
  const [issuingInvite, setIssuingInvite] = useState(false);
  const [settingsOpen, setSettingsOpen] = useState(false);
  const [settingsSession, setSettingsSession] = useState(0);
  const [selectedMentionIndex, setSelectedMentionIndex] = useState(0);
  const feedEndRef = useRef<HTMLDivElement | null>(null);

  const updateDraft = (next: string) => {
    draftRef.current = next;
    if (
      restoredDraftOriginRef.current &&
      restoredDraftOriginRef.current.normalizedText !== normalizeGroupRoomDraftForSend(next)
    ) {
      restoredDraftOriginRef.current = null;
    }
    setDraft(next);
  };

  const latestMessageId = detail?.messages.at(-1)?.id ?? null;

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- scroll the message viewport to the latest message when new messages arrive.
  useEffect(() => {
    if (latestMessageId !== null) {
      feedEndRef.current?.scrollIntoView({ behavior: "smooth", block: "end" });
    }
  }, [latestMessageId]);

  if (isLoading || !detail) {
    return (
      <SidebarInset className="flex h-dvh items-center justify-center">
        <span className="text-sm text-muted-foreground">
          {isLoading ? gt`Loading group chat…` : gt`Group chat not found.`}
        </span>
      </SidebarInset>
    );
  }

  const runningAgents = detail.agents.filter((agent) => agent.status === "running");
  const mentionCandidates = buildMentionCandidates(detail.agents, gt`All agents in this room`).map(
    (candidate) => {
      if (candidate.isAll) return candidate;
      const agent = detail.agents.find((entry) => entry.handle === candidate.handle);
      if (!agent) return candidate;
      return {
        ...candidate,
        label: agent.modelLabel
          ? gt`${{ owner: agent.ownerDisplayName }}'s agent (${{ model: agent.modelLabel }})`
          : gt`${{ owner: agent.ownerDisplayName }}'s agent`,
      };
    },
  );

  const activeMention = activeMentionQuery(draft);
  const filteredMentions = activeMention
    ? filterMentionCandidates(mentionCandidates, activeMention.query)
    : [];
  const clampedMentionIndex =
    filteredMentions.length > 0 ? Math.min(selectedMentionIndex, filteredMentions.length - 1) : 0;

  const insertMention = (handle: string) => {
    updateDraft(applyMentionSelection(draft, handle, activeMention));
    setSelectedMentionIndex(0);
  };

  const handleSend = async (retryEntry?: FailedDraftEntry) => {
    const rawDraft = retryEntry ? retryEntry.text : draftRef.current;
    if (rawDraft.trim().length === 0 || sending) return;
    // Preserve leading spaces/tabs so indented Markdown code blocks are not stripped before routing.
    const messageText = normalizeGroupRoomDraftForSend(rawDraft);
    const clientMessageId = retryEntry
      ? retryEntry.clientMessageId
      : restoredDraftOriginRef.current?.normalizedText === messageText
        ? restoredDraftOriginRef.current.clientMessageId
        : randomUUID();
    if (!retryEntry) {
      restoredDraftOriginRef.current = null;
      updateDraft("");
      setSelectedMentionIndex(0);
    }
    setSending(true);
    setSendError(null);
    const result = await sendMessage({
      environmentId: props.environmentId,
      input: { roomId: props.roomId, text: messageText, clientMessageId },
    });
    setSending(false);
    if (AsyncResult.isFailure(result)) {
      const errorMessage = Cause.pretty(result.cause);
      if (retryEntry) {
        setFailedDrafts((prev) =>
          prev.map((entry) =>
            entry.id === retryEntry.id ? { ...entry, error: errorMessage } : entry,
          ),
        );
      } else if (draftRef.current.length === 0) {
        // Restore into the empty composer while preserving the idempotency key and any earlier
        // failed drafts in `failedDrafts`.
        setSendError(errorMessage);
        restoredDraftOriginRef.current = { normalizedText: messageText, clientMessageId };
        draftRef.current = rawDraft;
        setDraft(rawDraft);
      } else {
        // Append to `failedDrafts` so multiple failures never overwrite an earlier recoverable draft.
        setFailedDrafts((prev) => [
          ...prev,
          { id: clientMessageId, clientMessageId, text: rawDraft, error: errorMessage },
        ]);
      }
      return;
    }
    if (retryEntry) {
      setFailedDrafts((prev) => prev.filter((entry) => entry.id !== retryEntry.id));
    }
  };

  const handleKeyDown = (event: KeyboardEvent<HTMLTextAreaElement>) => {
    if (filteredMentions.length > 0) {
      if (event.key === "ArrowDown") {
        event.preventDefault();
        setSelectedMentionIndex((prev) => (prev + 1) % filteredMentions.length);
        return;
      }
      if (event.key === "ArrowUp") {
        event.preventDefault();
        setSelectedMentionIndex(
          (prev) => (prev - 1 + filteredMentions.length) % filteredMentions.length,
        );
        return;
      }
      if (event.key === "Tab" || (event.key === "Enter" && !event.shiftKey)) {
        event.preventDefault();
        const chosen = filteredMentions[clampedMentionIndex];
        if (chosen) insertMention(chosen.handle);
        return;
      }
    }
    if (event.key === "Enter" && !event.shiftKey) {
      event.preventDefault();
      void handleSend();
    }
  };

  const copyTextToClipboard = async (text: string): Promise<boolean> => {
    if (typeof navigator === "undefined" || !navigator.clipboard?.writeText) {
      return false;
    }
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch {
      return false;
    }
  };

  const handleCopyInvite = async () => {
    if (!detail.canIssueInvite || issuingInvite) return;
    setIssuingInvite(true);
    setSendError(null);
    const result = await createInvite({
      environmentId: props.environmentId,
      input: { roomId: props.roomId },
    });
    setIssuingInvite(false);
    if (AsyncResult.isFailure(result)) {
      setSendError(Cause.pretty(result.cause));
      return;
    }
    const inviteCode = result.value.inviteCode;
    const copied = await copyTextToClipboard(inviteCode);
    if (copied) {
      setIssuedInviteCode(null);
      setCopiedInvite(true);
      window.setTimeout(() => setCopiedInvite(false), 2000);
    } else {
      setIssuedInviteCode(inviteCode);
    }
  };

  const handleOpenBackingThread = () => {
    const backingThreadId = detail.localConfig.backingThreadId;
    if (!backingThreadId) return;
    void navigate({
      to: "/$environmentId/$threadId",
      params: { environmentId: props.environmentId, threadId: backingThreadId },
    });
  };

  return (
    <SidebarInset className="flex h-dvh flex-col overflow-hidden">
      <header className="flex shrink-0 items-center justify-between gap-3 border-b border-border px-4 py-2.5">
        <div className="flex min-w-0 items-center gap-2.5">
          <UsersIcon className="size-4 shrink-0 text-muted-foreground" />
          <h1 className="truncate text-sm font-semibold text-foreground" dir="auto">
            {detail.room.title}
          </h1>
          <Badge size="sm" variant="secondary">
            {detail.room.role === "host" ? gt`Host` : gt`Joined`}
          </Badge>
          {detail.room.role === "joined" ? (
            <Badge
              size="sm"
              variant={detail.room.connectionStatus === "connected" ? "success" : "warning"}
            >
              {detail.room.connectionStatus}
            </Badge>
          ) : null}
        </div>

        <div className="flex shrink-0 items-center gap-1.5">
          {runningAgents.length > 0 ? (
            <Button
              size="xs"
              variant="destructive-outline"
              onClick={() =>
                void stopAll({
                  environmentId: props.environmentId,
                  input: { roomId: props.roomId },
                })
              }
            >
              <SquareIcon className="size-3" />
              {gt`Stop All`}
            </Button>
          ) : null}
          {detail.canIssueInvite ? (
            <Button
              size="xs"
              variant="outline"
              disabled={issuingInvite}
              onClick={() => void handleCopyInvite()}
            >
              {copiedInvite ? (
                <CheckIcon className="size-3.5" />
              ) : (
                <CopyIcon className="size-3.5" />
              )}
              {copiedInvite ? gt`Invite Copied` : gt`Copy Invite`}
            </Button>
          ) : null}
          <Button
            size="xs"
            variant="ghost"
            onClick={() => {
              setSettingsSession((n) => n + 1);
              setSettingsOpen(true);
            }}
          >
            <Settings2Icon className="size-3.5" />
            {gt`Settings`}
          </Button>
        </div>
      </header>

      {issuedInviteCode !== null ? (
        <div className="flex shrink-0 flex-wrap items-center gap-2 border-b border-border bg-muted/30 px-4 py-2 text-xs">
          <span className="shrink-0 font-medium text-foreground">
            {gt`Invite code (copy and share):`}
          </span>
          <Input
            readOnly
            size="sm"
            value={issuedInviteCode}
            onFocus={(event) => event.currentTarget.select()}
            className="min-w-0 flex-1"
          />
          <Button
            size="xs"
            variant="outline"
            onClick={() => {
              void copyTextToClipboard(issuedInviteCode).then((ok) => {
                if (ok) {
                  setCopiedInvite(true);
                  setIssuedInviteCode(null);
                  window.setTimeout(() => setCopiedInvite(false), 2000);
                }
              });
            }}
          >
            {gt`Copy`}
          </Button>
          <Button size="xs" variant="ghost" onClick={() => setIssuedInviteCode(null)}>
            {gt`Dismiss`}
          </Button>
        </div>
      ) : null}

      <div className="flex shrink-0 flex-wrap items-center gap-2 border-b border-border/60 bg-muted/20 px-4 py-2 text-xs">
        {detail.members.map((member) => (
          <span
            key={member.id}
            className="inline-flex items-center gap-1.5 rounded-full border border-border/70 bg-background px-2.5 py-0.5 text-muted-foreground"
          >
            <span
              className={cn(
                "size-1.5 rounded-full",
                member.online ? "bg-success" : "bg-muted-foreground/40",
              )}
            />
            <span>{member.displayName}</span>
          </span>
        ))}
        {detail.agents.map((agent) => {
          const isLocal = agent.id === detail.room.localAgentId;
          return (
            <span key={agent.id} className="inline-flex items-center gap-1">
              <button
                type="button"
                onClick={() => insertMention(agent.handle)}
                className={cn(
                  "inline-flex cursor-pointer items-center gap-1.5 rounded-full border px-2.5 py-0.5 font-mono text-2xs transition-colors",
                  agent.status === "running"
                    ? "border-info/40 bg-info/10 text-info-foreground"
                    : agent.status === "error"
                      ? "border-destructive/40 bg-destructive/10 text-destructive-foreground"
                      : "border-primary/30 bg-primary/8 text-foreground hover:bg-primary/15",
                )}
              >
                <BotIcon className="size-3" />
                <span>@{agent.handle}</span>
                {agent.status === "running" ? (
                  <span className="font-sans text-3xs opacity-80">{gt`working…`}</span>
                ) : !agent.online ? (
                  <span className="font-sans text-3xs opacity-60">{gt`offline`}</span>
                ) : null}
              </button>
              {isLocal && detail.localConfig.backingThreadId ? (
                <Button
                  size="icon-micro"
                  variant="ghost-muted"
                  aria-label={gt`Open local agent thread`}
                  onClick={handleOpenBackingThread}
                >
                  <ExternalLinkIcon className="size-3" />
                </Button>
              ) : null}
            </span>
          );
        })}
      </div>

      {detail.pausedByFuse ? (
        <div className="flex shrink-0 items-center justify-between gap-3 border-b border-warning/30 bg-warning/10 px-4 py-2 text-xs text-foreground">
          <span>
            {gt`Safety fuse paused agent-to-agent turns`}
            {detail.pausedPendingTargets.length > 0
              ? ` (${detail.pausedPendingTargets.map((h) => `@${h}`).join(", ")})`
              : ""}
          </span>
          <Button
            size="xs"
            variant="outline"
            onClick={() =>
              void continueChain({
                environmentId: props.environmentId,
                input: { roomId: props.roomId, chainId: detail.pausedChainId },
              })
            }
          >
            <PlayIcon className="size-3" />
            {gt`Continue`}
          </Button>
        </div>
      ) : null}

      <div className="scrollbar-gutter-both flex-1 overflow-y-auto px-4 py-4">
        <div className="mx-auto flex max-w-3xl flex-col gap-2.5">
          {detail.messages.length === 0 ? (
            <div className="flex flex-col items-center gap-2 rounded-xl border border-dashed border-border px-6 py-10 text-center text-sm text-muted-foreground">
              <UsersIcon className="size-6 opacity-60" />
              <p className="font-medium text-foreground">{gt`Start chatting or @mention an agent`}</p>
              <p className="max-w-md text-xs">
                {gt`Messages without an @handle stay human-to-human. Mention any agent to run it locally on its owner's T3 subscription.`}
              </p>
              <div className="mt-1 flex flex-wrap justify-center gap-1.5">
                {detail.agents.map((agent) => (
                  <Button
                    key={agent.id}
                    size="xs"
                    variant="outline"
                    onClick={() => insertMention(agent.handle)}
                  >
                    @{agent.handle}
                  </Button>
                ))}
              </div>
            </div>
          ) : (
            detail.messages.map((message) => (
              <MessageRow
                key={message.id}
                message={message}
                isLocalHuman={
                  message.senderType === "human" && message.senderId === detail.room.localMemberId
                }
                isLocalAgent={
                  message.senderType === "agent" && message.senderId === detail.room.localAgentId
                }
              />
            ))
          )}
          <div ref={feedEndRef} />
        </div>
      </div>

      <div className="shrink-0 border-t border-border bg-background px-4 py-3">
        <div className="relative mx-auto flex max-w-3xl flex-col gap-1.5">
          {sendError ? (
            <div className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-destructive/30 bg-destructive/5 px-2.5 py-1.5 text-xs text-destructive">
              <span className="min-w-0 flex-1 break-words">{sendError}</span>
            </div>
          ) : null}
          {failedDrafts.length > 0 ? (
            <div className="flex flex-col gap-1.5">
              {failedDrafts.map((entry) => (
                <div
                  key={entry.id}
                  className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-destructive/30 bg-destructive/5 px-2.5 py-1.5 text-xs text-destructive"
                >
                  <span className="min-w-0 flex-1 truncate">
                    {gt`Failed to send:`} “{entry.text.slice(0, 80)}
                    {entry.text.length > 80 ? "…" : ""}”: {entry.error}
                  </span>
                  <div className="flex shrink-0 items-center gap-1.5">
                    <Button
                      size="xs"
                      variant="outline"
                      disabled={sending}
                      onClick={() => void handleSend(entry)}
                    >
                      {gt`Retry`}
                    </Button>
                    <Button
                      size="xs"
                      variant="ghost"
                      disabled={sending}
                      onClick={() =>
                        setFailedDrafts((prev) => prev.filter((item) => item.id !== entry.id))
                      }
                    >
                      {gt`Dismiss`}
                    </Button>
                  </div>
                </div>
              ))}
            </div>
          ) : null}

          {filteredMentions.length > 0 ? (
            <div className="absolute right-0 bottom-full left-0 z-20 mb-1.5 rounded-lg border border-border bg-popover p-1 shadow-md">
              {filteredMentions.map((candidate, index) => (
                <button
                  key={candidate.handle}
                  type="button"
                  onMouseDown={(event) => {
                    event.preventDefault();
                    insertMention(candidate.handle);
                  }}
                  className={cn(
                    "flex w-full cursor-pointer items-center justify-between rounded-md px-2.5 py-1.5 text-left text-xs",
                    index === clampedMentionIndex
                      ? "bg-accent text-accent-foreground"
                      : "text-popover-foreground hover:bg-accent/60",
                  )}
                >
                  <span className="font-mono font-medium">@{candidate.handle}</span>
                  <span className="text-muted-foreground">{candidate.label}</span>
                </button>
              ))}
            </div>
          ) : null}

          <div className="flex items-end gap-2">
            <div className="min-w-0 flex-1">
              <Textarea
                rows={2}
                value={draft}
                onChange={(event) => {
                  updateDraft(event.currentTarget.value);
                  setSelectedMentionIndex(0);
                }}
                onKeyDown={handleKeyDown}
                placeholder={gt`Message the group, or type @ to mention an agent…`}
              />
            </div>
            <Button disabled={!draft.trim() || sending} onClick={() => void handleSend()}>
              <SendIcon className="size-4" />
              {gt`Send`}
            </Button>
          </div>
          <div className="flex items-center justify-between text-2xs text-muted-foreground">
            <span>
              {gt`Tip: plain messages stay between humans. Type @handle to wake an agent.`}
            </span>
            <span>
              {detail.policy.allowAgentToAgent
                ? gt`Agent-to-agent: On (fuse ${detail.consecutiveAgentTurns}/${detail.policy.maxConsecutiveAgentTurns})`
                : gt`Agent-to-agent: Off`}
            </span>
          </div>
        </div>
      </div>

      <GroupRoomSettingsDialog
        key={`${detail.room.id}-${settingsSession}`}
        open={settingsOpen}
        onOpenChange={setSettingsOpen}
        environmentId={props.environmentId}
        detail={detail}
        onLeft={() => void navigate({ to: "/" })}
      />
    </SidebarInset>
  );
}
