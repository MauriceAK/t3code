import { useAtomValue } from "@effect/atom-react";
import {
  activeMentionQuery,
  applyMentionSelection,
  buildMentionCandidates,
  filterMentionCandidates,
  normalizeGroupRoomDraftForSend,
  splitLiveMentions,
} from "@t3tools/client-runtime/state/groupRooms";
import { atomCommandFailureMessage, runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import {
  tokenizeGroupRoomMessage,
  type GroupRoomAgent,
  type GroupRoomMessage,
} from "@t3tools/contracts";
import { themeColorWithAlpha } from "@t3tools/shared/mobileTheme";
import { AsyncResult } from "effect/reactivity";
import { msg } from "gt-i18n";
import { Fragment, memo, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Platform } from "nitro-ui-core";
import { LiquidGlassView } from "nitro-ui-glass";
import { type StackNavigationProp, useNavigation, useRoute } from "nitro-ui-navigation";
import {
  List,
  ListDataSource,
  type ListItem,
  type ListRenderers,
  ScrollView,
  ScrollViewContent,
  Text,
  TextInput,
  type TextInputRef,
  View,
} from "nitro-ui-renderer";

import { m as mNow, useMessages } from "../../i18n/messages.ts";
import { randomUUID } from "../../platform/native.ts";
import type { DetailRoutes } from "../../routes.ts";
import { groupRoomsEnvironment } from "../../state/groupRooms.ts";
import { appAtomRegistry } from "../../state/registry.ts";
import { ActivityIndicator } from "../../ui/ActivityIndicator.tsx";
import { useBottomInset } from "../../ui/bottomInsets.ts";
import { useAppearanceTypography } from "../../ui/fonts.ts";
import { Icon } from "../../ui/Icon.tsx";
import { KeyboardInset } from "../../ui/KeyboardInset.tsx";
import { NavigationBar, type MenuItem, type NavigationAction } from "../../ui/NavigationBar.tsx";
import { Pressable } from "../../ui/Pressable.tsx";
import { useSafeArea } from "../../ui/safeArea.ts";
import { useTheme } from "../../ui/theme.ts";
import { copyText, setFocusedTextSelection } from "../../ui/uikit.ts";

interface FailedDraftEntry {
  readonly id: string;
  readonly clientMessageId: string;
  readonly text: string;
  readonly error: string;
}

type InlineToken =
  | { readonly key: string; readonly kind: "text"; readonly text: string }
  | { readonly key: string; readonly kind: "mention"; readonly text: string }
  | { readonly key: string; readonly kind: "code_span"; readonly text: string };

interface InlineLine {
  readonly key: string;
  readonly tokens: ReadonlyArray<InlineToken>;
}

type MessageBlock =
  | { readonly key: string; readonly kind: "code_block"; readonly text: string }
  | { readonly key: string; readonly kind: "blockquote"; readonly text: string }
  | { readonly key: string; readonly kind: "inline"; readonly lines: ReadonlyArray<InlineLine> };

function buildMessageBlocks(rawText: string): ReadonlyArray<MessageBlock> {
  const segments = tokenizeGroupRoomMessage(rawText);
  const blocks: Array<MessageBlock> = [];
  let offset = 0;
  let inlineBlockOffset = 0;
  let pendingLines: Array<{ readonly key: string; readonly tokens: Array<InlineToken> }> = [
    { key: "ln:0", tokens: [] },
  ];

  const flushInline = () => {
    const hasContent = pendingLines.some((line) => line.tokens.length > 0);
    if (hasContent) {
      blocks.push({ key: `in:${inlineBlockOffset}`, kind: "inline", lines: pendingLines });
    }
    inlineBlockOffset = offset;
    pendingLines = [{ key: `ln:${offset}`, tokens: [] }];
  };

  for (const segment of segments) {
    const segStart = offset;
    offset += segment.text.length;
    if (segment.kind === "code_block" || segment.kind === "blockquote") {
      flushInline();
      blocks.push({
        key: `${segment.kind}:${segStart}`,
        kind: segment.kind,
        text: segment.text,
      });
      inlineBlockOffset = offset;
      pendingLines = [{ key: `ln:${offset}`, tokens: [] }];
      continue;
    }
    if (segment.kind === "code_span") {
      const currentLine = pendingLines.at(-1)!;
      currentLine.tokens.push({
        key: `cs:${segStart}`,
        kind: "code_span",
        text: segment.text,
      });
      continue;
    }
    const rawLines = segment.text.split("\n");
    let cursor = segStart;
    for (let i = 0; i < rawLines.length; i += 1) {
      if (i > 0) {
        cursor += 1;
        pendingLines.push({ key: `ln:${cursor}`, tokens: [] });
      }
      const lineText = rawLines[i] ?? "";
      if (lineText.length === 0) continue;
      const currentLine = pendingLines.at(-1)!;
      let partCursor = cursor;
      for (const part of splitLiveMentions(lineText)) {
        currentLine.tokens.push({
          key: `${part.isMention ? "m" : "t"}:${partCursor}`,
          kind: part.isMention ? "mention" : "text",
          text: part.text,
        });
        partCursor += part.text.length;
      }
      cursor += lineText.length;
    }
  }
  flushInline();
  return blocks;
}

function splitInlineWords(
  tokenKey: string,
  text: string,
): ReadonlyArray<{ readonly key: string; readonly text: string }> {
  const parts = text.match(/\S+\s*|\s+/g) ?? [text];
  let offset = 0;
  return parts.map((word) => {
    const key = `${tokenKey}:w:${offset}`;
    offset += word.length;
    return { key, text: word };
  });
}

const MessageBody = memo(function MessageBody(props: {
  readonly text: string;
  readonly textColor: string;
}) {
  const theme = useTheme();
  const { monoFont } = useAppearanceTypography();
  const blocks = useMemo(() => buildMessageBlocks(props.text), [props.text]);
  const mentionBg = themeColorWithAlpha(theme.primary, 0.14);

  return (
    <View layout={{ gap: 6 }}>
      {blocks.map((block) => {
        if (block.kind === "code_block") {
          return (
            <View
              key={block.key}
              layout={{ paddingLeft: 10, paddingRight: 10, paddingTop: 8, paddingBottom: 8 }}
              style={{ background: theme.codeBackground, cornerRadius: 8 }}
            >
              <Text
                {...(monoFont === undefined ? {} : { font: monoFont })}
                fontSize={13}
                lineHeight={19}
                color={theme.secondary}
                numberOfLines={0}
              >
                {block.text}
              </Text>
            </View>
          );
        }
        if (block.kind === "blockquote") {
          return (
            <View
              key={block.key}
              layout={{
                flexDirection: "row",
                gap: 8,
                paddingTop: 2,
                paddingBottom: 2,
              }}
            >
              <View layout={{ width: 2 }} style={{ background: theme.border, cornerRadius: 1 }} />
              <Text
                fontSize={14}
                lineHeight={20}
                color={theme.muted}
                numberOfLines={0}
                layout={{ flex: 1 }}
              >
                {block.text}
              </Text>
            </View>
          );
        }
        return (
          <View key={block.key} layout={{ gap: 2 }}>
            {block.lines.map((line) => {
              if (line.tokens.length === 0) {
                return <View key={line.key} layout={{ height: 8 }} />;
              }
              const onlyPlainText = line.tokens.every((token) => token.kind === "text");
              if (onlyPlainText) {
                return (
                  <Text
                    key={line.key}
                    fontSize={15}
                    lineHeight={21}
                    color={props.textColor}
                    numberOfLines={0}
                  >
                    {line.tokens.map((token) => token.text).join("")}
                  </Text>
                );
              }
              return (
                <View
                  key={line.key}
                  layout={{
                    flexDirection: "row",
                    flexWrap: "wrap",
                    alignItems: "center",
                    rowGap: 2,
                  }}
                >
                  {line.tokens.map((token) => {
                    if (token.kind === "mention") {
                      return (
                        <View
                          key={token.key}
                          layout={{
                            paddingLeft: 5,
                            paddingRight: 5,
                            paddingTop: 1,
                            paddingBottom: 1,
                            marginRight: 2,
                          }}
                          style={{ background: mentionBg, cornerRadius: 6 }}
                        >
                          <Text
                            {...(monoFont === undefined ? {} : { font: monoFont })}
                            fontSize={13}
                            lineHeight={18}
                            fontWeight="medium"
                            color={theme.primaryText}
                          >
                            {token.text}
                          </Text>
                        </View>
                      );
                    }
                    if (token.kind === "code_span") {
                      return (
                        <View
                          key={token.key}
                          layout={{
                            paddingLeft: 5,
                            paddingRight: 5,
                            paddingTop: 1,
                            paddingBottom: 1,
                            marginRight: 2,
                          }}
                          style={{ background: theme.codeBackground, cornerRadius: 6 }}
                        >
                          <Text
                            {...(monoFont === undefined ? {} : { font: monoFont })}
                            fontSize={13}
                            lineHeight={18}
                            color={props.textColor}
                          >
                            {token.text}
                          </Text>
                        </View>
                      );
                    }
                    return (
                      <Fragment key={token.key}>
                        {splitInlineWords(token.key, token.text).map((word) => (
                          <Text
                            key={word.key}
                            fontSize={15}
                            lineHeight={21}
                            color={props.textColor}
                            iosRenderer="label"
                          >
                            {word.text}
                          </Text>
                        ))}
                      </Fragment>
                    );
                  })}
                </View>
              );
            })}
          </View>
        );
      })}
    </View>
  );
});

interface MessageRowData {
  readonly message: GroupRoomMessage;
  readonly isLocalHuman: boolean;
  readonly isLocalAgent: boolean;
}

const RoomMessageRow = memo(function RoomMessageRow(props: MessageRowData) {
  const theme = useTheme();
  const m = useMessages();
  const { monoFont } = useAppearanceTypography();
  const { message } = props;

  if (message.senderType === "system") {
    return (
      <View layout={{ alignItems: "center", paddingTop: 4, paddingBottom: 4 }}>
        <View
          layout={{ paddingLeft: 12, paddingRight: 12, paddingTop: 4, paddingBottom: 4 }}
          style={{ background: theme.subtle, cornerRadius: 12 }}
        >
          <Text fontSize={12} color={theme.muted} textAlign="center" numberOfLines={0}>
            {message.text}
          </Text>
        </View>
      </View>
    );
  }

  const isAgent = message.senderType === "agent";
  const cardBg = isAgent
    ? props.isLocalAgent
      ? themeColorWithAlpha(theme.primary, 0.08)
      : theme.card
    : props.isLocalHuman
      ? theme.subtle
      : theme.card;
  const cardBorder =
    isAgent && props.isLocalAgent ? themeColorWithAlpha(theme.primary, 0.25) : theme.borderSubtle;
  const timeText = useMemo(() => {
    const date = new Date(message.createdAt);
    return Number.isNaN(date.getTime())
      ? ""
      : date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
  }, [message.createdAt]);

  return (
    <View
      layout={{
        paddingLeft: 14,
        paddingRight: 14,
        paddingTop: 10,
        paddingBottom: 10,
        marginBottom: 8,
        gap: 6,
        borderWidth: 1,
      }}
      style={{
        background: cardBg,
        borderColor: cardBorder,
        cornerRadius: 14,
      }}
    >
      <View layout={{ flexDirection: "row", alignItems: "center", gap: 6 }}>
        <Icon
          name={isAgent ? "bot" : "person"}
          size={13}
          color={isAgent ? theme.primaryText : theme.muted}
        />
        <Text
          fontSize={13}
          fontWeight="semibold"
          color={theme.foreground}
          numberOfLines={1}
          layout={{ flexShrink: 1 }}
        >
          {message.senderName}
        </Text>
        {message.senderHandle ? (
          <View
            layout={{ paddingLeft: 6, paddingRight: 6, paddingTop: 1, paddingBottom: 1 }}
            style={{
              background: props.isLocalAgent
                ? themeColorWithAlpha(theme.primary, 0.14)
                : theme.subtle,
              cornerRadius: 8,
            }}
          >
            <Text
              {...(monoFont === undefined ? {} : { font: monoFont })}
              fontSize={11}
              color={props.isLocalAgent ? theme.primaryText : theme.secondary}
              numberOfLines={1}
            >
              {`@${message.senderHandle}`}
            </Text>
          </View>
        ) : null}
        {isAgent && message.hopCount > 0 ? (
          <Text fontSize={11} color={theme.tertiary} numberOfLines={1}>
            {m(msg`hop ${{ count: message.hopCount }}`)}
          </Text>
        ) : null}
        <View layout={{ flex: 1 }} />
        {timeText ? (
          <Text fontSize={11} color={theme.tertiary} numberOfLines={1}>
            {timeText}
          </Text>
        ) : null}
      </View>
      <MessageBody text={message.text} textColor={theme.foreground} />
    </View>
  );
});

type RoomRows = {
  empty: {
    readonly agents: ReadonlyArray<GroupRoomAgent>;
    readonly onMention: (handle: string) => void;
  };
  message: MessageRowData;
};

function RoomEmptyCard(props: RoomRows["empty"]) {
  const theme = useTheme();
  const m = useMessages();
  const { monoFont } = useAppearanceTypography();
  return (
    <View
      layout={{
        alignItems: "center",
        padding: 24,
        marginTop: 16,
        gap: 8,
        borderWidth: 1,
      }}
      style={{
        background: theme.card,
        borderColor: theme.border,
        cornerRadius: 16,
      }}
    >
      <Icon name="person.2" size={26} color={theme.muted} />
      <Text fontSize={16} fontWeight="semibold" color={theme.foreground} textAlign="center">
        {m(msg("Start chatting or @mention an agent"))}
      </Text>
      <Text fontSize={13} lineHeight={19} color={theme.muted} textAlign="center" numberOfLines={0}>
        {m(
          msg(
            "Messages without an @handle stay human-to-human. Mention any agent to run it locally on its owner's T3 subscription.",
          ),
        )}
      </Text>
      {props.agents.length > 0 ? (
        <View
          layout={{
            flexDirection: "row",
            flexWrap: "wrap",
            justifyContent: "center",
            gap: 8,
            marginTop: 6,
          }}
        >
          {props.agents.map((agent) => (
            <Pressable
              key={agent.id}
              onPress={() => props.onMention(agent.handle)}
              layout={{
                paddingLeft: 10,
                paddingRight: 10,
                paddingTop: 5,
                paddingBottom: 5,
                borderWidth: 1,
              }}
              style={{
                background: themeColorWithAlpha(theme.primary, 0.12),
                borderColor: themeColorWithAlpha(theme.primary, 0.28),
                cornerRadius: 12,
              }}
            >
              <Text
                {...(monoFont === undefined ? {} : { font: monoFont })}
                fontSize={12}
                fontWeight="medium"
                color={theme.primaryText}
              >
                {`@${agent.handle}`}
              </Text>
            </Pressable>
          ))}
        </View>
      ) : null}
    </View>
  );
}

const roomRenderers: ListRenderers<RoomRows> = {
  empty: ({ item }) => <RoomEmptyCard {...item.data} />,
  message: ({ item }) => <RoomMessageRow {...item.data} />,
};

const COMPOSER_MIN_HEIGHT = 48;
const SEND_SIZE = 36;

export function GroupRoomScreen() {
  const theme = useTheme();
  const m = useMessages();
  const { monoFont } = useAppearanceTypography();
  const navigation = useNavigation<StackNavigationProp<DetailRoutes>>();
  const params = useRoute().params as DetailRoutes["GroupRoom"];
  const { environmentId, roomId } = params;
  const topInset = useSafeArea("top").top;
  const sides = useSafeArea("left", "right");
  const bottomInset = useBottomInset();

  const detailResult = useAtomValue(
    groupRoomsEnvironment.detail({ environmentId, input: { roomId } }),
  );
  const detail = AsyncResult.getOrElse(detailResult, () => null);
  const isLoading = detail === null && (detailResult._tag === "Initial" || detailResult.waiting);

  const inputRef = useRef<TextInputRef>(null);
  const draftRef = useRef("");
  const restoredDraftOriginRef = useRef<{
    readonly normalizedText: string;
    readonly clientMessageId: string;
  } | null>(null);
  const copyTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  const [draft, setDraft] = useState("");
  const [failedDrafts, setFailedDrafts] = useState<ReadonlyArray<FailedDraftEntry>>([]);
  const [sending, setSending] = useState(false);
  const [sendError, setSendError] = useState<string | null>(null);
  const [copiedInvite, setCopiedInvite] = useState(false);
  const [issuedInviteCode, setIssuedInviteCode] = useState<string | null>(null);
  const [issuingInvite, setIssuingInvite] = useState(false);

  useEffect(
    () => () => {
      if (copyTimerRef.current !== null) clearTimeout(copyTimerRef.current);
    },
    [],
  );

  const updateDraft = useCallback((next: string, syncNativeInput = false) => {
    draftRef.current = next;
    if (
      restoredDraftOriginRef.current &&
      restoredDraftOriginRef.current.normalizedText !== normalizeGroupRoomDraftForSend(next)
    ) {
      restoredDraftOriginRef.current = null;
    }
    setDraft(next);
    if (syncNativeInput) {
      inputRef.current?.setText(next);
    }
  }, []);

  const mentionCandidates = useMemo(() => {
    if (!detail) return [];
    return buildMentionCandidates(detail.agents, m(msg("All agents in this room"))).map(
      (candidate) => {
        if (candidate.isAll) return candidate;
        const agent = detail.agents.find((entry) => entry.handle === candidate.handle);
        if (!agent) return candidate;
        return {
          ...candidate,
          label: agent.modelLabel
            ? m(msg`${{ owner: agent.ownerDisplayName }}'s agent (${{ model: agent.modelLabel }})`)
            : m(msg`${{ owner: agent.ownerDisplayName }}'s agent`),
        };
      },
    );
  }, [detail, m]);

  const activeMention = activeMentionQuery(draft);
  const filteredMentions = useMemo(
    () => (activeMention ? filterMentionCandidates(mentionCandidates, activeMention.query) : []),
    [activeMention, mentionCandidates],
  );

  const insertMention = useCallback(
    (handle: string) => {
      const current = draftRef.current;
      const next = applyMentionSelection(current, handle, activeMentionQuery(current));
      updateDraft(next, true);
      void inputRef.current?.focus();
      setFocusedTextSelection(next.length);
    },
    [updateDraft],
  );

  const handleSend = useCallback(
    async (retryEntry?: FailedDraftEntry) => {
      const rawDraft = retryEntry ? retryEntry.text : draftRef.current;
      if (rawDraft.trim().length === 0 || sending) return;
      const messageText = normalizeGroupRoomDraftForSend(rawDraft);
      const clientMessageId = retryEntry
        ? retryEntry.clientMessageId
        : restoredDraftOriginRef.current?.normalizedText === messageText
          ? restoredDraftOriginRef.current.clientMessageId
          : randomUUID();
      if (!retryEntry) {
        restoredDraftOriginRef.current = null;
        updateDraft("", true);
      }
      setSending(true);
      setSendError(null);
      const result = await runAtomCommand(
        appAtomRegistry,
        groupRoomsEnvironment.sendMessage,
        { environmentId, input: { roomId, text: messageText, clientMessageId } },
        { reportFailure: false },
      );
      setSending(false);
      if (result._tag === "Failure") {
        const errorMessage = atomCommandFailureMessage(result, mNow);
        if (retryEntry) {
          setFailedDrafts((prev) =>
            prev.map((entry) =>
              entry.id === retryEntry.id ? { ...entry, error: errorMessage } : entry,
            ),
          );
        } else if (draftRef.current.length === 0) {
          setSendError(errorMessage);
          restoredDraftOriginRef.current = { normalizedText: messageText, clientMessageId };
          draftRef.current = rawDraft;
          setDraft(rawDraft);
          inputRef.current?.setText(rawDraft);
        } else {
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
    },
    [environmentId, roomId, sending, updateDraft],
  );

  const handleStopAll = useCallback(async () => {
    setSendError(null);
    const result = await runAtomCommand(
      appAtomRegistry,
      groupRoomsEnvironment.stopAll,
      { environmentId, input: { roomId } },
      { reportFailure: false },
    );
    if (result._tag === "Failure") {
      setSendError(atomCommandFailureMessage(result, mNow));
    }
  }, [environmentId, roomId]);

  const handleContinueChain = useCallback(async () => {
    if (!detail) return;
    setSendError(null);
    const result = await runAtomCommand(
      appAtomRegistry,
      groupRoomsEnvironment.continueChain,
      { environmentId, input: { roomId, chainId: detail.pausedChainId } },
      { reportFailure: false },
    );
    if (result._tag === "Failure") {
      setSendError(atomCommandFailureMessage(result, mNow));
    }
  }, [detail, environmentId, roomId]);

  const tryCopyInviteCode = useCallback((code: string): boolean => {
    try {
      copyText(code);
      return true;
    } catch {
      return false;
    }
  }, []);

  const markInviteCopied = useCallback(() => {
    setIssuedInviteCode(null);
    setCopiedInvite(true);
    if (copyTimerRef.current !== null) clearTimeout(copyTimerRef.current);
    copyTimerRef.current = setTimeout(() => {
      copyTimerRef.current = null;
      setCopiedInvite(false);
    }, 2000);
  }, []);

  const handleCopyInvite = useCallback(async () => {
    if (!detail?.canIssueInvite || issuingInvite) return;
    setIssuingInvite(true);
    setSendError(null);
    const result = await runAtomCommand(
      appAtomRegistry,
      groupRoomsEnvironment.createInvite,
      { environmentId, input: { roomId } },
      { reportFailure: false },
    );
    setIssuingInvite(false);
    if (result._tag === "Failure") {
      setSendError(atomCommandFailureMessage(result, mNow));
      return;
    }
    const inviteCode = result.value.inviteCode;
    if (tryCopyInviteCode(inviteCode)) {
      markInviteCopied();
    } else {
      setIssuedInviteCode(inviteCode);
    }
  }, [
    detail?.canIssueInvite,
    environmentId,
    issuingInvite,
    markInviteCopied,
    roomId,
    tryCopyInviteCode,
  ]);

  const handleOpenBackingThread = useCallback(() => {
    const backingThreadId = detail?.localConfig.backingThreadId;
    if (!backingThreadId || !detail) return;
    navigation.push("Thread", {
      environmentId,
      threadId: backingThreadId,
      title: `@${detail.room.localAgentHandle}`,
      subtitle: detail.room.title,
    });
  }, [detail, environmentId, navigation]);

  const handleOpenSettings = useCallback(() => {
    navigation.push("GroupRoomSettings", { environmentId, roomId });
  }, [environmentId, navigation, roomId]);

  const runningAgents = detail ? detail.agents.filter((agent) => agent.status === "running") : [];

  const navActions: ReadonlyArray<NavigationAction> = [
    ...(runningAgents.length > 0
      ? [{ id: "stop-all", title: m(msg("Stop All")), systemImage: "stop.fill" }]
      : []),
    ...(detail?.canIssueInvite
      ? [
          {
            id: "copy-invite",
            title: copiedInvite ? m(msg("Invite Copied")) : m(msg("Copy Invite")),
            systemImage: copiedInvite ? "checkmark" : "doc.on.doc",
          },
        ]
      : []),
    ...(detail !== null
      ? [{ id: "settings", title: m(msg("Settings")), systemImage: "gearshape" }]
      : []),
  ];

  const navMenuItems: ReadonlyArray<MenuItem> =
    detail && detail.localConfig.backingThreadId !== null
      ? [
          {
            id: "open-backing-thread",
            title: m(msg("Open local agent thread")),
            icon: "arrow.up.right.square",
            onPress: handleOpenBackingThread,
          },
        ]
      : [];

  const subtitle = detail
    ? detail.room.role === "host"
      ? m(msg("Host"))
      : detail.room.connectionStatus === "connected"
        ? m(msg("Joined"))
        : detail.room.connectionStatus === "connecting"
          ? m(msg("Connecting…"))
          : m(msg("Disconnected"))
    : undefined;

  const [rows] = useState(
    () =>
      new ListDataSource<RoomRows>({
        isContentEqualByType: {
          empty: (left, right) => left.data.agents === right.data.agents,
          message: (left, right) =>
            left.data.message === right.data.message &&
            left.data.isLocalHuman === right.data.isLocalHuman &&
            left.data.isLocalAgent === right.data.isLocalAgent,
        },
      }),
  );

  const latestMessageId = detail?.messages.at(-1)?.id ?? null;
  const [anchorMessageId, setAnchorMessageId] = useState<string | null>(null);
  const lastSeenMessageIdRef = useRef<string | null>(null);

  useEffect(() => {
    if (latestMessageId === null || latestMessageId === lastSeenMessageIdRef.current) return;
    lastSeenMessageIdRef.current = latestMessageId;
    setAnchorMessageId(latestMessageId);
    const timer = setTimeout(() => {
      setAnchorMessageId((current) => (current === latestMessageId ? null : current));
    }, 400);
    return () => clearTimeout(timer);
  }, [latestMessageId]);

  useEffect(() => {
    if (!detail) {
      rows.replaceData([]);
      return;
    }
    const next: ListItem<RoomRows>[] =
      detail.messages.length === 0
        ? [
            {
              type: "empty",
              key: "empty",
              data: { agents: detail.agents, onMention: insertMention },
            },
          ]
        : detail.messages.map((message) => ({
            type: "message",
            key: message.id,
            data: {
              message,
              isLocalHuman:
                message.senderType === "human" && message.senderId === detail.room.localMemberId,
              isLocalAgent:
                message.senderType === "agent" && message.senderId === detail.room.localAgentId,
            },
          }));
    rows.replaceData(next);
  }, [detail, insertMention, rows]);

  const canSend = draft.trim().length > 0 && !sending;

  return (
    <View layout={{ flex: 1 }} style={{ background: theme.screen }}>
      <NavigationBar
        title={{
          text: detail?.room.title ?? params.title,
          ...(subtitle === undefined ? {} : { subtitle }),
        }}
        {...(navActions.length > 0
          ? {
              actions: {
                items: navActions,
                onSelect: (id) => {
                  if (id === "stop-all") void handleStopAll();
                  else if (id === "copy-invite") void handleCopyInvite();
                  else if (id === "settings") handleOpenSettings();
                },
              },
            }
          : {})}
        {...(navMenuItems.length > 0
          ? { menu: { title: m(msg("Room actions")), items: navMenuItems } }
          : {})}
      />

      {isLoading || detail === null ? (
        <View
          layout={{
            flex: 1,
            alignItems: "center",
            justifyContent: "center",
            gap: 10,
            paddingTop: Platform.OS === "ios" ? topInset : 0,
            paddingLeft: 24,
            paddingRight: 24,
          }}
        >
          {isLoading ? <ActivityIndicator layout={{ width: 24, height: 24 }} /> : null}
          <Text fontSize={15} color={theme.muted} textAlign="center">
            {isLoading ? m(msg("Loading group chat…")) : m(msg("Group chat not found."))}
          </Text>
        </View>
      ) : (
        <>
          <View
            layout={{
              paddingTop: Platform.OS === "ios" ? topInset : 0,
              paddingLeft: sides.left,
              paddingRight: sides.right,
            }}
          >
            {issuedInviteCode !== null ? (
              <View style={{ background: theme.subtle }}>
                <View
                  layout={{
                    paddingLeft: 16,
                    paddingRight: 16,
                    paddingTop: 10,
                    paddingBottom: 10,
                    gap: 8,
                  }}
                >
                  <Text fontSize={12} fontWeight="medium" color={theme.foreground}>
                    {m(msg("Invite code (copy and share):"))}
                  </Text>
                  <View
                    layout={{ paddingLeft: 10, paddingRight: 10, paddingTop: 6, paddingBottom: 6 }}
                    style={{ background: theme.card, cornerRadius: 8 }}
                  >
                    <Text
                      {...(monoFont === undefined ? {} : { font: monoFont })}
                      fontSize={12}
                      color={theme.secondary}
                      numberOfLines={2}
                    >
                      {issuedInviteCode}
                    </Text>
                  </View>
                  <View layout={{ flexDirection: "row", alignItems: "center", gap: 8 }}>
                    <Pressable
                      onPress={() => {
                        if (tryCopyInviteCode(issuedInviteCode)) {
                          markInviteCopied();
                        }
                      }}
                      layout={{
                        paddingLeft: 12,
                        paddingRight: 12,
                        paddingTop: 6,
                        paddingBottom: 6,
                      }}
                      style={{ background: theme.primary, cornerRadius: 12 }}
                    >
                      <Text fontSize={12} fontWeight="medium" color={theme.primaryForeground}>
                        {m(msg("Copy"))}
                      </Text>
                    </Pressable>
                    <Pressable
                      onPress={() => setIssuedInviteCode(null)}
                      layout={{
                        paddingLeft: 12,
                        paddingRight: 12,
                        paddingTop: 6,
                        paddingBottom: 6,
                      }}
                      style={{ background: theme.card, cornerRadius: 12 }}
                    >
                      <Text fontSize={12} fontWeight="medium" color={theme.secondary}>
                        {m(msg("Dismiss"))}
                      </Text>
                    </Pressable>
                  </View>
                </View>
                <View layout={{ height: 1 }} style={{ background: theme.border }} />
              </View>
            ) : null}

            <View style={{ background: theme.subtle }}>
              <ScrollView
                contentInsetAdjustmentBehavior="never"
                showsHorizontalScrollIndicator={false}
                showsVerticalScrollIndicator={false}
              >
                <ScrollViewContent
                  layout={{
                    flexDirection: "row",
                    alignItems: "center",
                    gap: 8,
                    paddingLeft: 16,
                    paddingRight: 16,
                    paddingTop: 8,
                    paddingBottom: 8,
                  }}
                >
                  {detail.members.map((member) => (
                    <View
                      key={member.id}
                      layout={{
                        flexDirection: "row",
                        alignItems: "center",
                        gap: 6,
                        paddingLeft: 10,
                        paddingRight: 10,
                        paddingTop: 5,
                        paddingBottom: 5,
                        borderWidth: 1,
                      }}
                      style={{
                        background: theme.card,
                        borderColor: theme.borderSubtle,
                        cornerRadius: 14,
                      }}
                    >
                      <View
                        layout={{ width: 6, height: 6 }}
                        style={{
                          background: member.online ? theme.online : theme.tertiary,
                          cornerRadius: 3,
                        }}
                      />
                      <Text fontSize={12} color={theme.secondary} numberOfLines={1}>
                        {member.displayName}
                      </Text>
                    </View>
                  ))}
                  {detail.agents.map((agent) => {
                    const isLocal = agent.id === detail.room.localAgentId;
                    const chipBg =
                      agent.status === "running"
                        ? themeColorWithAlpha(theme.working, 0.14)
                        : agent.status === "error"
                          ? theme.dangerBackground
                          : themeColorWithAlpha(theme.primary, 0.1);
                    const chipBorder =
                      agent.status === "running"
                        ? themeColorWithAlpha(theme.working, 0.35)
                        : agent.status === "error"
                          ? theme.dangerBorder
                          : themeColorWithAlpha(theme.primary, 0.25);
                    const chipFg =
                      agent.status === "running"
                        ? theme.working
                        : agent.status === "error"
                          ? theme.danger
                          : theme.foreground;
                    return (
                      <View
                        key={agent.id}
                        layout={{ flexDirection: "row", alignItems: "center", gap: 4 }}
                      >
                        <Pressable
                          onPress={() => insertMention(agent.handle)}
                          layout={{
                            flexDirection: "row",
                            alignItems: "center",
                            gap: 5,
                            paddingLeft: 10,
                            paddingRight: 10,
                            paddingTop: 5,
                            paddingBottom: 5,
                            borderWidth: 1,
                          }}
                          style={{
                            background: chipBg,
                            borderColor: chipBorder,
                            cornerRadius: 14,
                          }}
                        >
                          <Icon name="bot" size={12} color={chipFg} />
                          <Text
                            {...(monoFont === undefined ? {} : { font: monoFont })}
                            fontSize={12}
                            fontWeight="medium"
                            color={chipFg}
                            numberOfLines={1}
                          >
                            {`@${agent.handle}`}
                          </Text>
                          {agent.status === "running" ? (
                            <Text fontSize={11} color={chipFg} numberOfLines={1}>
                              {m(msg("working…"))}
                            </Text>
                          ) : !agent.online ? (
                            <Text fontSize={11} color={theme.muted} numberOfLines={1}>
                              {m(msg("offline"))}
                            </Text>
                          ) : null}
                        </Pressable>
                        {isLocal && detail.localConfig.backingThreadId !== null ? (
                          <Pressable
                            onPress={handleOpenBackingThread}
                            layout={{
                              width: 26,
                              height: 26,
                              alignItems: "center",
                              justifyContent: "center",
                            }}
                            style={{ background: theme.card, cornerRadius: 13 }}
                          >
                            <Icon name="arrow.up.right.square" size={13} color={theme.secondary} />
                          </Pressable>
                        ) : null}
                      </View>
                    );
                  })}
                </ScrollViewContent>
              </ScrollView>
              <View layout={{ height: 1 }} style={{ background: theme.borderSubtle }} />
            </View>

            {detail.pausedByFuse ? (
              <View style={{ background: theme.warningBackground }}>
                <View
                  layout={{
                    flexDirection: "row",
                    alignItems: "center",
                    gap: 10,
                    paddingLeft: 16,
                    paddingRight: 16,
                    paddingTop: 10,
                    paddingBottom: 10,
                  }}
                >
                  <Text
                    fontSize={13}
                    color={theme.warningForeground}
                    numberOfLines={0}
                    layout={{ flex: 1 }}
                  >
                    {`${m(msg("Safety fuse paused agent-to-agent turns"))}${
                      detail.pausedPendingTargets.length > 0
                        ? ` (${detail.pausedPendingTargets.map((h) => `@${h}`).join(", ")})`
                        : ""
                    }`}
                  </Text>
                  <Pressable
                    onPress={() => void handleContinueChain()}
                    layout={{
                      flexDirection: "row",
                      alignItems: "center",
                      gap: 5,
                      paddingLeft: 12,
                      paddingRight: 12,
                      paddingTop: 6,
                      paddingBottom: 6,
                    }}
                    style={{ background: theme.card, cornerRadius: 12 }}
                  >
                    <Icon name="play.fill" size={11} color={theme.foreground} />
                    <Text fontSize={12} fontWeight="semibold" color={theme.foreground}>
                      {m(msg("Continue"))}
                    </Text>
                  </Pressable>
                </View>
                <View layout={{ height: 1 }} style={{ background: theme.warningBorder }} />
              </View>
            ) : null}
          </View>

          {/* Native keyboard avoidance: the composer dock (last child) rides the keyboard. */}
          <KeyboardInset anchorsToEnd layout={{ flex: 1 }}>
            <List
              dataSource={rows}
              renderers={roomRenderers}
              estimatedItemSize={96}
              {...(anchorMessageId !== null
                ? { anchorItem: { type: "message" as const, key: anchorMessageId, alignment: 1 } }
                : {})}
              contentPadding={{
                left: sides.left + 14,
                right: sides.right + 14,
                top: 12,
                bottom: 16,
              }}
              layout={{ flex: 1 }}
              style={{ background: theme.screen }}
            />

            <View
              layout={{
                position: "absolute",
                left: sides.left + 12,
                right: sides.right + 12,
                bottom: bottomInset + 8,
                gap: 6,
              }}
            >
              {sendError !== null ? (
                <View
                  layout={{
                    flexDirection: "row",
                    alignItems: "center",
                    gap: 8,
                    paddingLeft: 12,
                    paddingRight: 10,
                    paddingTop: 8,
                    paddingBottom: 8,
                    borderWidth: 1,
                  }}
                  style={{
                    background: theme.dangerBackground,
                    borderColor: theme.dangerBorder,
                    cornerRadius: 12,
                  }}
                >
                  <Text fontSize={12} color={theme.danger} numberOfLines={0} layout={{ flex: 1 }}>
                    {sendError}
                  </Text>
                  <Pressable
                    onPress={() => setSendError(null)}
                    layout={{
                      width: 24,
                      height: 24,
                      alignItems: "center",
                      justifyContent: "center",
                    }}
                  >
                    <Icon name="xmark" size={12} color={theme.danger} />
                  </Pressable>
                </View>
              ) : null}

              {failedDrafts.length > 0 ? (
                <View layout={{ gap: 6 }}>
                  {failedDrafts.map((entry) => {
                    const snippet =
                      entry.text.length > 80 ? `${entry.text.slice(0, 80)}…` : entry.text;
                    return (
                      <View
                        key={entry.id}
                        layout={{
                          flexDirection: "row",
                          alignItems: "center",
                          gap: 8,
                          paddingLeft: 12,
                          paddingRight: 10,
                          paddingTop: 8,
                          paddingBottom: 8,
                          borderWidth: 1,
                        }}
                        style={{
                          background: theme.dangerBackground,
                          borderColor: theme.dangerBorder,
                          cornerRadius: 12,
                        }}
                      >
                        <Text
                          fontSize={12}
                          color={theme.danger}
                          numberOfLines={2}
                          layout={{ flex: 1 }}
                        >
                          {m(msg`Failed to send "${{ snippet }}": ${{ error: entry.error }}`)}
                        </Text>
                        <Pressable
                          disabled={sending}
                          onPress={() => void handleSend(entry)}
                          layout={{
                            paddingLeft: 10,
                            paddingRight: 10,
                            paddingTop: 5,
                            paddingBottom: 5,
                          }}
                          style={{ background: theme.card, cornerRadius: 10 }}
                        >
                          <Text fontSize={12} fontWeight="semibold" color={theme.foreground}>
                            {m(msg("Retry"))}
                          </Text>
                        </Pressable>
                        <Pressable
                          disabled={sending}
                          onPress={() =>
                            setFailedDrafts((prev) => prev.filter((item) => item.id !== entry.id))
                          }
                          layout={{
                            paddingLeft: 8,
                            paddingRight: 8,
                            paddingTop: 5,
                            paddingBottom: 5,
                          }}
                        >
                          <Text fontSize={12} color={theme.danger}>
                            {m(msg("Dismiss"))}
                          </Text>
                        </Pressable>
                      </View>
                    );
                  })}
                </View>
              ) : null}

              {filteredMentions.length > 0 ? (
                <View
                  layout={{ padding: 6, gap: 4, borderWidth: 1 }}
                  style={{
                    background: theme.groupedCard,
                    borderColor: theme.border,
                    cornerRadius: 14,
                  }}
                >
                  {filteredMentions.map((candidate) => (
                    <Pressable
                      key={candidate.handle}
                      onPress={() => insertMention(candidate.handle)}
                      layout={{
                        flexDirection: "row",
                        alignItems: "center",
                        justifyContent: "space-between",
                        gap: 8,
                        paddingLeft: 10,
                        paddingRight: 10,
                        paddingTop: 8,
                        paddingBottom: 8,
                      }}
                      style={{ cornerRadius: 10 }}
                    >
                      <Text
                        {...(monoFont === undefined ? {} : { font: monoFont })}
                        fontSize={13}
                        fontWeight="semibold"
                        color={theme.primaryText}
                      >
                        {`@${candidate.handle}`}
                      </Text>
                      <Text
                        fontSize={12}
                        color={theme.muted}
                        numberOfLines={1}
                        ellipsizeMode="tail"
                        layout={{ flexShrink: 1 }}
                      >
                        {candidate.label}
                      </Text>
                    </Pressable>
                  ))}
                </View>
              ) : null}

              <LiquidGlassView
                style={{
                  cornerRadius: COMPOSER_MIN_HEIGHT / 2,
                  ...(Platform.OS === "android"
                    ? {
                        background: theme.composerSurface,
                        borderWidth: 1,
                        borderColor: theme.composerBorder,
                      }
                    : {}),
                }}
                layout={{
                  flexDirection: "row",
                  alignItems: "flex-end",
                  minHeight: COMPOSER_MIN_HEIGHT,
                  paddingLeft: 14,
                  paddingRight: 6,
                  paddingTop: 6,
                  paddingBottom: 6,
                  gap: 8,
                }}
              >
                <TextInput
                  ref={inputRef}
                  multiline
                  defaultValue={draft}
                  placeholder={m(msg("Message the group, or type @ to mention an agent…"))}
                  onTextChanged={(change) => updateDraft(change.text)}
                  layout={{
                    flex: 1,
                    height: undefined,
                    minHeight: SEND_SIZE,
                    maxHeight: 132,
                    paddingTop: 8,
                    paddingBottom: 7,
                  }}
                />
                <Pressable
                  disabled={!canSend}
                  onPress={() => void handleSend()}
                  layout={{
                    width: SEND_SIZE,
                    height: SEND_SIZE,
                    justifyContent: "center",
                    alignItems: "center",
                  }}
                  style={{
                    background: canSend ? theme.primary : theme.groupedCard,
                    cornerRadius: SEND_SIZE / 2,
                  }}
                >
                  <Icon
                    name={sending ? "ellipsis" : "arrow.up"}
                    size={16}
                    color={canSend ? theme.primaryForeground : theme.tertiary}
                  />
                </Pressable>
              </LiquidGlassView>

              <Text fontSize={11} color={theme.tertiary} textAlign="center" numberOfLines={1}>
                {detail.policy.allowAgentToAgent
                  ? m(
                      msg`Agent-to-agent: On (fuse ${{ used: detail.consecutiveAgentTurns }}/${{ max: detail.policy.maxConsecutiveAgentTurns }})`,
                    )
                  : m(msg("Agent-to-agent: Off"))}
              </Text>
            </View>
          </KeyboardInset>
        </>
      )}
    </View>
  );
}
