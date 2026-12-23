import { useAtomValue } from "@effect/atom-react";
import {
  modelSelectionKey,
  parseSafetyFuseInput,
  type RoomModelOption,
} from "@t3tools/client-runtime/state/groupRooms";
import { atomCommandFailureMessage, runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import {
  DEFAULT_GROUP_ROOM_MAX_AGENT_TURNS,
  MAX_GROUP_ROOM_AGENT_TURNS,
  ProjectId,
  type EnvironmentId,
  type GroupRoomDetail,
  type GroupRoomMemberId,
  type RuntimeMode,
} from "@t3tools/contracts";
import { AsyncResult } from "effect/reactivity";
import { msg } from "gt-i18n";
import { useMemo, useState } from "react";
import { type StackNavigationProp, useNavigation, useRoute } from "nitro-ui-navigation";
import { Text, View } from "nitro-ui-renderer";

import { m as mNow, useMessages } from "../../i18n/messages.ts";
import type { DetailRoutes } from "../../routes.ts";
import { groupRoomsEnvironment } from "../../state/groupRooms.ts";
import { appAtomRegistry } from "../../state/registry.ts";
import { environmentProjects } from "../../state/threads.ts";
import { Button } from "../../ui/Button.tsx";
import { GroupedSection } from "../../ui/Grouped.tsx";
import { NavigationBar } from "../../ui/NavigationBar.tsx";
import { useTheme } from "../../ui/theme.ts";
import { confirmAction } from "../../ui/uikit.ts";
import { ActionRow, FieldRow, Note, SettingsPage, ToggleRow } from "../settings/controls.tsx";
import { RoomPickerRow, useRoomModelOptions, useRuntimeModeOptions } from "./roomFormHelpers.tsx";

export function GroupRoomSettingsScreen() {
  const m = useMessages();
  const params = useRoute().params as DetailRoutes["GroupRoomSettings"];
  const { environmentId, roomId } = params;
  const detailResult = useAtomValue(
    groupRoomsEnvironment.detail({ environmentId, input: { roomId } }),
  );
  const detail = AsyncResult.getOrElse(detailResult, () => null);
  const isLoading = detail === null && (detailResult._tag === "Initial" || detailResult.waiting);

  if (detail === null) {
    return (
      <View layout={{ flex: 1 }}>
        <NavigationBar title={{ text: m(msg("Group Chat Settings")) }} />
        <SettingsPage lazy>
          <Note tone={isLoading ? undefined : "danger"}>
            {isLoading ? m(msg("Loading settings…")) : m(msg("Group chat not found."))}
          </Note>
        </SettingsPage>
      </View>
    );
  }

  return (
    <GroupRoomSettingsForm key={detail.room.id} environmentId={environmentId} detail={detail} />
  );
}

function GroupRoomSettingsForm(props: {
  readonly environmentId: EnvironmentId;
  readonly detail: GroupRoomDetail;
}) {
  const theme = useTheme();
  const m = useMessages();
  const navigation = useNavigation<StackNavigationProp<DetailRoutes>>();
  const runtimeModeOptions = useRuntimeModeOptions();
  const allProjects = useAtomValue(environmentProjects.projectsAtom);
  const projects = useMemo(
    () =>
      allProjects.filter(
        (project) => project.environmentId === props.environmentId && project.archivedAt == null,
      ),
    [allProjects, props.environmentId],
  );
  const modelOptions = useRoomModelOptions(props.environmentId);

  const initialModelSelection = props.detail.localConfig.modelSelection;
  const initialModelKey = modelSelectionKey(initialModelSelection);
  const availableModelOptions: ReadonlyArray<RoomModelOption> =
    initialModelSelection !== null &&
    !modelOptions.some((option) => option.value === initialModelKey)
      ? [
          {
            value: initialModelKey,
            label: m(msg`${{ model: initialModelSelection.model }} (unavailable)`),
            selection: initialModelSelection,
          },
          ...modelOptions,
        ]
      : modelOptions;

  const [allowAgentToAgent, setAllowAgentToAgent] = useState(props.detail.policy.allowAgentToAgent);
  const [fuseLimit, setFuseLimit] = useState(String(props.detail.policy.maxConsecutiveAgentTurns));
  const [fuseSeed, setFuseSeed] = useState(String(props.detail.policy.maxConsecutiveAgentTurns));
  const [allowDirty, setAllowDirty] = useState(false);
  const [fuseDirty, setFuseDirty] = useState(false);
  const [hostUrl, setHostUrl] = useState(props.detail.room.hostUrl ?? "");
  const [agentHandle, setAgentHandle] = useState(props.detail.room.localAgentHandle);
  const [projectId, setProjectId] = useState<string>(props.detail.localConfig.projectId ?? "");
  const [modelKey, setModelKey] = useState<string>(initialModelKey);
  const [modelDirty, setModelDirty] = useState(false);
  const [runtimeMode, setRuntimeMode] = useState<RuntimeMode>(props.detail.localConfig.runtimeMode);
  const [errorText, setErrorText] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);

  const serverFuseString = String(props.detail.policy.maxConsecutiveAgentTurns);
  if (!fuseDirty && serverFuseString !== fuseSeed) {
    setFuseSeed(serverFuseString);
  }

  const displayedAllowAgentToAgent = allowDirty
    ? allowAgentToAgent
    : props.detail.policy.allowAgentToAgent;
  const displayedFuseLimit = fuseDirty ? fuseLimit : serverFuseString;

  const remoteMembers = props.detail.members.filter(
    (member) => member.id !== props.detail.room.localMemberId,
  );

  const handleSave = async () => {
    setErrorText(null);
    let parsedFuse = props.detail.policy.maxConsecutiveAgentTurns;
    if (fuseDirty) {
      const nextFuse = parseSafetyFuseInput(displayedFuseLimit);
      if (nextFuse === null) {
        setErrorText(
          mNow(
            msg`Safety fuse must be a number between 1 and ${{ max: MAX_GROUP_ROOM_AGENT_TURNS }}.`,
          ),
        );
        return;
      }
      parsedFuse = nextFuse;
    }

    setSaving(true);
    if (allowDirty || fuseDirty) {
      const policyRes = await runAtomCommand(
        appAtomRegistry,
        groupRoomsEnvironment.updatePolicy,
        {
          environmentId: props.environmentId,
          input: {
            roomId: props.detail.room.id,
            policy: {
              ...(allowDirty ? { allowAgentToAgent: displayedAllowAgentToAgent } : {}),
              ...(fuseDirty ? { maxConsecutiveAgentTurns: parsedFuse } : {}),
            },
          },
        },
        { reportFailure: false },
      );
      if (policyRes._tag === "Failure") {
        setSaving(false);
        setErrorText(atomCommandFailureMessage(policyRes, mNow));
        return;
      }
    }

    const trimmedHandle = agentHandle.trim() || props.detail.room.localAgentHandle;
    const trimmedHostUrl = hostUrl.trim() || null;
    const nextProjectId = projectId ? ProjectId.make(projectId) : null;
    const handleChanged = trimmedHandle !== props.detail.room.localAgentHandle;
    const hostUrlChanged =
      props.detail.room.role === "host" && trimmedHostUrl !== props.detail.room.hostUrl;
    const projectChanged = nextProjectId !== props.detail.localConfig.projectId;
    const runtimeModeChanged = runtimeMode !== props.detail.localConfig.runtimeMode;
    const chosenModel =
      availableModelOptions.find((option) => option.value === modelKey)?.selection ?? null;

    if (handleChanged || hostUrlChanged || projectChanged || modelDirty || runtimeModeChanged) {
      const agentRes = await runAtomCommand(
        appAtomRegistry,
        groupRoomsEnvironment.updateLocalAgent,
        {
          environmentId: props.environmentId,
          input: {
            roomId: props.detail.room.id,
            ...(handleChanged ? { agentHandle: trimmedHandle } : {}),
            ...(hostUrlChanged ? { hostUrl: trimmedHostUrl } : {}),
            ...(projectChanged ? { projectId: nextProjectId } : {}),
            ...(modelDirty ? { modelSelection: chosenModel } : {}),
            ...(runtimeModeChanged ? { runtimeMode } : {}),
          },
        },
        { reportFailure: false },
      );
      if (agentRes._tag === "Failure") {
        setSaving(false);
        setErrorText(atomCommandFailureMessage(agentRes, mNow));
        return;
      }
    }

    setSaving(false);
    navigation.goBack();
  };

  const handleRevoke = async (memberId: GroupRoomMemberId, displayName: string) => {
    const confirmed = await confirmAction({
      title: mNow(msg`Remove ${{ name: displayName }}?`),
      message: mNow(msg("They will be disconnected from this group chat and need a new invite.")),
      actionTitle: mNow(msg("Remove")),
      destructive: true,
    });
    if (!confirmed) return;
    setErrorText(null);
    setSaving(true);
    const res = await runAtomCommand(
      appAtomRegistry,
      groupRoomsEnvironment.revokeMember,
      {
        environmentId: props.environmentId,
        input: { roomId: props.detail.room.id, memberId },
      },
      { reportFailure: false },
    );
    setSaving(false);
    if (res._tag === "Failure") {
      setErrorText(atomCommandFailureMessage(res, mNow));
    }
  };

  const handleLeave = async () => {
    const isHost = props.detail.room.role === "host";
    const confirmed = await confirmAction({
      title: isHost ? mNow(msg("Delete group chat?")) : mNow(msg("Leave group chat?")),
      message: isHost
        ? mNow(msg("This removes the room for you and disconnects joined members."))
        : mNow(msg("You will stop receiving messages and need a new invite to rejoin.")),
      actionTitle: isHost ? mNow(msg("Delete Room")) : mNow(msg("Leave Room")),
      destructive: true,
    });
    if (!confirmed) return;

    setErrorText(null);
    setSaving(true);
    const res = await runAtomCommand(
      appAtomRegistry,
      groupRoomsEnvironment.leave,
      {
        environmentId: props.environmentId,
        input: { roomId: props.detail.room.id },
      },
      { reportFailure: false },
    );
    setSaving(false);
    if (res._tag === "Failure") {
      setErrorText(atomCommandFailureMessage(res, mNow));
      return;
    }
    navigation.goBack();
    requestAnimationFrame(() => {
      if (navigation.canGoBack()) navigation.goBack();
    });
  };

  const activeProjectTitle =
    projects.find((project) => project.id === projectId)?.title ?? m(msg("Select a project"));
  const activeModelLabel =
    availableModelOptions.find((option) => option.value === modelKey)?.label ??
    m(msg("Select a model"));
  const activeRuntimeLabel =
    runtimeModeOptions.find((option) => option.value === runtimeMode)?.label ?? runtimeMode;

  return (
    <View layout={{ flex: 1 }}>
      <NavigationBar
        title={{ text: m(msg("Group Chat Settings")) }}
        confirm={{
          label: m(msg("Save")),
          onPress: () => void handleSave(),
          disabled: saving,
          busyLabel: saving ? m(msg("Saving…")) : undefined,
        }}
      />
      <SettingsPage lazy>
        <Note>
          {m(msg("Configure your local agent and loop-safety guardrails for this room."))}
        </Note>

        <GroupedSection key="policy" title={m(msg("Loop-safety policy"))} separated>
          <ToggleRow
            key="allow-a2a"
            title={m(msg("Allow agent-to-agent @mentions"))}
            description={m(
              msg("When enabled, an agent can @mention another agent when it needs a response."),
            )}
            value={displayedAllowAgentToAgent}
            disabled={saving}
            onChange={(checked) => {
              setAllowAgentToAgent(checked);
              setAllowDirty(true);
            }}
          />
          <FieldRow
            key={`fuse:${fuseSeed}`}
            label={m(msg("Safety fuse"))}
            placeholder={String(DEFAULT_GROUP_ROOM_MAX_AGENT_TURNS)}
            defaultValue={fuseSeed}
            verbatim
            disabled={saving}
            onChange={(text) => {
              setFuseLimit(text);
              setFuseDirty(true);
            }}
          />
        </GroupedSection>
        <Note key="fuse-note">
          {m(
            msg`Max consecutive agent turns before pausing (1 to ${{ max: MAX_GROUP_ROOM_AGENT_TURNS }}).`,
          )}
        </Note>

        {props.detail.room.role === "host" ? (
          <GroupedSection
            key="host-url"
            title={m(msg("Advertised host URL"))}
            footer={m(msg("Used when generating new invite codes."))}
          >
            <FieldRow
              key="host-url-field"
              placeholder="https://your-machine.ts.net"
              defaultValue={hostUrl}
              verbatim
              disabled={saving}
              onChange={setHostUrl}
            />
          </GroupedSection>
        ) : null}

        <GroupedSection key="local-agent" title={m(msg("Your local agent"))} separated>
          <FieldRow
            key="agent-handle"
            label={m(msg("Agent @handle"))}
            defaultValue={agentHandle}
            verbatim
            disabled={saving}
            onChange={setAgentHandle}
          />
          {projects.length > 0 ? (
            <RoomPickerRow
              key="project"
              label={m(msg("Local project"))}
              value={activeProjectTitle}
              selectedId={projectId}
              options={projects.map((project) => ({ id: project.id, title: project.title }))}
              disabled={saving}
              onSelect={setProjectId}
            />
          ) : null}
          {availableModelOptions.length > 0 ? (
            <RoomPickerRow
              key="model"
              label={m(msg("Local model"))}
              value={activeModelLabel}
              selectedId={modelKey}
              options={availableModelOptions.map((option) => ({
                id: option.value,
                title: option.label,
              }))}
              disabled={saving}
              onSelect={(next) => {
                setModelKey(next);
                setModelDirty(true);
              }}
            />
          ) : null}
          <RoomPickerRow
            key="approval-mode"
            label={m(msg("Approval mode"))}
            value={activeRuntimeLabel}
            selectedId={runtimeMode}
            options={runtimeModeOptions.map((option) => ({
              id: option.value,
              title: option.label,
            }))}
            disabled={saving}
            onSelect={(id) => setRuntimeMode(id as RuntimeMode)}
          />
        </GroupedSection>

        {props.detail.room.role === "host" && remoteMembers.length > 0 ? (
          <GroupedSection key="members" title={m(msg("Joined members"))} separated>
            {remoteMembers.map((member) => (
              <View
                key={member.id}
                layout={{
                  flexDirection: "row",
                  alignItems: "center",
                  gap: 12,
                  minHeight: 48,
                  paddingLeft: 18,
                  paddingRight: 14,
                  paddingTop: 8,
                  paddingBottom: 8,
                }}
              >
                <View layout={{ flex: 1, gap: 2 }}>
                  <Text fontSize={16} color={theme.foreground} numberOfLines={1}>
                    {member.displayName}
                  </Text>
                  <Text fontSize={13} color={theme.muted} numberOfLines={1}>
                    {member.online ? m(msg("Online")) : m(msg("Offline"))}
                  </Text>
                </View>
                <Button
                  tone="danger"
                  compact
                  disabled={saving}
                  label={m(msg("Remove"))}
                  onPress={() => void handleRevoke(member.id, member.displayName)}
                />
              </View>
            ))}
          </GroupedSection>
        ) : null}

        {errorText !== null ? (
          <Note key="error" tone="danger">
            {errorText}
          </Note>
        ) : null}

        <Button
          key="save"
          tone="primary"
          fullWidth
          disabled={saving}
          label={saving ? m(msg("Saving…")) : m(msg("Save"))}
          onPress={() => void handleSave()}
        />

        <GroupedSection key="danger">
          <ActionRow
            icon={
              props.detail.room.role === "host" ? "trash" : "rectangle.portrait.and.arrow.right"
            }
            title={props.detail.room.role === "host" ? m(msg("Delete Room")) : m(msg("Leave Room"))}
            destructive
            disabled={saving}
            onPress={() => void handleLeave()}
          />
        </GroupedSection>
      </SettingsPage>
    </View>
  );
}
