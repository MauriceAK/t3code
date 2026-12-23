import { useAtomValue } from "@effect/atom-react";
import { atomCommandFailureMessage, runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import { ProjectId, type EnvironmentId, type RuntimeMode } from "@t3tools/contracts";
import { msg } from "gt-i18n";
import { useMemo, useState } from "react";
import { type StackNavigationProp, useNavigation, useRoute } from "nitro-ui-navigation";
import { View } from "nitro-ui-renderer";

import { m as mNow, useMessages } from "../../i18n/messages.ts";
import { selectSplitDetail } from "../../navigation/splitView.ts";
import type { DetailRoutes, TabStackRoutes } from "../../routes.ts";
import { groupRoomsEnvironment } from "../../state/groupRooms.ts";
import { appAtomRegistry } from "../../state/registry.ts";
import { workspaceConnections } from "../../state/threadList.ts";
import { environmentProjects } from "../../state/threads.ts";
import { Button } from "../../ui/Button.tsx";
import { GroupedSection } from "../../ui/Grouped.tsx";
import { NavigationBar } from "../../ui/NavigationBar.tsx";
import { FieldRow, Note, SettingsPage } from "../settings/controls.tsx";
import { RoomPickerRow, useRoomModelOptions, useRuntimeModeOptions } from "./roomFormHelpers.tsx";

export function GroupRoomJoinScreen() {
  const m = useMessages();
  const navigation = useNavigation<StackNavigationProp<TabStackRoutes>>();
  const params = useRoute().params as DetailRoutes["GroupRoomJoin"];
  const runtimeModeOptions = useRuntimeModeOptions();

  const environments = useAtomValue(workspaceConnections.environmentsAtom);
  const connectedEnvironments = useMemo(
    () => environments.filter((entry) => entry.connectionState === "connected"),
    [environments],
  );
  const allProjects = useAtomValue(environmentProjects.projectsAtom);

  const [selectedEnvironmentId, setSelectedEnvironmentId] = useState<EnvironmentId | null>(null);
  const defaultEnvironmentId =
    params?.environmentId !== undefined &&
    connectedEnvironments.some((entry) => entry.environmentId === params.environmentId)
      ? params.environmentId
      : (connectedEnvironments[0]?.environmentId ?? null);
  const activeEnvironmentId =
    selectedEnvironmentId !== null &&
    connectedEnvironments.some((entry) => entry.environmentId === selectedEnvironmentId)
      ? selectedEnvironmentId
      : defaultEnvironmentId;

  const projects = useMemo(
    () =>
      activeEnvironmentId === null
        ? []
        : allProjects.filter(
            (project) =>
              project.environmentId === activeEnvironmentId && project.archivedAt == null,
          ),
    [activeEnvironmentId, allProjects],
  );
  const modelOptions = useRoomModelOptions(activeEnvironmentId);

  const [inviteCode, setInviteCode] = useState("");
  const [displayName, setDisplayName] = useState("Alex");
  const [agentHandle, setAgentHandle] = useState("alex-agent");
  const [selectedProjectId, setSelectedProjectId] = useState<string>("");
  const [selectedModelKey, setSelectedModelKey] = useState<string>("");
  const [runtimeMode, setRuntimeMode] = useState<RuntimeMode>("approval-required");
  const [errorText, setErrorText] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);

  const effectiveProjectId =
    (projects.some((project) => project.id === selectedProjectId) ? selectedProjectId : "") ||
    (projects[0]?.id ?? "");
  const effectiveModelKey =
    (modelOptions.some((option) => option.value === selectedModelKey) ? selectedModelKey : "") ||
    (modelOptions[0]?.value ?? "");

  const handleSubmit = async () => {
    if (activeEnvironmentId === null) {
      setErrorText(mNow(msg("Connect an environment before joining a group chat.")));
      return;
    }
    const trimmedInvite = inviteCode.trim();
    const trimmedName = displayName.trim();
    const trimmedHandle = agentHandle.trim();
    if (!trimmedInvite || !trimmedName || !trimmedHandle) {
      setErrorText(mNow(msg("Paste an invite code and enter your name and agent handle.")));
      return;
    }
    setErrorText(null);
    setSubmitting(true);
    const chosenModel =
      modelOptions.find((option) => option.value === effectiveModelKey)?.selection ?? null;
    const result = await runAtomCommand(
      appAtomRegistry,
      groupRoomsEnvironment.join,
      {
        environmentId: activeEnvironmentId,
        input: {
          inviteCode: trimmedInvite,
          displayName: trimmedName,
          agentHandle: trimmedHandle,
          projectId: effectiveProjectId ? ProjectId.make(effectiveProjectId) : null,
          modelSelection: chosenModel,
          runtimeMode,
        },
      },
      { reportFailure: false },
    );
    setSubmitting(false);
    if (result._tag === "Failure") {
      setErrorText(atomCommandFailureMessage(result, mNow));
      return;
    }
    const joined = result.value;
    navigation.goBack();
    requestAnimationFrame(() => {
      const firstRoute = navigation.getState().routes[0];
      const nextParams = {
        environmentId: activeEnvironmentId,
        roomId: joined.room.id,
        title: joined.room.title,
      };
      if (firstRoute?.name === "Chats") {
        selectSplitDetail<TabStackRoutes, "GroupRoom">(
          navigation,
          "sidebar",
          "GroupRoom",
          nextParams,
        );
      } else {
        navigation.navigate("GroupRoom", nextParams);
      }
    });
  };

  const activeEnvLabel =
    connectedEnvironments.find((entry) => entry.environmentId === activeEnvironmentId)
      ?.environmentLabel ?? "";
  const activeProjectTitle =
    projects.find((project) => project.id === effectiveProjectId)?.title ??
    m(msg("Select a project"));
  const activeModelLabel =
    modelOptions.find((option) => option.value === effectiveModelKey)?.label ??
    m(msg("Select a model"));
  const activeRuntimeLabel =
    runtimeModeOptions.find((option) => option.value === runtimeMode)?.label ?? runtimeMode;

  return (
    <View layout={{ flex: 1 }}>
      <NavigationBar
        title={{ text: m(msg("Join Group Chat")) }}
        confirm={{
          label: m(msg("Join")),
          onPress: () => void handleSubmit(),
          disabled: submitting || activeEnvironmentId === null,
          busyLabel: submitting ? m(msg("Joining…")) : undefined,
        }}
      />
      <SettingsPage lazy>
        <Note>
          {m(
            msg(
              "Paste your friend's room invite code. Your agent will run locally on your machine using your own T3 subscription.",
            ),
          )}
        </Note>

        {connectedEnvironments.length === 0 ? (
          <Note tone="danger">
            {m(
              msg("No connected environments. Connect an environment first to join a group chat."),
            )}
          </Note>
        ) : null}

        {connectedEnvironments.length > 1 ? (
          <GroupedSection key="environment" title={m(msg("Environment"))}>
            <RoomPickerRow
              label={m(msg("Environment"))}
              value={activeEnvLabel}
              selectedId={activeEnvironmentId ?? ""}
              options={connectedEnvironments.map((entry) => ({
                id: entry.environmentId,
                title: entry.environmentLabel,
              }))}
              disabled={submitting}
              onSelect={(id) => {
                setSelectedEnvironmentId(id as EnvironmentId);
                setSelectedProjectId("");
                setSelectedModelKey("");
              }}
            />
          </GroupedSection>
        ) : null}

        <GroupedSection key="invite" title={m(msg("Room invite code"))}>
          <FieldRow
            key="invite-code"
            placeholder="t3room:eyJ2Ijox..."
            defaultValue={inviteCode}
            verbatim
            disabled={submitting}
            onChange={setInviteCode}
          />
        </GroupedSection>

        <GroupedSection key="identity" title={m(msg("Your identity"))} separated>
          <FieldRow
            key="display-name"
            label={m(msg("Your name"))}
            placeholder={m(msg("Alex"))}
            defaultValue={displayName}
            disabled={submitting}
            onChange={setDisplayName}
          />
          <FieldRow
            key="agent-handle"
            label={m(msg("Agent @handle"))}
            placeholder="alex-agent"
            defaultValue={agentHandle}
            verbatim
            disabled={submitting}
            onChange={setAgentHandle}
          />
        </GroupedSection>

        <GroupedSection key="agent-config" title={m(msg("Local agent"))} separated>
          {projects.length > 0 ? (
            <RoomPickerRow
              key="project"
              label={m(msg("Project"))}
              value={activeProjectTitle}
              selectedId={effectiveProjectId}
              options={projects.map((project) => ({ id: project.id, title: project.title }))}
              disabled={submitting}
              onSelect={setSelectedProjectId}
            />
          ) : null}
          {modelOptions.length > 0 ? (
            <RoomPickerRow
              key="model"
              label={m(msg("Model"))}
              value={activeModelLabel}
              selectedId={effectiveModelKey}
              options={modelOptions.map((option) => ({ id: option.value, title: option.label }))}
              disabled={submitting}
              onSelect={setSelectedModelKey}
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
            disabled={submitting}
            onSelect={(id) => setRuntimeMode(id as RuntimeMode)}
          />
        </GroupedSection>

        {errorText !== null ? (
          <Note key="error" tone="danger">
            {errorText}
          </Note>
        ) : null}

        <Button
          key="submit"
          tone="primary"
          fullWidth
          disabled={submitting || activeEnvironmentId === null}
          label={submitting ? m(msg("Joining…")) : m(msg("Join Group Chat"))}
          onPress={() => void handleSubmit()}
        />
      </SettingsPage>
    </View>
  );
}
