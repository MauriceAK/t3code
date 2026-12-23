import { useAtomValue } from "@effect/atom-react";
import { isLoopbackUrl } from "@t3tools/client-runtime/state/groupRooms";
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
import {
  RoomPickerRow,
  useAdvertisedHostUrl,
  useRoomModelOptions,
  useRuntimeModeOptions,
} from "./roomFormHelpers.tsx";

export function GroupRoomCreateScreen() {
  const m = useMessages();
  const navigation = useNavigation<StackNavigationProp<TabStackRoutes>>();
  const params = useRoute().params as DetailRoutes["GroupRoomCreate"];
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
  const advertisedHostUrl = useAdvertisedHostUrl(activeEnvironmentId);

  const [title, setTitle] = useState("");
  const [displayName, setDisplayName] = useState("Maurice");
  const [agentHandle, setAgentHandle] = useState("maurice-agent");
  const [hostUrlOverride, setHostUrlOverride] = useState<string | null>(null);
  const [hostUrlSeed, setHostUrlSeed] = useState<string>(advertisedHostUrl);
  const [selectedProjectId, setSelectedProjectId] = useState<string>("");
  const [selectedModelKey, setSelectedModelKey] = useState<string>("");
  const [runtimeMode, setRuntimeMode] = useState<RuntimeMode>("approval-required");
  const [errorText, setErrorText] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);

  // Sync the uncontrolled Host URL field when the server's advertised URL changes before user edits.
  if (hostUrlOverride === null && advertisedHostUrl !== hostUrlSeed) {
    setHostUrlSeed(advertisedHostUrl);
  }

  const effectiveHostUrl = hostUrlOverride ?? advertisedHostUrl;
  const effectiveProjectId =
    (projects.some((project) => project.id === selectedProjectId) ? selectedProjectId : "") ||
    (projects[0]?.id ?? "");
  const effectiveModelKey =
    (modelOptions.some((option) => option.value === selectedModelKey) ? selectedModelKey : "") ||
    (modelOptions[0]?.value ?? "");
  const loopbackWarning = isLoopbackUrl(effectiveHostUrl);

  const handleSubmit = async () => {
    if (activeEnvironmentId === null) {
      setErrorText(mNow(msg("Connect an environment before creating a group chat.")));
      return;
    }
    const trimmedTitle = title.trim();
    const trimmedName = displayName.trim();
    const trimmedHandle = agentHandle.trim();
    if (!trimmedTitle || !trimmedName || !trimmedHandle) {
      setErrorText(mNow(msg("Enter a room name, your name, and your agent handle.")));
      return;
    }
    setErrorText(null);
    setSubmitting(true);
    const chosenModel =
      modelOptions.find((option) => option.value === effectiveModelKey)?.selection ?? null;
    const result = await runAtomCommand(
      appAtomRegistry,
      groupRoomsEnvironment.create,
      {
        environmentId: activeEnvironmentId,
        input: {
          title: trimmedTitle,
          displayName: trimmedName,
          agentHandle: trimmedHandle,
          hostUrl: effectiveHostUrl.trim() || null,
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
    const created = result.value;
    navigation.goBack();
    requestAnimationFrame(() => {
      const firstRoute = navigation.getState().routes[0];
      const nextParams = {
        environmentId: activeEnvironmentId,
        roomId: created.room.id,
        title: created.room.title,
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
        title={{ text: m(msg("New Group Chat")) }}
        confirm={{
          label: m(msg("Create")),
          onPress: () => void handleSubmit(),
          disabled: submitting || activeEnvironmentId === null,
          busyLabel: submitting ? m(msg("Creating…")) : undefined,
        }}
      />
      <SettingsPage lazy>
        <Note>
          {m(
            msg(
              "Host a shared room in your thread list. Invite your friend so you can chat and @mention each other's agents using your own T3 subscriptions.",
            ),
          )}
        </Note>

        {connectedEnvironments.length === 0 ? (
          <Note tone="danger">
            {m(
              msg("No connected environments. Connect an environment first to host a group chat."),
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
                setHostUrlOverride(null);
                setSelectedProjectId("");
                setSelectedModelKey("");
              }}
            />
          </GroupedSection>
        ) : null}

        <GroupedSection key="details" title={m(msg("Room details"))} separated>
          <FieldRow
            key="title"
            label={m(msg("Room name"))}
            placeholder={m(msg("Weekend build"))}
            defaultValue={title}
            disabled={submitting}
            onChange={setTitle}
          />
          <FieldRow
            key="display-name"
            label={m(msg("Your name"))}
            placeholder={m(msg("Maurice"))}
            defaultValue={displayName}
            disabled={submitting}
            onChange={setDisplayName}
          />
          <FieldRow
            key="agent-handle"
            label={m(msg("Agent @handle"))}
            placeholder="maurice-agent"
            defaultValue={agentHandle}
            verbatim
            disabled={submitting}
            onChange={setAgentHandle}
          />
        </GroupedSection>

        <GroupedSection
          key="host-url"
          title={m(msg("Reachable host URL"))}
          footer={
            loopbackWarning
              ? m(
                  msg(
                    "Loopback works for local two-instance tests on this machine. For a friend on another computer, use your Tailscale or LAN URL with sharing enabled (you can change this later in Settings).",
                  ),
                )
              : m(msg("Used in invites shared with friends."))
          }
        >
          <FieldRow
            key={`host:${activeEnvironmentId ?? "none"}:${hostUrlSeed}`}
            placeholder="https://your-machine.ts.net"
            defaultValue={hostUrlSeed}
            verbatim
            disabled={submitting}
            onChange={(text) => setHostUrlOverride(text)}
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
          label={submitting ? m(msg("Creating…")) : m(msg("Create Group Chat"))}
          onPress={() => void handleSubmit()}
        />
      </SettingsPage>
    </View>
  );
}
