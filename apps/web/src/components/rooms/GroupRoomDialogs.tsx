import {
  buildRoomModelOptions,
  isLoopbackUrl,
  modelSelectionKey,
  parseSafetyFuseInput,
  resolveAdvertisedHostUrl,
  type RoomModelOption,
} from "@t3tools/client-runtime/state/groupRooms";
import {
  DEFAULT_GROUP_ROOM_MAX_AGENT_TURNS,
  MAX_GROUP_ROOM_AGENT_TURNS,
  ProjectId,
  type EnvironmentId,
  type GroupRoomDetail,
  type GroupRoomMemberId,
  type RuntimeMode,
} from "@t3tools/contracts";
import { useAtomValue } from "@effect/atom-react";
import { AsyncResult } from "effect/reactivity";
import * as Cause from "effect/Cause";
import { useGT } from "gt-react";
import { useState } from "react";

import { useProjects } from "../../state/entities";
import { groupRoomsEnvironment } from "../../state/groupRooms";
import {
  environmentProvidersIgnoringCheckedAtAtom,
  environmentServerConfigsAtom,
} from "../../state/server";
import { useAtomCommand } from "../../state/use-atom-command";
import { Button } from "../ui/button";
import {
  Dialog,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogPanel,
  DialogPopup,
  DialogTitle,
} from "../ui/dialog";
import { Input } from "../ui/input";
import { Label } from "../ui/label";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "../ui/select";
import { Switch } from "../ui/switch";

function useRuntimeModeOptions(): ReadonlyArray<{
  readonly value: RuntimeMode;
  readonly label: string;
}> {
  const gt = useGT();
  return [
    { value: "approval-required", label: gt`Approval required (safest)` },
    { value: "auto-accept-edits", label: gt`Auto-accept edits` },
    { value: "auto", label: gt`Auto` },
    { value: "full-access", label: gt`Full access` },
  ];
}

function useAdvertisedHostUrl(environmentId: EnvironmentId): string {
  const configs = useAtomValue(environmentServerConfigsAtom);
  return resolveAdvertisedHostUrl(
    configs.get(environmentId),
    typeof window !== "undefined" ? window.location.origin : "http://127.0.0.1:3773",
  );
}

function useRoomModelOptions(environmentId: EnvironmentId): ReadonlyArray<RoomModelOption> {
  const providers = useAtomValue(environmentProvidersIgnoringCheckedAtAtom(environmentId)) ?? [];
  return buildRoomModelOptions(providers);
}

export interface RoomEnvironmentOption {
  readonly id: EnvironmentId;
  readonly label: string;
}

export function CreateGroupRoomDialog(props: {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
  readonly environmentId: EnvironmentId;
  readonly environmentOptions?: ReadonlyArray<RoomEnvironmentOption>;
  readonly onCreated: (environmentId: EnvironmentId, detail: GroupRoomDetail) => void;
}) {
  const gt = useGT();
  const runtimeModeOptions = useRuntimeModeOptions();
  const [selectedEnvironmentId, setSelectedEnvironmentId] = useState<EnvironmentId | null>(null);
  const environmentOptions = props.environmentOptions ?? [];
  const activeEnvironmentId =
    selectedEnvironmentId &&
    (environmentOptions.length === 0 ||
      environmentOptions.some((option) => option.id === selectedEnvironmentId))
      ? selectedEnvironmentId
      : props.environmentId;
  const projects = useProjects().filter((project) => project.environmentId === activeEnvironmentId);
  const modelOptions = useRoomModelOptions(activeEnvironmentId);
  const advertisedHostUrl = useAdvertisedHostUrl(activeEnvironmentId);
  const createRoom = useAtomCommand(groupRoomsEnvironment.create, { reportFailure: false });

  const [title, setTitle] = useState("");
  const [displayName, setDisplayName] = useState("Maurice");
  const [agentHandle, setAgentHandle] = useState("maurice-agent");
  const [hostUrlOverride, setHostUrlOverride] = useState<string | null>(null);
  const [selectedProjectId, setSelectedProjectId] = useState<string>("");
  const [selectedModelKey, setSelectedModelKey] = useState<string>("");
  const [runtimeMode, setRuntimeMode] = useState<RuntimeMode>("approval-required");
  const [errorText, setErrorText] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);

  const effectiveHostUrl = hostUrlOverride ?? advertisedHostUrl;
  const effectiveProjectId =
    (projects.some((project) => project.id === selectedProjectId) ? selectedProjectId : "") ||
    (projects[0]?.id ?? "");
  const effectiveModelKey =
    (modelOptions.some((option) => option.value === selectedModelKey) ? selectedModelKey : "") ||
    (modelOptions[0]?.value ?? "");
  const loopbackWarning = isLoopbackUrl(effectiveHostUrl);

  const handleSubmit = async () => {
    const trimmedTitle = title.trim();
    const trimmedName = displayName.trim();
    const trimmedHandle = agentHandle.trim();
    if (!trimmedTitle || !trimmedName || !trimmedHandle) {
      setErrorText(gt`Enter a room name, your name, and your agent handle.`);
      return;
    }
    setErrorText(null);
    setSubmitting(true);
    const chosenModel =
      modelOptions.find((option) => option.value === effectiveModelKey)?.selection ?? null;
    const result = await createRoom({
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
    });
    setSubmitting(false);
    if (AsyncResult.isFailure(result)) {
      setErrorText(Cause.pretty(result.cause));
      return;
    }
    setTitle("");
    setSelectedEnvironmentId(null);
    props.onOpenChange(false);
    props.onCreated(activeEnvironmentId, result.value);
  };

  return (
    <Dialog open={props.open} onOpenChange={props.onOpenChange}>
      <DialogPopup>
        <DialogHeader>
          <DialogTitle>{gt`New Group Chat`}</DialogTitle>
          <DialogDescription>
            {gt`Host a shared room in your thread list. Invite your friend so you can chat and @mention each other's agents using your own T3 subscriptions.`}
          </DialogDescription>
        </DialogHeader>
        <DialogPanel>
          <div className="flex flex-col gap-3">
            {environmentOptions.length > 1 ? (
              <div className="flex flex-col gap-1.5">
                <Label>{gt`Environment`}</Label>
                <Select
                  value={activeEnvironmentId}
                  onValueChange={(value) => {
                    if (!value) return;
                    setSelectedEnvironmentId(value as EnvironmentId);
                    setHostUrlOverride(null);
                    setSelectedProjectId("");
                    setSelectedModelKey("");
                  }}
                >
                  <SelectTrigger>
                    <SelectValue />
                  </SelectTrigger>
                  <SelectPopup>
                    {environmentOptions.map((option) => (
                      <SelectItem key={option.id} value={option.id}>
                        {option.label}
                      </SelectItem>
                    ))}
                  </SelectPopup>
                </Select>
              </div>
            ) : null}
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="room-create-title">{gt`Room name`}</Label>
              <Input
                id="room-create-title"
                value={title}
                onChange={(event) => setTitle(event.currentTarget.value)}
                placeholder={gt`Weekend build`}
              />
            </div>
            <div className="grid grid-cols-2 gap-3">
              <div className="flex flex-col gap-1.5">
                <Label htmlFor="room-create-name">{gt`Your name`}</Label>
                <Input
                  id="room-create-name"
                  value={displayName}
                  onChange={(event) => setDisplayName(event.currentTarget.value)}
                  placeholder={gt`Maurice`}
                />
              </div>
              <div className="flex flex-col gap-1.5">
                <Label htmlFor="room-create-handle">{gt`Your agent @handle`}</Label>
                <Input
                  id="room-create-handle"
                  value={agentHandle}
                  onChange={(event) => setAgentHandle(event.currentTarget.value)}
                  placeholder="maurice-agent"
                />
              </div>
            </div>
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="room-create-host-url">{gt`Reachable host URL (for your friend's invite)`}</Label>
              <Input
                id="room-create-host-url"
                dir="ltr"
                value={effectiveHostUrl}
                onChange={(event) => setHostUrlOverride(event.currentTarget.value)}
                placeholder="https://your-machine.ts.net"
              />
              {loopbackWarning ? (
                <p className="text-2xs text-warning-foreground">
                  {gt`Loopback works for local two-instance tests on this machine. For a friend on another computer, use your Tailscale or LAN URL with sharing enabled (you can change this later in Settings).`}
                </p>
              ) : null}
            </div>
            {projects.length > 0 ? (
              <div className="flex flex-col gap-1.5">
                <Label>{gt`Local project for your agent`}</Label>
                <Select
                  value={effectiveProjectId}
                  onValueChange={(value) => setSelectedProjectId(value ?? "")}
                >
                  <SelectTrigger>
                    <SelectValue placeholder={gt`Select a project`} />
                  </SelectTrigger>
                  <SelectPopup>
                    {projects.map((project) => (
                      <SelectItem key={project.id} value={project.id}>
                        {project.title}
                      </SelectItem>
                    ))}
                  </SelectPopup>
                </Select>
              </div>
            ) : null}
            {modelOptions.length > 0 ? (
              <div className="flex flex-col gap-1.5">
                <Label>{gt`Local model for your agent`}</Label>
                <Select
                  value={effectiveModelKey}
                  onValueChange={(value) => setSelectedModelKey(value ?? "")}
                >
                  <SelectTrigger>
                    <SelectValue placeholder={gt`Select a model`} />
                  </SelectTrigger>
                  <SelectPopup>
                    {modelOptions.map((option) => (
                      <SelectItem key={option.value} value={option.value}>
                        {option.label}
                      </SelectItem>
                    ))}
                  </SelectPopup>
                </Select>
              </div>
            ) : null}
            <div className="flex flex-col gap-1.5">
              <Label>{gt`Local agent approval mode`}</Label>
              <Select
                value={runtimeMode}
                onValueChange={(value) => {
                  if (value) setRuntimeMode(value as RuntimeMode);
                }}
              >
                <SelectTrigger>
                  <SelectValue />
                </SelectTrigger>
                <SelectPopup>
                  {runtimeModeOptions.map((option) => (
                    <SelectItem key={option.value} value={option.value}>
                      {option.label}
                    </SelectItem>
                  ))}
                </SelectPopup>
              </Select>
            </div>
            {errorText ? <p className="text-xs text-destructive">{errorText}</p> : null}
          </div>
        </DialogPanel>
        <DialogFooter>
          <Button variant="ghost" onClick={() => props.onOpenChange(false)}>
            {gt`Cancel`}
          </Button>
          <Button disabled={submitting} onClick={() => void handleSubmit()}>
            {submitting ? gt`Creating…` : gt`Create Group Chat`}
          </Button>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}

export function JoinGroupRoomDialog(props: {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
  readonly environmentId: EnvironmentId;
  readonly environmentOptions?: ReadonlyArray<RoomEnvironmentOption>;
  readonly onJoined: (environmentId: EnvironmentId, detail: GroupRoomDetail) => void;
}) {
  const gt = useGT();
  const runtimeModeOptions = useRuntimeModeOptions();
  const [selectedEnvironmentId, setSelectedEnvironmentId] = useState<EnvironmentId | null>(null);
  const environmentOptions = props.environmentOptions ?? [];
  const activeEnvironmentId =
    selectedEnvironmentId &&
    (environmentOptions.length === 0 ||
      environmentOptions.some((option) => option.id === selectedEnvironmentId))
      ? selectedEnvironmentId
      : props.environmentId;
  const projects = useProjects().filter((project) => project.environmentId === activeEnvironmentId);
  const modelOptions = useRoomModelOptions(activeEnvironmentId);
  const joinRoom = useAtomCommand(groupRoomsEnvironment.join, { reportFailure: false });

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
    const trimmedInvite = inviteCode.trim();
    const trimmedName = displayName.trim();
    const trimmedHandle = agentHandle.trim();
    if (!trimmedInvite || !trimmedName || !trimmedHandle) {
      setErrorText(gt`Paste an invite code and enter your name and agent handle.`);
      return;
    }
    setErrorText(null);
    setSubmitting(true);
    const chosenModel =
      modelOptions.find((option) => option.value === effectiveModelKey)?.selection ?? null;
    const result = await joinRoom({
      environmentId: activeEnvironmentId,
      input: {
        inviteCode: trimmedInvite,
        displayName: trimmedName,
        agentHandle: trimmedHandle,
        projectId: effectiveProjectId ? ProjectId.make(effectiveProjectId) : null,
        modelSelection: chosenModel,
        runtimeMode,
      },
    });
    setSubmitting(false);
    if (AsyncResult.isFailure(result)) {
      setErrorText(Cause.pretty(result.cause));
      return;
    }
    setInviteCode("");
    setSelectedEnvironmentId(null);
    props.onOpenChange(false);
    props.onJoined(activeEnvironmentId, result.value);
  };

  return (
    <Dialog open={props.open} onOpenChange={props.onOpenChange}>
      <DialogPopup>
        <DialogHeader>
          <DialogTitle>{gt`Join Group Chat`}</DialogTitle>
          <DialogDescription>
            {gt`Paste your friend's room invite code. Your agent will run locally on your machine using your own T3 subscription.`}
          </DialogDescription>
        </DialogHeader>
        <DialogPanel>
          <div className="flex flex-col gap-3">
            {environmentOptions.length > 1 ? (
              <div className="flex flex-col gap-1.5">
                <Label>{gt`Environment`}</Label>
                <Select
                  value={activeEnvironmentId}
                  onValueChange={(value) => {
                    if (!value) return;
                    setSelectedEnvironmentId(value as EnvironmentId);
                    setSelectedProjectId("");
                    setSelectedModelKey("");
                  }}
                >
                  <SelectTrigger>
                    <SelectValue />
                  </SelectTrigger>
                  <SelectPopup>
                    {environmentOptions.map((option) => (
                      <SelectItem key={option.id} value={option.id}>
                        {option.label}
                      </SelectItem>
                    ))}
                  </SelectPopup>
                </Select>
              </div>
            ) : null}
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="room-join-invite">{gt`Room invite code`}</Label>
              <Input
                id="room-join-invite"
                dir="ltr"
                value={inviteCode}
                onChange={(event) => setInviteCode(event.currentTarget.value)}
                placeholder="t3room:eyJ2Ijox..."
              />
            </div>
            <div className="grid grid-cols-2 gap-3">
              <div className="flex flex-col gap-1.5">
                <Label htmlFor="room-join-name">{gt`Your name`}</Label>
                <Input
                  id="room-join-name"
                  value={displayName}
                  onChange={(event) => setDisplayName(event.currentTarget.value)}
                  placeholder={gt`Alex`}
                />
              </div>
              <div className="flex flex-col gap-1.5">
                <Label htmlFor="room-join-handle">{gt`Your agent @handle`}</Label>
                <Input
                  id="room-join-handle"
                  value={agentHandle}
                  onChange={(event) => setAgentHandle(event.currentTarget.value)}
                  placeholder="alex-agent"
                />
              </div>
            </div>
            {projects.length > 0 ? (
              <div className="flex flex-col gap-1.5">
                <Label>{gt`Local project for your agent`}</Label>
                <Select
                  value={effectiveProjectId}
                  onValueChange={(value) => setSelectedProjectId(value ?? "")}
                >
                  <SelectTrigger>
                    <SelectValue placeholder={gt`Select a project`} />
                  </SelectTrigger>
                  <SelectPopup>
                    {projects.map((project) => (
                      <SelectItem key={project.id} value={project.id}>
                        {project.title}
                      </SelectItem>
                    ))}
                  </SelectPopup>
                </Select>
              </div>
            ) : null}
            {modelOptions.length > 0 ? (
              <div className="flex flex-col gap-1.5">
                <Label>{gt`Local model for your agent`}</Label>
                <Select
                  value={effectiveModelKey}
                  onValueChange={(value) => setSelectedModelKey(value ?? "")}
                >
                  <SelectTrigger>
                    <SelectValue placeholder={gt`Select a model`} />
                  </SelectTrigger>
                  <SelectPopup>
                    {modelOptions.map((option) => (
                      <SelectItem key={option.value} value={option.value}>
                        {option.label}
                      </SelectItem>
                    ))}
                  </SelectPopup>
                </Select>
              </div>
            ) : null}
            <div className="flex flex-col gap-1.5">
              <Label>{gt`Local agent approval mode`}</Label>
              <Select
                value={runtimeMode}
                onValueChange={(value) => {
                  if (value) setRuntimeMode(value as RuntimeMode);
                }}
              >
                <SelectTrigger>
                  <SelectValue />
                </SelectTrigger>
                <SelectPopup>
                  {runtimeModeOptions.map((option) => (
                    <SelectItem key={option.value} value={option.value}>
                      {option.label}
                    </SelectItem>
                  ))}
                </SelectPopup>
              </Select>
            </div>
            {errorText ? <p className="text-xs text-destructive">{errorText}</p> : null}
          </div>
        </DialogPanel>
        <DialogFooter>
          <Button variant="ghost" onClick={() => props.onOpenChange(false)}>
            {gt`Cancel`}
          </Button>
          <Button disabled={submitting} onClick={() => void handleSubmit()}>
            {submitting ? gt`Joining…` : gt`Join Group Chat`}
          </Button>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}

export function GroupRoomSettingsDialog(props: {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
  readonly environmentId: EnvironmentId;
  readonly detail: GroupRoomDetail;
  readonly onLeft: () => void;
}) {
  const gt = useGT();
  const runtimeModeOptions = useRuntimeModeOptions();
  const projects = useProjects().filter((project) => project.environmentId === props.environmentId);
  const modelOptions = useRoomModelOptions(props.environmentId);
  const updatePolicy = useAtomCommand(groupRoomsEnvironment.updatePolicy, { reportFailure: false });
  const updateLocalAgent = useAtomCommand(groupRoomsEnvironment.updateLocalAgent, {
    reportFailure: false,
  });
  const revokeMember = useAtomCommand(groupRoomsEnvironment.revokeMember, { reportFailure: false });
  const leaveRoom = useAtomCommand(groupRoomsEnvironment.leave, { reportFailure: false });

  const initialModelSelection = props.detail.localConfig.modelSelection;
  const initialModelKey = modelSelectionKey(initialModelSelection);
  const availableModelOptions: ReadonlyArray<RoomModelOption> =
    initialModelSelection !== null &&
    !modelOptions.some((option) => option.value === initialModelKey)
      ? [
          {
            value: initialModelKey,
            label: gt`${{ model: initialModelSelection.model }} (unavailable)`,
            selection: initialModelSelection,
          },
          ...modelOptions,
        ]
      : modelOptions;

  const [allowAgentToAgent, setAllowAgentToAgent] = useState(props.detail.policy.allowAgentToAgent);
  const [fuseLimit, setFuseLimit] = useState(String(props.detail.policy.maxConsecutiveAgentTurns));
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

  const displayedAllowAgentToAgent = allowDirty
    ? allowAgentToAgent
    : props.detail.policy.allowAgentToAgent;
  const displayedFuseLimit = fuseDirty
    ? fuseLimit
    : String(props.detail.policy.maxConsecutiveAgentTurns);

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
          gt`Safety fuse must be a number between 1 and ${{ max: MAX_GROUP_ROOM_AGENT_TURNS }}.`,
        );
        return;
      }
      parsedFuse = nextFuse;
    }

    setSaving(true);
    if (allowDirty || fuseDirty) {
      const policyRes = await updatePolicy({
        environmentId: props.environmentId,
        input: {
          roomId: props.detail.room.id,
          policy: {
            ...(allowDirty ? { allowAgentToAgent: displayedAllowAgentToAgent } : {}),
            ...(fuseDirty ? { maxConsecutiveAgentTurns: parsedFuse } : {}),
          },
        },
      });
      if (AsyncResult.isFailure(policyRes)) {
        setSaving(false);
        setErrorText(Cause.pretty(policyRes.cause));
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
      const agentRes = await updateLocalAgent({
        environmentId: props.environmentId,
        input: {
          roomId: props.detail.room.id,
          ...(handleChanged ? { agentHandle: trimmedHandle } : {}),
          ...(hostUrlChanged ? { hostUrl: trimmedHostUrl } : {}),
          ...(projectChanged ? { projectId: nextProjectId } : {}),
          ...(modelDirty ? { modelSelection: chosenModel } : {}),
          ...(runtimeModeChanged ? { runtimeMode } : {}),
        },
      });
      if (AsyncResult.isFailure(agentRes)) {
        setSaving(false);
        setErrorText(Cause.pretty(agentRes.cause));
        return;
      }
    }
    setSaving(false);
    props.onOpenChange(false);
  };

  const handleRevoke = async (memberId: GroupRoomMemberId) => {
    setErrorText(null);
    setSaving(true);
    const res = await revokeMember({
      environmentId: props.environmentId,
      input: { roomId: props.detail.room.id, memberId },
    });
    setSaving(false);
    if (AsyncResult.isFailure(res)) {
      setErrorText(Cause.pretty(res.cause));
    }
  };

  const handleLeave = async () => {
    setErrorText(null);
    setSaving(true);
    const res = await leaveRoom({
      environmentId: props.environmentId,
      input: { roomId: props.detail.room.id },
    });
    setSaving(false);
    if (AsyncResult.isFailure(res)) {
      setErrorText(Cause.pretty(res.cause));
      return;
    }
    props.onOpenChange(false);
    props.onLeft();
  };

  return (
    <Dialog open={props.open} onOpenChange={props.onOpenChange}>
      <DialogPopup>
        <DialogHeader>
          <DialogTitle>{gt`Group Chat Settings`}</DialogTitle>
          <DialogDescription>
            {gt`Configure your local agent and loop-safety guardrails for this room.`}
          </DialogDescription>
        </DialogHeader>
        <DialogPanel>
          <div className="flex flex-col gap-4">
            <div className="flex items-center justify-between gap-3">
              <div className="flex flex-col gap-0.5">
                <Label>{gt`Allow agent-to-agent @mentions`}</Label>
                <p className="text-xs text-muted-foreground">
                  {gt`When enabled, an agent can @mention another agent when it needs a response.`}
                </p>
              </div>
              <Switch
                checked={displayedAllowAgentToAgent}
                onCheckedChange={(checked) => {
                  setAllowAgentToAgent(checked);
                  setAllowDirty(true);
                }}
              />
            </div>

            <div className="flex flex-col gap-1.5">
              <Label htmlFor="room-settings-fuse">
                {gt`Safety fuse (max consecutive agent turns, 1-${{ max: MAX_GROUP_ROOM_AGENT_TURNS }})`}
              </Label>
              <Input
                id="room-settings-fuse"
                type="number"
                min={1}
                max={MAX_GROUP_ROOM_AGENT_TURNS}
                value={displayedFuseLimit}
                onChange={(event) => {
                  setFuseLimit(event.currentTarget.value);
                  setFuseDirty(true);
                }}
                placeholder={String(DEFAULT_GROUP_ROOM_MAX_AGENT_TURNS)}
              />
            </div>

            {props.detail.room.role === "host" ? (
              <div className="flex flex-col gap-1.5">
                <Label htmlFor="room-settings-host-url">{gt`Advertised host URL (for new invites)`}</Label>
                <Input
                  id="room-settings-host-url"
                  dir="ltr"
                  value={hostUrl}
                  onChange={(event) => setHostUrl(event.currentTarget.value)}
                  placeholder="https://your-machine.ts.net"
                />
              </div>
            ) : null}

            <div className="flex flex-col gap-1.5">
              <Label htmlFor="room-settings-handle">{gt`Your agent @handle`}</Label>
              <Input
                id="room-settings-handle"
                value={agentHandle}
                onChange={(event) => setAgentHandle(event.currentTarget.value)}
              />
            </div>

            {projects.length > 0 ? (
              <div className="flex flex-col gap-1.5">
                <Label>{gt`Your local project`}</Label>
                <Select value={projectId} onValueChange={(value) => setProjectId(value ?? "")}>
                  <SelectTrigger>
                    <SelectValue placeholder={gt`Select a project`} />
                  </SelectTrigger>
                  <SelectPopup>
                    {projects.map((project) => (
                      <SelectItem key={project.id} value={project.id}>
                        {project.title}
                      </SelectItem>
                    ))}
                  </SelectPopup>
                </Select>
              </div>
            ) : null}

            {availableModelOptions.length > 0 ? (
              <div className="flex flex-col gap-1.5">
                <Label>{gt`Your local model`}</Label>
                <Select
                  value={modelKey}
                  onValueChange={(value) => {
                    setModelKey(value ?? "");
                    setModelDirty(true);
                  }}
                >
                  <SelectTrigger>
                    <SelectValue placeholder={gt`Select a model`} />
                  </SelectTrigger>
                  <SelectPopup>
                    {availableModelOptions.map((option) => (
                      <SelectItem key={option.value} value={option.value}>
                        {option.label}
                      </SelectItem>
                    ))}
                  </SelectPopup>
                </Select>
              </div>
            ) : null}

            <div className="flex flex-col gap-1.5">
              <Label>{gt`Your local approval mode`}</Label>
              <Select
                value={runtimeMode}
                onValueChange={(value) => {
                  if (value) setRuntimeMode(value as RuntimeMode);
                }}
              >
                <SelectTrigger>
                  <SelectValue />
                </SelectTrigger>
                <SelectPopup>
                  {runtimeModeOptions.map((option) => (
                    <SelectItem key={option.value} value={option.value}>
                      {option.label}
                    </SelectItem>
                  ))}
                </SelectPopup>
              </Select>
            </div>

            {props.detail.room.role === "host" && remoteMembers.length > 0 ? (
              <div className="flex flex-col gap-1.5">
                <Label>{gt`Joined members`}</Label>
                <div className="flex flex-col gap-1.5 rounded-lg border border-border p-2">
                  {remoteMembers.map((member) => (
                    <div
                      key={member.id}
                      className="flex items-center justify-between gap-2 text-xs"
                    >
                      <span className="truncate text-foreground">{member.displayName}</span>
                      <Button
                        size="xs"
                        variant="destructive-outline"
                        disabled={saving}
                        onClick={() => void handleRevoke(member.id)}
                      >
                        {gt`Remove`}
                      </Button>
                    </div>
                  ))}
                </div>
              </div>
            ) : null}

            {errorText ? <p className="text-xs text-destructive">{errorText}</p> : null}
          </div>
        </DialogPanel>
        <DialogFooter>
          <div className="flex w-full items-center justify-between gap-2">
            <Button
              variant="destructive-outline"
              disabled={saving}
              onClick={() => void handleLeave()}
            >
              {props.detail.room.role === "host" ? gt`Delete Room` : gt`Leave Room`}
            </Button>
            <div className="flex items-center gap-2">
              <Button variant="ghost" onClick={() => props.onOpenChange(false)}>
                {gt`Cancel`}
              </Button>
              <Button disabled={saving} onClick={() => void handleSave()}>
                {saving ? gt`Saving…` : gt`Save`}
              </Button>
            </div>
          </div>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}
