import type { EnvironmentId, GroupRoomDetail, GroupRoomId } from "@t3tools/contracts";
import { useLocation, useNavigate } from "@tanstack/react-router";
import { useGT } from "gt-react";
import { Link2Icon, PlusIcon, UsersIcon } from "lucide-react";
import { useState } from "react";

import { useGroupRoomsList } from "../../state/groupRooms";
import { cn } from "~/lib/utils";
import { Badge } from "../ui/badge";
import { Button } from "../ui/button";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { useSidebarMobile } from "../ui/sidebar";
import {
  CreateGroupRoomDialog,
  JoinGroupRoomDialog,
  type RoomEnvironmentOption,
} from "./GroupRoomDialogs";

function EnvironmentGroupRoomRows(props: {
  readonly environmentId: EnvironmentId;
  readonly environmentLabel: string | null;
  readonly pathname: string;
  readonly onOpenRoom: (environmentId: EnvironmentId, roomId: GroupRoomId) => void;
}) {
  const gt = useGT();
  const { rooms } = useGroupRoomsList(props.environmentId);
  if (rooms.length === 0) return null;

  return (
    <>
      {rooms.map((room) => {
        const active = props.pathname === `/rooms/${props.environmentId}/${room.id}`;
        return (
          <button
            key={`${props.environmentId}:${room.id}`}
            type="button"
            onClick={() => props.onOpenRoom(props.environmentId, room.id)}
            className={cn(
              "group flex w-full cursor-pointer items-center gap-2 rounded-md px-2 py-1.5 text-left text-xs transition-colors",
              active
                ? "bg-sidebar-row-active text-sidebar-foreground"
                : "text-sidebar-foreground hover:bg-sidebar-row-hover",
            )}
          >
            <span className="relative flex size-4 shrink-0 items-center justify-center text-sidebar-muted-foreground">
              <UsersIcon className="size-3.5" />
              {room.activeAgentCount > 0 ? (
                <span className="absolute -right-0.5 -bottom-0.5 size-1.5 rounded-full bg-info ring-1 ring-sidebar" />
              ) : room.connectionStatus === "disconnected" ? (
                <span className="absolute -right-0.5 -bottom-0.5 size-1.5 rounded-full bg-warning ring-1 ring-sidebar" />
              ) : null}
            </span>
            <span className="flex min-w-0 flex-1 flex-col">
              <span className="flex items-center gap-1.5">
                <span className="truncate font-medium" dir="auto">
                  {room.title}
                </span>
                {props.environmentLabel ? (
                  <span className="shrink-0 truncate text-3xs text-sidebar-muted-foreground">
                    {props.environmentLabel}
                  </span>
                ) : null}
              </span>
              <span className="truncate text-2xs text-sidebar-muted-foreground" dir="auto">
                {room.lastMessagePreview
                  ? `${room.lastMessageSender ?? ""}: ${room.lastMessagePreview}`
                  : `@${room.localAgentHandle}`}
              </span>
            </span>
            {room.pausedByFuse ? (
              <Badge size="sm" variant="warning">
                {gt`Paused`}
              </Badge>
            ) : room.activeAgentCount > 0 ? (
              <Badge size="sm" variant="info">
                {room.activeAgentCount}
              </Badge>
            ) : (
              <span className="shrink-0 text-3xs text-sidebar-muted-foreground">
                {room.memberCount}
              </span>
            )}
          </button>
        );
      })}
    </>
  );
}

export function SidebarGroupRoomsSection(props: {
  readonly defaultEnvironmentId: EnvironmentId | null;
  readonly environmentOptions: ReadonlyArray<RoomEnvironmentOption>;
}) {
  const gt = useGT();
  const navigate = useNavigate();
  const { isMobile, setOpenMobile } = useSidebarMobile();
  const pathname = useLocation({ select: (location) => location.pathname });

  const [createOpen, setCreateOpen] = useState(false);
  const [joinOpen, setJoinOpen] = useState(false);

  const roomPathMatch = /^\/rooms\/([^/]+)\//.exec(pathname);
  const routeRoomEnvironmentId = roomPathMatch?.[1]
    ? (decodeURIComponent(roomPathMatch[1]) as EnvironmentId)
    : null;
  const preferredEnvironmentId = routeRoomEnvironmentId ?? props.defaultEnvironmentId;
  const targetEnvironmentId =
    (preferredEnvironmentId &&
    props.environmentOptions.some((option) => option.id === preferredEnvironmentId)
      ? preferredEnvironmentId
      : null) ??
    props.environmentOptions[0]?.id ??
    null;
  if (targetEnvironmentId === null) return null;

  const showEnvironmentLabels = props.environmentOptions.length > 1;
  const openRoom = (environmentId: EnvironmentId, roomId: GroupRoomId) => {
    if (isMobile) setOpenMobile(false);
    void navigate({
      to: "/rooms/$environmentId/$roomId",
      params: { environmentId, roomId },
    });
  };

  const handleRoomCreatedOrJoined = (environmentId: EnvironmentId, detail: GroupRoomDetail) => {
    openRoom(environmentId, detail.room.id);
  };

  return (
    <div className="mb-2 flex flex-col gap-0.5">
      <div className="flex items-center justify-between px-2 py-1">
        <span className="text-2xs font-medium tracking-wide text-sidebar-muted-foreground uppercase">
          {gt`Group Chats`}
        </span>
        <div className="flex items-center gap-0.5">
          <SharedTooltipTrigger
            label={gt`Join group chat`}
            render={
              <Button
                type="button"
                size="icon-micro"
                variant="ghost-muted"
                aria-label={gt`Join group chat`}
                onClick={() => setJoinOpen(true)}
              >
                <Link2Icon className="size-3.5" />
              </Button>
            }
          />
          <SharedTooltipTrigger
            label={gt`New group chat`}
            render={
              <Button
                type="button"
                size="icon-micro"
                variant="ghost-muted"
                aria-label={gt`New group chat`}
                onClick={() => setCreateOpen(true)}
              >
                <PlusIcon className="size-3.5" />
              </Button>
            }
          />
        </div>
      </div>

      <div className="flex flex-col gap-0.5 px-1">
        {props.environmentOptions.map((option) => (
          <EnvironmentGroupRoomRows
            key={option.id}
            environmentId={option.id}
            environmentLabel={showEnvironmentLabels ? option.label : null}
            pathname={pathname}
            onOpenRoom={openRoom}
          />
        ))}
      </div>

      <CreateGroupRoomDialog
        key={`create-${targetEnvironmentId}`}
        open={createOpen}
        onOpenChange={setCreateOpen}
        environmentId={targetEnvironmentId}
        environmentOptions={props.environmentOptions}
        onCreated={handleRoomCreatedOrJoined}
      />
      <JoinGroupRoomDialog
        key={`join-${targetEnvironmentId}`}
        open={joinOpen}
        onOpenChange={setJoinOpen}
        environmentId={targetEnvironmentId}
        environmentOptions={props.environmentOptions}
        onJoined={handleRoomCreatedOrJoined}
      />
    </div>
  );
}
