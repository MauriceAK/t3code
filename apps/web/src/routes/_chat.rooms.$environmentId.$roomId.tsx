import type { EnvironmentId, GroupRoomId } from "@t3tools/contracts";
import { createFileRoute } from "@tanstack/react-router";

import { GroupRoomView } from "../components/rooms/GroupRoomView";

function GroupRoomRouteView() {
  const params = Route.useParams();
  return (
    <GroupRoomView
      key={`${params.environmentId}:${params.roomId}`}
      environmentId={params.environmentId as EnvironmentId}
      roomId={params.roomId as GroupRoomId}
    />
  );
}

export const Route = createFileRoute("/_chat/rooms/$environmentId/$roomId")({
  component: GroupRoomRouteView,
});
