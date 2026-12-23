import { createGroupRoomsEnvironmentAtoms } from "@t3tools/client-runtime/state/groupRooms";
import type {
  EnvironmentId,
  GroupRoomDetail,
  GroupRoomId,
  GroupRoomSummary,
} from "@t3tools/contracts";
import { useAtomRefresh, useAtomValue } from "@effect/atom-react";
import { AsyncResult, Atom } from "effect/reactivity";

import { connectionAtomRuntime } from "../connection/runtime";

export const groupRoomsEnvironment = createGroupRoomsEnvironmentAtoms(connectionAtomRuntime);

const idleListAtom = Atom.make(
  AsyncResult.initial<{ readonly rooms: ReadonlyArray<GroupRoomSummary> }>(false),
);
const idleDetailAtom = Atom.make(AsyncResult.initial<GroupRoomDetail>(false));

export function useGroupRoomsList(environmentId: EnvironmentId | null) {
  const listAtom =
    environmentId === null
      ? idleListAtom
      : groupRoomsEnvironment.list({ environmentId, input: {} });

  const listResult = useAtomValue(listAtom);
  const refreshList = useAtomRefresh(listAtom);

  const rooms = AsyncResult.isSuccess(listResult) ? listResult.value.rooms : [];
  return {
    rooms,
    isLoading: AsyncResult.isInitial(listResult) && listResult.waiting,
    refresh: refreshList,
  };
}

export function useGroupRoomDetail(
  environmentId: EnvironmentId | null,
  roomId: GroupRoomId | null,
) {
  const detailAtom =
    environmentId === null || roomId === null
      ? idleDetailAtom
      : groupRoomsEnvironment.detail({ environmentId, input: { roomId } });

  const detailResult = useAtomValue(detailAtom);
  const refreshDetail = useAtomRefresh(detailAtom);

  return {
    detail: AsyncResult.isSuccess(detailResult) ? detailResult.value : null,
    isLoading: AsyncResult.isInitial(detailResult) && detailResult.waiting,
    error: AsyncResult.isFailure(detailResult) ? detailResult.cause : null,
    refresh: refreshDetail,
  };
}
