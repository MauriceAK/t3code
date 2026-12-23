import { createGroupRoomsEnvironmentAtoms } from "@t3tools/client-runtime/state/groupRooms";

import { connectionAtomRuntime } from "../connection/runtime.ts";

export const groupRoomsEnvironment = createGroupRoomsEnvironmentAtoms(connectionAtomRuntime);
