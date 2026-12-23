import {
  formatGroupRoomPreview,
  type GroupRoomListEntry,
} from "@t3tools/client-runtime/state/groupRooms";
import { themeColorWithAlpha } from "@t3tools/shared/mobileTheme";
import { msg } from "gt-i18n";
import { memo } from "react";
import { Platform } from "nitro-ui-core";
import { Text, View } from "nitro-ui-renderer";

import { useMessages } from "../../i18n/messages.ts";
import { Icon } from "../../ui/Icon.tsx";
import { Pressable } from "../../ui/Pressable.tsx";
import { useTheme } from "../../ui/theme.ts";
import { themeRowStyles } from "../home/ThreadListRow.tsx";

const SIDEBAR_EDGE_INSET = 18.5;
const SIDEBAR_ROW_LAYOUT = { marginLeft: 8, marginRight: 8 } as const;
const CARD_CONTAINER_LAYOUT = {
  flexDirection: "row" as const,
  alignItems: "center" as const,
  gap: 10,
  paddingLeft: 20,
  paddingRight: 20,
  paddingTop: 10,
  paddingBottom: 10,
};
const SIDEBAR_CONTAINER_LAYOUT = {
  ...CARD_CONTAINER_LAYOUT,
  paddingLeft: 12,
  paddingRight: 12,
};
const DIVIDER_LAYOUT = { height: 1, marginLeft: 20 } as const;
const SIDEBAR_ROW_RADIUS = Platform.OS === "android" ? 20 : 12;

export interface GroupRoomsHeaderData {
  readonly count: number;
  readonly canCreateOrJoin: boolean;
  readonly sidebarPane: boolean;
  readonly onJoin: () => void;
  readonly onNew: () => void;
}

export function groupRoomsHeaderEqual(
  left: GroupRoomsHeaderData,
  right: GroupRoomsHeaderData,
): boolean {
  return (
    left.count === right.count &&
    left.canCreateOrJoin === right.canCreateOrJoin &&
    left.sidebarPane === right.sidebarPane
  );
}

/** Section header for Group Chats in HomeScreen with Join and New actions. */
export const GroupRoomsHeader = memo(function GroupRoomsHeader(props: GroupRoomsHeaderData) {
  const theme = useTheme();
  const m = useMessages();
  const sidebarPane = props.sidebarPane;
  const mutedColor = sidebarPane ? theme.drawerForegroundMuted : theme.muted;
  const actionBg = themeColorWithAlpha(
    sidebarPane ? theme.drawerForeground : theme.foreground,
    0.07,
  );
  const actionColor = sidebarPane ? theme.drawerForeground : theme.foreground;

  return (
    <View
      layout={{
        flexDirection: "row",
        alignItems: "center",
        gap: 8,
        minHeight: 36,
        paddingTop: 6,
        paddingBottom: 4,
        paddingLeft: sidebarPane ? SIDEBAR_EDGE_INSET : 20,
        paddingRight: sidebarPane ? SIDEBAR_EDGE_INSET - 4 : 16,
      }}
    >
      <Icon name="person.2" size={14} color={mutedColor} />
      <Text
        fontSize={13}
        fontWeight="medium"
        color={mutedColor}
        numberOfLines={1}
        iosRenderer="core-text"
        layout={{ flex: 1 }}
      >
        {m(msg("Group Chats"))}
      </Text>
      {props.canCreateOrJoin ? (
        <View layout={{ flexDirection: "row", alignItems: "center", gap: 6 }}>
          <Pressable
            onPress={props.onJoin}
            layout={{
              flexDirection: "row",
              alignItems: "center",
              gap: 4,
              height: 28,
              paddingLeft: 10,
              paddingRight: 10,
            }}
            style={{ background: actionBg, cornerRadius: 14 }}
          >
            <Icon name="person.badge.plus" size={12} color={actionColor} />
            <Text fontSize={12} fontWeight="medium" color={actionColor} numberOfLines={1}>
              {m(msg("Join"))}
            </Text>
          </Pressable>
          <Pressable
            onPress={props.onNew}
            layout={{
              flexDirection: "row",
              alignItems: "center",
              gap: 4,
              height: 28,
              paddingLeft: 10,
              paddingRight: 10,
            }}
            style={{ background: actionBg, cornerRadius: 14 }}
          >
            <Icon name="plus" size={12} color={actionColor} />
            <Text fontSize={12} fontWeight="medium" color={actionColor} numberOfLines={1}>
              {m(msg("New"))}
            </Text>
          </Pressable>
        </View>
      ) : null}
    </View>
  );
});

export interface GroupRoomRowData {
  readonly entry: GroupRoomListEntry;
  readonly showEnvironmentLabel: boolean;
  readonly selected: boolean;
  readonly sidebarPane: boolean;
  readonly onPress: () => void;
}

export function groupRoomRowsEqual(left: GroupRoomRowData, right: GroupRoomRowData): boolean {
  const a = left.entry.room;
  const b = right.entry.room;
  return (
    left.entry.environmentId === right.entry.environmentId &&
    left.entry.environmentLabel === right.entry.environmentLabel &&
    left.showEnvironmentLabel === right.showEnvironmentLabel &&
    left.selected === right.selected &&
    left.sidebarPane === right.sidebarPane &&
    a.id === b.id &&
    a.title === b.title &&
    a.role === b.role &&
    a.localAgentHandle === b.localAgentHandle &&
    a.memberCount === b.memberCount &&
    a.activeAgentCount === b.activeAgentCount &&
    a.pausedByFuse === b.pausedByFuse &&
    a.lastMessagePreview === b.lastMessagePreview &&
    a.lastMessageSender === b.lastMessageSender &&
    a.connectionStatus === b.connectionStatus &&
    a.updatedAt === b.updatedAt
  );
}

/** A single Group Chat Room row for HomeScreen's List. */
export const GroupRoomRow = memo(function GroupRoomRow(props: GroupRoomRowData) {
  const theme = useTheme();
  const m = useMessages();
  const { entry, selected, sidebarPane } = props;
  const { room } = entry;
  const rowStyles = themeRowStyles(theme);

  const tone = sidebarPane
    ? selected
      ? rowStyles.sidebarSelectedTone
      : rowStyles.sidebarTone
    : rowStyles.screenTone;

  const isRunning = room.activeAgentCount > 0;
  const isDisconnected = room.role === "joined" && room.connectionStatus !== "connected";
  const dotColor = isRunning
    ? theme.working
    : isDisconnected || room.pausedByFuse
      ? theme.warningForeground
      : null;

  const preview = formatGroupRoomPreview(room);
  const envSuffix =
    props.showEnvironmentLabel && entry.environmentLabel ? entry.environmentLabel : null;

  const badge = room.pausedByFuse
    ? {
        label: m(msg("Paused")),
        fg: tone.status ?? theme.warningForeground,
        bg:
          selected && sidebarPane
            ? themeColorWithAlpha(theme.threadSelectedForeground, 0.18)
            : theme.warningBackground,
      }
    : isRunning
      ? {
          label: m(msg`${{ count: room.activeAgentCount }} active`),
          fg: tone.status ?? theme.working,
          bg:
            selected && sidebarPane
              ? themeColorWithAlpha(theme.threadSelectedForeground, 0.18)
              : themeColorWithAlpha(theme.working, 0.14),
        }
      : {
          label: String(room.memberCount),
          fg: tone.muted,
          bg:
            selected && sidebarPane
              ? themeColorWithAlpha(theme.threadSelectedForeground, 0.14)
              : themeColorWithAlpha(sidebarPane ? theme.drawerForeground : theme.foreground, 0.06),
        };

  const containerStyle = sidebarPane
    ? selected
      ? { background: theme.threadSelected, cornerRadius: SIDEBAR_ROW_RADIUS }
      : { background: theme.drawer, cornerRadius: SIDEBAR_ROW_RADIUS }
    : selected
      ? rowStyles.selectedBg
      : rowStyles.screenBg;

  return (
    <View layout={sidebarPane ? SIDEBAR_ROW_LAYOUT : undefined}>
      <Pressable
        onPress={props.onPress}
        layout={sidebarPane ? SIDEBAR_CONTAINER_LAYOUT : CARD_CONTAINER_LAYOUT}
        style={containerStyle}
      >
        <View
          layout={{
            width: 24,
            height: 24,
            alignItems: "center",
            justifyContent: "center",
          }}
        >
          <Icon name="person.2" size={17} color={tone.status ?? theme.primaryText} />
          {dotColor !== null ? (
            <View
              layout={{
                position: "absolute",
                right: 0,
                bottom: 0,
                width: 8,
                height: 8,
              }}
              style={{
                background: dotColor,
                cornerRadius: 4,
              }}
            />
          ) : null}
        </View>
        <View layout={{ flex: 1, gap: 2 }}>
          <View layout={{ flexDirection: "row", alignItems: "center", gap: 6 }}>
            <Text
              fontSize={16}
              lineHeight={21}
              fontWeight="medium"
              color={tone.foreground}
              numberOfLines={1}
              ellipsizeMode="tail"
              iosRenderer="core-text"
              layout={{ flex: 1 }}
            >
              {room.title}
            </Text>
          </View>
          <View layout={{ flexDirection: "row", alignItems: "center", gap: 6 }}>
            <Text
              fontSize={13}
              lineHeight={17}
              color={tone.muted}
              numberOfLines={1}
              ellipsizeMode="tail"
              iosRenderer="core-text"
              layout={{ flex: 1 }}
            >
              {preview}
            </Text>
            {envSuffix !== null ? (
              <Text
                fontSize={12}
                lineHeight={16}
                color={tone.tertiary}
                numberOfLines={1}
                ellipsizeMode="tail"
                iosRenderer="core-text"
                layout={{ maxWidth: 110, flexShrink: 0 }}
              >
                {envSuffix}
              </Text>
            ) : null}
          </View>
        </View>
        <View
          layout={{
            paddingLeft: 8,
            paddingRight: 8,
            paddingTop: 3,
            paddingBottom: 3,
            flexShrink: 0,
          }}
          style={{ background: badge.bg, cornerRadius: 10 }}
        >
          <Text fontSize={12} fontWeight="medium" color={badge.fg} numberOfLines={1}>
            {badge.label}
          </Text>
        </View>
      </Pressable>
      {sidebarPane ? null : <View layout={DIVIDER_LAYOUT} style={rowStyles.dividerBg} />}
    </View>
  );
});
