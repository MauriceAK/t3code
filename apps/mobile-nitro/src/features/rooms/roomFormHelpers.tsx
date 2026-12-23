import { useAtomValue } from "@effect/atom-react";
import {
  buildRoomModelOptions,
  GROUP_ROOM_RUNTIME_MODES,
  resolveAdvertisedHostUrl,
  type RoomModelOption,
} from "@t3tools/client-runtime/state/groupRooms";
import type { EnvironmentId, RuntimeMode, ServerConfig } from "@t3tools/contracts";
import { Atom } from "effect/reactivity";
import { msg } from "gt-i18n";
import { Text, View } from "nitro-ui-renderer";

import { useMessages } from "../../i18n/messages.ts";
import { serverEnvironment } from "../../state/server.ts";
import { Icon } from "../../ui/Icon.tsx";
import { MenuOverlay, type MenuItem } from "../../ui/MenuButton.tsx";
import { useTheme } from "../../ui/theme.ts";

const NO_CONFIG_ATOM = Atom.make<ServerConfig | null>(null).pipe(
  Atom.withLabel("nitro:group-rooms:no-config"),
);

export function useRuntimeModeOptions(): ReadonlyArray<{
  readonly value: RuntimeMode;
  readonly label: string;
}> {
  const m = useMessages();
  return GROUP_ROOM_RUNTIME_MODES.map((value) => {
    switch (value) {
      case "approval-required":
        return { value, label: m(msg("Approval required (safest)")) };
      case "auto-accept-edits":
        return { value, label: m(msg("Auto-accept edits")) };
      case "auto":
        return { value, label: m(msg("Auto")) };
      case "full-access":
        return { value, label: m(msg("Full access")) };
    }
  });
}

export function useRoomServerConfig(environmentId: EnvironmentId | null): ServerConfig | null {
  return useAtomValue(
    environmentId === null ? NO_CONFIG_ATOM : serverEnvironment.configValueAtom(environmentId),
  );
}

export function useRoomModelOptions(
  environmentId: EnvironmentId | null,
): ReadonlyArray<RoomModelOption> {
  const config = useRoomServerConfig(environmentId);
  return buildRoomModelOptions(config?.providers ?? []);
}

export function useAdvertisedHostUrl(environmentId: EnvironmentId | null): string {
  const config = useRoomServerConfig(environmentId);
  return resolveAdvertisedHostUrl(config);
}

/** A grouped form row with a native menu picker laid over it. */
export function RoomPickerRow(props: {
  readonly label: string;
  readonly value: string;
  readonly options: ReadonlyArray<{ readonly id: string; readonly title: string }>;
  readonly selectedId: string;
  readonly disabled?: boolean;
  readonly onSelect: (id: string) => void;
}) {
  const theme = useTheme();
  const disabled = props.disabled === true || props.options.length === 0;
  const items: ReadonlyArray<MenuItem> = props.options.map((option) => ({
    id: option.id,
    title: option.title,
    group: "",
    on: option.id === props.selectedId,
  }));
  return (
    <View
      layout={{
        flexDirection: "row",
        alignItems: "center",
        gap: 12,
        minHeight: 52,
        paddingLeft: 18,
        paddingRight: 18,
        paddingTop: 10,
        paddingBottom: 10,
      }}
      style={{ opacity: disabled ? 0.5 : 1 }}
    >
      <Text fontSize={17} color={theme.foreground} numberOfLines={1} layout={{ flexShrink: 0 }}>
        {props.label}
      </Text>
      <Text
        fontSize={15}
        color={theme.secondary}
        numberOfLines={1}
        ellipsizeMode="tail"
        iosRenderer="label"
        textAlign="end"
        layout={{ flex: 1 }}
      >
        {props.value}
      </Text>
      <Icon name="chevron.down" size={13} color={theme.tertiary} />
      {disabled ? null : (
        <MenuOverlay items={items} onSelect={props.onSelect} accessibilityTitle={props.label} />
      )}
    </View>
  );
}
