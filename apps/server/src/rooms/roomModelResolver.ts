import type { ModelSelection, ServerProvider, ServerProviderModel } from "@t3tools/contracts";

export interface ResolvedRoomModel {
  readonly selection: ModelSelection;
  readonly label: string;
  readonly providerLabel: string;
}

function normalizeQuery(value: string): string {
  return value.trim().toLowerCase().replace(/\s+/g, " ");
}

function modelLabel(provider: ServerProvider, model: ServerProviderModel): string {
  return model.shortName ?? model.name ?? `${provider.instanceId}:${model.slug}`;
}

function providerDisplay(provider: ServerProvider): string {
  return provider.displayName ?? provider.badgeLabel ?? provider.instanceId;
}

function pickDefaultModel(provider: ServerProvider): ServerProviderModel | null {
  return (
    provider.models.find((m) => m.isDefault === true) ??
    provider.models.find((m) => m.isLegacy !== true) ??
    provider.models[0] ??
    null
  );
}

/**
 * Resolves a human-typed model query (e.g. "neon", "opus", "codex", "antigravity-local:gemini-4-neon")
 * against the server's currently available providers. Prefers ready/enabled providers and non-legacy models.
 */
export function resolveModelSelectionFromProviders(
  providers: ReadonlyArray<ServerProvider>,
  rawQuery: string,
): ResolvedRoomModel | null {
  const query = normalizeQuery(rawQuery);
  if (query.length === 0) return null;

  const eligible = providers
    .filter((p) => p.enabled && p.models.length > 0)
    .toSorted((a, b) => Number(b.status === "ready") - Number(a.status === "ready"));

  if (eligible.length === 0) return null;

  const makeResolved = (
    provider: ServerProvider,
    model: ServerProviderModel,
  ): ResolvedRoomModel => ({
    selection: {
      instanceId: provider.instanceId,
      model: model.slug,
    },
    label: modelLabel(provider, model),
    providerLabel: providerDisplay(provider),
  });

  // 1. Exact "instanceId:slug" or "instanceId/slug"
  for (const provider of eligible) {
    const inst = provider.instanceId.toLowerCase();
    for (const model of provider.models) {
      const slug = model.slug.toLowerCase();
      if (query === `${inst}:${slug}` || query === `${inst}/${slug}`) {
        return makeResolved(provider, model);
      }
    }
  }

  // 2. Exact slug, name, shortName, or alias
  for (const provider of eligible) {
    for (const model of provider.models) {
      const candidates = [
        model.slug,
        model.name,
        ...(model.shortName ? [model.shortName] : []),
        ...(model.aliases ?? []),
      ].map((c) => c.toLowerCase());
      if (candidates.includes(query)) {
        return makeResolved(provider, model);
      }
    }
  }

  // 3. Exact provider instanceId, displayName, badgeLabel, or driver -> pick provider's default model
  for (const provider of eligible) {
    const names = [
      provider.instanceId,
      provider.driver,
      ...(provider.displayName ? [provider.displayName] : []),
      ...(provider.badgeLabel ? [provider.badgeLabel] : []),
    ].map((n) => n.toLowerCase());
    if (names.includes(query)) {
      const chosen = pickDefaultModel(provider);
      if (chosen) return makeResolved(provider, chosen);
    }
  }

  // 4. Token / substring match across slug, name, shortName, aliases (prefer non-legacy)
  const tokens = query.split(/[\s/:_-]+/).filter((t) => t.length > 0);
  let best: { score: number; provider: ServerProvider; model: ServerProviderModel } | null = null;
  for (const provider of eligible) {
    const provHaystack = [
      provider.instanceId,
      provider.driver,
      provider.displayName ?? "",
      provider.badgeLabel ?? "",
    ]
      .join(" ")
      .toLowerCase();
    for (const model of provider.models) {
      const modelHaystack = [
        model.slug,
        model.name,
        model.shortName ?? "",
        ...(model.aliases ?? []),
      ]
        .join(" ")
        .toLowerCase();
      const combined = `${provHaystack} ${modelHaystack}`;
      if (!tokens.every((tok) => combined.includes(tok))) continue;
      let score = 0;
      if (provider.status === "ready") score += 100;
      if (model.isLegacy !== true) score += 40;
      if (model.isDefault === true) score += 10;
      if (modelHaystack.includes(query)) score += 30;
      if (model.slug.toLowerCase().includes(query)) score += 20;
      if (best === null || score > best.score) {
        best = { score, provider, model };
      }
    }
  }

  return best ? makeResolved(best.provider, best.model) : null;
}

export function formatAvailableModelsSummary(providers: ReadonlyArray<ServerProvider>): string {
  const ready = providers.filter((p) => p.enabled && p.status === "ready" && p.models.length > 0);
  const list = ready.length > 0 ? ready : providers.filter((p) => p.enabled && p.models.length > 0);
  if (list.length === 0) return "No ready models found on this server.";
  return list
    .map((provider) => {
      const shown = provider.models
        .filter((m) => m.isLegacy !== true)
        .slice(0, 6)
        .map((m) => `\`${m.slug}\``);
      const fallback =
        shown.length > 0 ? shown : provider.models.slice(0, 6).map((m) => `\`${m.slug}\``);
      return `- **${providerDisplay(provider)}** (\`${provider.instanceId}\`): ${fallback.join(", ")}`;
    })
    .join("\n");
}
