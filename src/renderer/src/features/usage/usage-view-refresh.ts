import type { AgentProviderId } from "@openbot/contracts/ipc";

const USAGE_VIEW_REFRESH_MS = 5 * 60_000;

export function createUsageViewRefresh(options: {
  target: () => string | null | undefined;
  refresh: (provider: AgentProviderId) => Promise<void>;
}) {
  const refreshedAt = new Map<string, number>();

  function refresh(provider: AgentProviderId): Promise<void> {
    refreshedAt.set(`${options.target() ?? ""}:${provider}`, Date.now());
    return options.refresh(provider);
  }

  async function view(provider: AgentProviderId): Promise<void> {
    const target = options.target();
    if (!target) return;
    const age = Date.now() - (refreshedAt.get(`${target}:${provider}`) ?? 0);
    if (age >= 0 && age < USAGE_VIEW_REFRESH_MS) return;
    await refresh(provider).catch(() => undefined);
  }

  function viewAll(rows: readonly { provider: AgentProviderId; reportsUsage: boolean }[]): void {
    const providers = new Set(rows.filter((row) => row.reportsUsage).map((row) => row.provider));
    for (const provider of providers) void view(provider);
  }

  return { refresh, view, viewAll };
}
