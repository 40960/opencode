# OpenCode ACP Releases & `agy` Compatibility

This file tracks releases of the **OpenCode ACP** fork (`40960/opencode`, `acp-full-support` branch) separately from upstream `CHANGELOG.md` to avoid merge conflicts when rebasing or syncing with upstream OpenCode releases.

For setup, multi-account profile management, local ACP provider configuration, and OpenChamber integration, see the [Antigravity ACP Guide](../services/site/src/docs/content/antigravity-acp.mdx).

## Versioning Policy

- **Git tag & GitHub Release**: `v<upstream>-acp.<N>` (for example, `v2.5.1-acp.1`). When updating to a new upstream OpenCode release, `<N>` resets to `.1`.
- **Binary version (`opencode --version`)**: `<upstream>+acp.<N>` (for example, `2.5.1+acp.1`, or `2.5.1+acp.staging.<sha>` for staging test builds). Keeping the upstream semver prefix preserves compatibility with OpenChamber version checks.
- **Channel (`OPENCODE_CHANNEL`)**: Release binaries are built with `OPENCODE_CHANNEL=dev` so existing `opencode.db` session history is preserved instead of switching to a separate channel database.

## Release & Compatibility Matrix

| Tag | Upstream Base | Commit | Verified `agy --version` | Verified Environment | Highlights |
| --- | --- | --- | --- | --- | --- |
| `v2.6.4-acp.3` | `v2.6.4` | `226f0bb879` | `1.6.3` | Linux (x86_64) + macOS (arm64) (real isolated `agy 1.6.3` E2E on staging binary `226f0bb879`: managed launch and dummy-plugin isolation with bridged `shell` file read; 3-turn conversation plus real manual compaction retaining synthetic facts with clean post-compaction recall; bridged `skill` and `subagent` returning expected markers via a real child session; same-session ACP-to-native switch to `opencode/deepseek-v4.1-flash-free` answering from prior ACP shell tool history with no schema errors; core 9,410 pass / 341 skip / 0 fail, server 309 pass / 1 skip / 0 fail under repo 30s timeout, protocol 17 pass / 0 fail, 35/35 `bun run check`) | Managed Antigravity ACP isolation and standalone `agy` coexistence (`3fadb39279`, `09e8e5b34d`, `226f0bb879`): deterministic `--agent opencode-acp-<hash>` managed launch with `mainAgent: true`, `inheritMcp: false`, and trimmed native tools; derived isolated account profile linking only `.gemini/antigravity-cli`, keeping project/workspace MCP configs and third-party plugins out of managed sessions; fail-closed support check verified with `agy 1.6.3`. ACP provider parity with ordinary providers (`a7a3515701`, `56e0a7d123`, `9a7675df3e`): portable instruction and skills-catalog parity with refresh after compaction or cwd changes; bridged `skill`, `shell`, `subagent`, and `question` flows; real OpenCode child sessions for bridged subagents; ACP tool-history handoff to native models; consistent output and error mapping. Node runtime and compaction boundary hardening (`9a7675df3e`, `09e8e5b34d`): ACP runtime and managed-agent preparation work under Node without Bun-only globals; manual and automatic compaction reuse or rebuild the ACP session within bounded recovery semantics and preserve durable summaries. |
| `v2.6.4-acp.2` | `v2.6.4` | `22fed67ad9` | `1.5.30` | Linux x64 (real isolated `agy 1.5.30` E2E on `22fed67ad9`: Claude Sonnet 5.5 and Gemini orchestrator replies returned `ACP_E2E_OK` with `error: null`; project-config ACP launch commands blocked while user-config ACP and built-in Antigravity registered, with no env/command leak; core 9,382 pass / 341 skip / 0 fail, server 309 pass / 1 skip / 0 fail, remaining 30 workspace test tasks 8,604 pass / 19 skip / 0 fail, 35/35 `bun run check`, `lint:changed` clean) | Restricted ACP launch configuration trust (`01b5456540`): repository-level `opencode.json(c)` / `.opencode/opencode.json(c)` can no longer define, override, or shadow ACP launch commands or environment while user/system local ACP configs and built-in Antigravity remain supported; external ACP backend discovery, listing, and opening consistently report unavailable models. Added linear `agy 1.5.30` Antigravity quota/usage-limit detection (`06c436577b`, `da01144363`) for third-party and other quota/usage-limit variants (rolling, short usage limits, exhausted quota, AI credits/prepaid balance, including `Third-party quota reached`) and parsed `Resets in` durations into `provider.quota` `retryAfterMs` across session retry, title filtering, compaction, and text generation. Handed ACP tool execution history to native models as context when switching from an ACP model to a native model (`22fed67ad9`) instead of leaking `ACP tool ... result:` assistant text. |
| `v2.6.4-acp.1` | `v2.6.4` | `d28c897440` | `1.5.30` | Linux x64 (real `agy 1.5.30` E2E + live OpenChamber `v2.6.4` ACP verification + 7+1 package full test suite); GitHub Actions prebuilt binaries verified on Linux x64, macOS arm64, Windows x64 | Merged upstream OpenCode `v2.6.4` (`cd605053ab`) including upstream DB migrations; mapped `Permission.CancelledError` to ACP refusal denial; preserved ACP tool-batch split text in the `codemode-agents` fallback path; restored client `experimental.acp` and `SessionRunnerModel` test parity (`d28c897440`). |
| `v2.5.1-acp.1` | `v2.5.1` | `95e6cbe159` | `1.5.30` | Linux x64 (real `agy 1.5.30` E2E + 7-package full test suite); GitHub Actions prebuilt binaries verified on Linux x64, macOS arm64, Windows x64 | Initial `v2.5.1`-based ACP fork release: Antigravity ACP provider with HTTP MCP tool bridge & Code Mode, isolated multi-account profiles, mid-turn steering, Plan mode sync, background work & subagent delegation, config-driven local ACP providers; Web/App external ACP session picker with strict account invalidation (`#13`), plus follow-up new-session external ACP entry, provider recovery, and RTL polish (`4d2e986ac8`); v2 session context hooks on ACP primary turns (`#18`); location-scoped refusal invalidation, retry recovery hardening, and duplicate post-delete KV cleanup (ported from `#12`); equal treatment of ACP models in cold-start and default model selection (`b13c1ac48f`); in-memory credential switch lock scoped by shared `SqlClient` (`95e6cbe159`). |

## Release Artifacts & macOS Gatekeeper Note

Prebuilt single-file CLI binaries are published to [GitHub Releases](https://github.com/40960/opencode/releases) for:

- **Linux x64**: `opencode-acp-<tag>-linux-x64.tar.gz`
- **macOS arm64 (Apple Silicon)**: `opencode-acp-<tag>-darwin-arm64.tar.gz`
- **Windows x64**: `opencode-acp-<tag>-windows-x64.zip`
- **Checksums**: `SHA256SUMS.txt`

macOS binaries are currently unsigned. On first run after extracting, clear the quarantine attribute if Gatekeeper blocks execution:

```bash
xattr -dr com.apple.quarantine ./opencode
chmod +x ./opencode
./opencode --version
```
