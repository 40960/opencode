# Contributing to the OpenCode ACP Fork

Thanks for helping improve the fork! A few simple rules keep PRs easy to review and fast to land.

## Branch roles

- **`acp-full-support-staging`** — default target for all fork PRs. Changes are tested and prebuilt across all 3 platforms here first.
- **`acp-full-support`** — release branch, promoted only from `acp-full-support-staging` after verification. Please do not open PRs directly against it.
- **`dev` / `acp-turn-backend`** — reserved for upstream sync and upstream PR work. Do not target these for fork PRs.

## Keep PRs focused

One logical topic per PR. Smaller, single-purpose PRs are reviewed and merged much faster.

## Review & merge workflow

If your PR's direction is sound and it only needs small follow-up fixes or has minor conflicts, the maintainer keeps your original commit(s), adds a follow-up fix commit on top with a clear summary comment, and merges directly into `acp-full-support-staging`. If you opened the PR against another branch, the maintainer will retarget it to `acp-full-support-staging`.

## Quick checks before opening a PR

Run the unit tests and type check in each package you touched, for example:

```bash
cd packages/core && bun test && bun typecheck
```

If you touched a UI package, also run `bun run lint:changed` from the repository root. Then briefly note in the PR description how you verified the change.
