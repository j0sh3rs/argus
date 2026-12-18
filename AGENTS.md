# Repository Guidelines

## Project Overview
Helm chart (`charts/argus`) deploying a HolmesGPT-based SRE triage agent for Kubernetes. Alertmanager webhooks go to a small Python forwarder, which asks Holmes to investigate and posts summaries to Discord and/or Slack. It can also propose fixes as GitHub PRs that a human approves from chat. Consumed downstream by nixlab/home-ops via a Flux `HelmRelease`.

No application source tree outside the chart. Only first-party code: `charts/argus/files/forwarder.py`.

## Architecture & Data Flow
```
Alertmanager -> forwarder (aiohttp + discord.py) -> holmes /api/chat (kubectl, logs, Prometheus)
                    |-> Discord webhook / Slack chat.postMessage (per severity)
                    |-> #changelog feed
                    |-> GitHub PR -> approve in chat -> merge -> Flux
                    |-> Hindsight (incident memory recall/retain)
holmes-operator (opt-in subchart) -> ScheduledHealthCheck CRs (proactive cron checks)
```
- **holmes**: subchart `robusta/holmes` (pinned in `Chart.lock`). Read-only RBAC via `templates/holmes-rbac.yaml`. Its own SA is disabled (`createServiceAccount: false`); Argus supplies `argus-holmes-sa`, otherwise k8s toolsets silently break.
- **forwarder**: webhook receiver, fingerprint dedupe, severity filter, Holmes call, sink fan-out, SQLite proposal store (RWO PVC). No cluster RBAC.
- `forwarder.py` is shipped via ConfigMap (`templates/forwarder-configmap.yaml`) and run on `python:3.13-slim`. No image build.
- Alert-tuning skill: `files/skills/alert-tuning/SKILL.md` -> `templates/holmes-skills-configmap.yaml` -> mounted into Holmes through `customSkillPaths`/`additionalVolumes`.

## Key Directories
- `charts/argus/` chart root (`Chart.yaml`, `values.yaml`, `values.schema.json`, `Chart.lock`)
- `charts/argus/templates/` forwarder Deployment/Service/PVC/SA/ConfigMap, Holmes RBAC, skills ConfigMap, `_helpers.tpl`
- `charts/argus/files/` forwarder source and Holmes skills
- Root: `cr.yaml` (chart-releaser config, tags `v{version}`), `renovate.json5`

## Development Commands
```bash
helm dependency build ./charts/argus      # required before lint/template
helm lint ./charts/argus
helm template argus ./charts/argus        # add -f my-values.yaml to test combos
python3 -m py_compile charts/argus/files/forwarder.py
helm upgrade --install argus ./charts/argus -n monitoring -f my-values.yaml
```

## Code Conventions & Common Patterns
- `forwarder.py` is organized by phase banners (`# --- Phase N: ... ---`); grep `^# --- Phase` to orient. Add new features as a new phase section, not new modules.
- Single asyncio loop: aiohttp server, discord.py gateway client and outbound `ClientSession` calls all share it. Never block (use `async`/`await`).
- Graceful per-credential degradation: empty/unset webhook, token or env var makes that sink silently no-op. Read `_resolve_webhook`, `_slack_channel` and the env defaults at the top before assuming a sink is active.
- Env vars configure everything; templates inject them from `values.yaml`.
- Private helpers are `_snake_case`; handlers are `_handle_*`; Hindsight helpers are `_retain_*` / `_recall_*`.
- Credentials are `{name, key}` secretKeyRef pairs in values, never raw values. Contract is in `values.schema.json`; update schema when adding values.
- Slack uses channel IDs, not names (`SLACK_CHANNEL_*`).
- Outbound messages go through `_notify(session, severity, text, components=)`; Discord retry/chunking lives only in `_post_discord`. Hindsight HTTP lives only in `_hindsight_post`. Holmes outcome is the `Investigation(text, ok)` tuple, never a string sentinel.
- Proposal transitions (approve/reject/revise) go only through `_transition_proposal` (atomic pending->processing claim). Proposal lifecycle goes through `_create_proposal` / `_set_proposal_status` (audit trail). REST `POST /proposals/{id}/{approve,reject}` mirrors the Discord buttons; keep both paths in sync.

## Important Files
- `charts/argus/files/forwarder.py`: entry `_main()`, webhook `_handle_webhook`, flow `_triage`, prompt `_build_prompt`
- `charts/argus/values.yaml` / `values.schema.json`: all config surface
- `charts/argus/templates/forwarder-deployment.yaml`: env wiring
- `charts/argus/files/skills/alert-tuning/SKILL.md`: Holmes skill

## Runtime/Tooling Preferences
- Helm 3 plus Python 3.13. No image build, but the forwarder pod installs pip deps at start: an initContainer in `templates/forwarder-deployment.yaml` runs `pip install aiohttp==… discord.py==…` into a shared venv at `/deps/venv`.
- **Changing a pip dependency** touches: `forwarder.pythonDeps` in `values.yaml` (keep the `# renovate: datasource=pypi depName=…` comment above each pin, or the Renovate regex customManager ignores it), the install line in the initContainer, and `values.schema.json` (`pythonDeps`). `ct lint` catches none of these omissions.
- **Holmes subchart** is pinned in `Chart.yaml` and tracked by Renovate's `helmv3` manager. Pin it EXACTLY (no ranges; Renovate won't bump ranges). `Chart.lock` is deliberately not committed (gitignored), so a Renovate bump is a one-file `Chart.yaml` change that `helm dependency build` resolves directly.
- **`forwarder.discordEnabled` must be a literal boolean.** `discordSecret: {}` does not disable Discord (Helm deep-merges).
- **Forwarder Deployment uses `strategy: Recreate`** because of the RWO PVC. Do not change while the PVC exists.
- `forwarder.investigateSeverities` drops other severities before Holmes. `forwarder.repoMappings` maps namespace -> `owner/repo` (`default` is the fallback).
- Release: release-please (`release-please-config.json`, `.release-please-manifest.json`, `.github/workflows/release.yml`). NEVER hand-bump `Chart.yaml` `version`; use conventional commits touching `charts/argus` (`fix:` patch, `feat:` minor, `!` major; `chore:`/`docs:` do not release). Merging the release PR tags `vX.Y.Z`, then the publish job uploads the chart to the release, updates gh-pages (`cr index`, `cr.yaml`) and pushes OCI to ghcr.io. Renovate uses `fix(deps)` commits for chart-affecting bumps (`renovate.json5`). Keep the manifest version equal to the last released tag.

## Testing & QA
Unit tests: `tests/test_forwarder.py` (stdlib `unittest`, fake aiohttp session; needs `aiohttp` importable): `python -m unittest discover tests`. CI (`lint.yml` `unit-tests` job) runs them on PRs touching `charts/argus/**` or `tests/**`. CI: `.github/workflows/lint.yml` (`ct lint` on PRs touching `charts/argus/**`) and `release.yml` (chart-releaser to gh-pages + OCI push to ghcr.io on `main`). Local verification is `helm lint`, `helm template` (try Slack-only, Discord-only, and operator-enabled value combos) and `py_compile` on the forwarder. Real behavior needs a live cluster.
