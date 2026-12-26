# AGENTS.md — Nina.AstroColibri (fork MaximeCe)

Instructions for autonomous coding agents working on this repository.

## Project

N.I.N.A. (Nighttime Imaging 'N' Astronomy) plugin that surfaces Astro-COLIBRI
transient alerts inside NINA. C#, .NET 8 (`net8.0-windows`), single project
`AstroColibri.csproj` + solution `AstroColibri.sln`. Key NuGet dependency:
`NINA.Plugin` 3.2.0.9001. License: MPL-2.0. Upstream:
https://github.com/chrisastrophoto/Nina.AstroColibri — **this fork
(MaximeCe/Nina.AstroColibri) is the only repo agents may push to.**

## Repo layout

- `Astrocolibri.cs` — plugin entry point (MEVX export, `IPluginManifest`).
- `AstrocolibriAPI/` — REST client (`AstroColibriAPI.cs`), event models
  (`AstroColibriEvent.cs`, `AstroColibriEvents.cs`), request/response DTOs.
- `AstrocolibriDockables/` — NINA dockable UI.
- `AstrocolibriOptions/` — plugin options/settings UI.
- `AstrocolibriSequenceItems/` — sequence integration.
- `Properties/` — settings (`Settings.Default` pattern).

## Environment setup

- .NET 8 SDK required. Check `dotnet --version`; if missing, install it
  (e.g. `apt-get install -y dotnet-sdk-8.0` or the dotnet-install script).
- The TFM is `net8.0-windows`. On a Linux build host, build with:
  `dotnet build AstroColibri.sln -p:EnableWindowsTargeting=true`
  (compiles without running; the plugin targets Windows/NINA anyway).
- NuGet restore needs network access to nuget.org.

## Build & test

- Build: `dotnet build AstroColibri.sln -p:EnableWindowsTargeting=true`
- Unit tests: keep new logic (Kafka consumer, format adapter, dedupe, options
  parsing) in classes that do NOT depend on Windows-only or NINA-only types, so
  a test project targeting plain `net8.0` can compile them via linked
  `<Compile Include>` or a shared project and run on Linux. If a test project
  is added, it must build and pass with `dotnet test` on the build host without
  network access to the Astro-COLIBRI broker.
- Integration/smoke tests against the live broker must be opt-in (category
  filter or env-var gate) and skipped gracefully when credentials are absent.

## Code style

- Respect `.editorconfig` and the existing style (4-space indent, Allman
  braces, `ChristophNieswand.NINA.Astrocolibri.*` namespace tree).
- New files: license header consistent with existing files (check
  `LICENSE.txt` / existing headers — MPL-2.0).
- Do not reformat or refactor unrelated code.

## Branch & push conventions

- Work on feature branch `feature/kafka-realtime-alerts` (or the branch named
  in your task card). Commit with clear, imperative messages.
- Push to `origin` = `MaximeCe/Nina.AstroColibri` only. NEVER push to
  `chrisastrophoto/Nina.AstroColibri` (upstream). Never force-push `master`.
- Pull requests target `master` of this fork.

## Secrets — absolute rules

- Astro-COLIBRI broker credentials are NEVER hardcoded, committed, logged, or
  written into test fixtures, docs, or PR descriptions.
- Local/integration tests read them from environment variables `AC_USERNAME`
  and `AC_PASSWORD` only.
- Before finishing, verify: `git diff master..<feature-branch>` contains no
  credential values, and grep the branch for the literal values of the env
  vars returns nothing.

## What NOT to touch

- The existing REST polling path (`AstrocolibriAPI/AstroColibriAPI.cs`
  behavior) must keep working unchanged when selected as alert source.
- NINA core, other plugins, upstream repo.
- `LICENSE.txt`, `CHANGELOG.md` (except adding an entry if the project
  convention requires it).
- Do not invent credentials or broker endpoints beyond
  `broker.astro-colibri.science:9092` (SASL_SSL, SCRAM-SHA-512).

## Key external facts (broker)

- Bootstrap servers: `broker.astro-colibri.science:9092`, `security.protocol=SASL_SSL`,
  `sasl.mechanism=SCRAM-SHA-512`.
- Consumer `group.id` MUST begin with `<your-username>.` (broker ACL).
- Topics: `astrocolibri.all.JSON`, `astrocolibri.all.VOEvent`,
  `astrocolibri.important.JSON`, `astrocolibri.important.VOEvent`,
  `astrocolibri.heartbeat`. 3 partitions each, 24 h retention, at-least-once
  delivery (dedupe on the `dedupe_key` Kafka header).
- Kafka alert JSON format DIFFERS from the REST API response format; an
  explicit adapter is required. Docs: https://astro-colibri.science/brokerdoc
  and https://astro-colibri.science/apidoc
- Reference client behavior: https://github.com/astro-transients/astro-colibri
  (`astrocolibri/consumer.py`).