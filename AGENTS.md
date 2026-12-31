# AGENTS.md

- Toolchain: Blood 0.0.28 (pinned in `package.blood`), Clang 16+.
  `export PATH="$HOME/.blood/bin:$PATH"`.
- Verify: `blood pkg fetch`, `blood check`, `blood lint` (exit 0), `blood test`,
  `blood test --engine native`, `blood build -o app`, `bash scripts/smoke.sh ./app`.
- Layout: pure engine modules in root `*.blood`, `server.blood` routes,
  `web_ui.blood` shell, `*_tests.blood` suites, `bench/` benchmarks.
- Keep the domain deterministic and side-effect free; update `CHANGELOG.md`.
