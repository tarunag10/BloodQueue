# Contributing

```sh
export PATH="$HOME/.blood/bin:$PATH"
export BLOOD_CC="$HOME/.local/clang18/bin/clang"
blood pkg fetch && blood check && blood lint
blood test && blood test --engine native
blood build -o app && bash scripts/smoke.sh ./app
```

- Pure engine code stays free of host effects; CLI, server and UI live in the
  matching modules and tests (`*_tests.blood`).
- `blood check`, `blood lint` (exit 0) and VM + native tests must pass before
  pushing to `main`. Update `CHANGELOG.md` and the README with behaviour changes.
- `blood-lint.json` allows the accepted lint classes; prefer fixing new warnings.
