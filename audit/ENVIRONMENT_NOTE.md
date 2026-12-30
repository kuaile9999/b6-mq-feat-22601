# Environment & Runtime Disclosure (`b6_mq_feat_22601`)

- **Container target**: `environment/Dockerfile` pins `python:3.11.11-slim` (stdlib only at runtime; optional `pytest==8.3.4` for Harbor runner compatibility).
- **Local verification host**: Verified natively on Android ARM64 `Python 3.14.10` (`docker_available: false`). No Docker build was executed locally.
- **Python 3.11 compatibility proof**: `audit/verify_anticheat.py` parses every `.py` file in the package with `ast.parse(..., feature_version=(3, 11))` and asserts `0` syntax errors.
- **Docker CI automation**: `ci/verify_docker.sh` and `ci/github_actions_verify.yml` execute the full container build, baseline failure check, reference `40/40`, rubric evaluation, 12-mutant suite, and anti-cheat audit on any Linux Docker host or GitHub Actions runner.
- **Workflow template location**: Kept under `ci/github_actions_verify.yml` rather than `.github/workflows/` because the publishing token carries `public_repo` scope without `workflow` scope.
- **Token telemetry**: `token_telemetry: "unavailable_from_local_runner"` (local subagent runner does not expose raw per-turn token counts).
