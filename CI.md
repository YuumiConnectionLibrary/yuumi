# Continuous integration

Workflow: `.github/workflows/ci.yml`.

- Triggers: pushes and pull requests for `master` and `dev`, plus manual dispatch.
- Platforms: `windows-latest`, `ubuntu-latest`, and `macos-latest`.
- Toolchains: latest stable Go and latest stable Python 3 for the report harness.
- Gates: pinned-spec validation, `go vet`, package build, Linux race detector,
  and all 18 client conformance cases.
- Spec pin: `45729f1075ec5afcd9fd811db944385d6672eec3`; changing it requires an explicit
  reviewed workflow edit.
- Cache: disabled until run timings demonstrate a useful target.
- Timeout: 10 minutes for spec validation and 25 minutes per platform cell.
- Artifacts: `report.json`, conformance logs, cleanup diagnostics, toolchain
  versions, and repository commits, retained for 14 days.

Local equivalent from the directory containing all repositories:

```powershell
go -C Yuumi vet ./...
go -C Yuumi build ./...
go -C Yuumi test -race ./... -count=1 -timeout 180s
python yuumi-spec/conformance/harness.py --repositories-root . --spec-sha 45729f1075ec5afcd9fd811db944385d6672eec3 --platform windows --sdk go --stage conformance --output-dir artifacts/go
```

The harness owns and terminates only subprocesses it starts. Test cleanup also
proves that each native endpoint is reusable after completion or failure.
