# Security policy

## Supported version

Security fixes are applied to the latest revision of the default branch. This
repository is a local reference implementation and does not run a hosted
service.

## Reporting a vulnerability

Please do not open a public issue containing a secret, exploit payload, or
personal data. Use **Security → Advisories → Report a vulnerability** in this
GitHub repository. Private vulnerability reporting must be enabled before the
first public release; it is the supported confidential channel. If that control
is unexpectedly unavailable, open only a minimal issue asking the maintainer to
restore the private channel—do not disclose vulnerability details in the issue.

Include the affected revision, reproduction conditions, impact, and the
smallest safe proof of concept. Reports about the private production system are
out of scope because its code, endpoints, and credentials are not published.

## Credential boundary

The shipped demo is synthetic and makes no network requests. It does not need a
FACEIT token. A future live-source adapter must accept credentials only through
the process environment, must never log them, and must be covered by mocked
network tests before release. Do not commit `.env`, databases, runtime-generated
artifacts, or real source payloads. The reviewed synthetic SVG under
`docs/assets/` is an intentional documentation artifact; it is the only
generated-output exception required by the public-boundary verifier.

## Local trust boundary

Use only paths controlled by the same local operator. JSON content is handled as
bounded, untrusted data, but the input path, database, work directory, and export
root are operator-selected filesystem capabilities—not sandboxed locations. Do
not point them at special files, attacker-swappable paths, an untrusted SQLite
database, or a directory shared with a less-privileged writer while the pipeline
is running. The database retains canonical input revisions for audit, so never
submit credentials, personal data, or other confidential payloads to this
portfolio demo. `status` omits canonical payload bodies, but that is not
encryption or a data-loss-prevention control. Artifact catalog entries must be
relative to the selected workdir; absolute paths, Windows device paths, and UNC
shares are rejected before a checkpoint is opened.
