# Contributing to carvetrace-sdk-adapter-rocksdb

Thank you for your interest in contributing.

## Prerequisites

- JDK 21
- Maven 3.9+
- (For some repos) Docker for integration tests

## Setup

```bash
git clone git@github.com:aryamind-tech/carvetrace-sdk-adapter-rocksdb.git
cd carvetrace-sdk-adapter-rocksdb
mvn -DskipTests install
```

## Development workflow

1. **Branch naming** : `feature/<short-name>` or `fix/<short-name>`
2. **Commit format** : [Conventional Commits](https://www.conventionalcommits.org/) —
   `feat(scope): ...`, `fix(scope): ...`, `docs(scope): ...`,
   `chore(scope): ...`, `test(scope): ...`.
3. **PR requirements** : passing CI + linked issue / decision context
   for non-trivial changes.

## Code quality

See [`docs/code-quality.md`](https://github.com/aryamind-tech/carvetrace/blob/main/docs/code-quality.md)
in the docs repo for the language-specific tools (Spotless / Checkstyle /
SpotBugs / JaCoCo for Java, ESLint / Prettier / vitest for TS, Clippy /
tarpaulin for Rust, Black / Ruff / coverage.py for Python) and coverage
thresholds.

Every PR must :

- Keep the module's test suite green (`mvn test`)
- Keep formatting clean (`mvn spotless:apply`)
- Add tests for new code / regression tests for bug fixes
- Update [`CHANGELOG.md`](https://github.com/aryamind-tech/carvetrace/blob/main/CHANGELOG.md)
  if the change is user-visible

## Review process

At least one approval, all CI checks green. Solo-dev period (Aryamind
SARL) means Othman is the sole approver until headcount grows.

## Security

Vulnerabilities : see [`SECURITY.md`](SECURITY.md). Email
`security@aryamind.com` for embargoed disclosures.

## License

Contributions are accepted under the repository's existing license
(see [`LICENSE`](LICENSE)). By submitting a contribution, you certify
the [Developer Certificate of Origin v1.1](https://developercertificate.org/).

## See also

- [Roadmap](https://github.com/aryamind-tech/carvetrace/blob/main/ROADMAP.md)
- [Release notes](https://github.com/aryamind-tech/carvetrace/blob/main/RELEASE_NOTES_v0.3.0.md)
- [Architecture rules](https://github.com/aryamind-tech/carvetrace/blob/main/docs/ui-architecture.md)
