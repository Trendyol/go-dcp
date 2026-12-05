# Security Policy

## Supported Versions

Security fixes are released on the latest minor version of `go-dcp`. Please upgrade to the most recent release before reporting an issue.

| Version | Supported |
| ------- | --------- |
| Latest `1.x` | Yes |
| Older `1.x` / `0.x` | No |

## Reporting a Vulnerability

**Please do not report security vulnerabilities through public GitHub issues, discussions, or pull requests.**

Report suspected vulnerabilities privately using GitHub's Private Vulnerability Reporting flow:

- Report privately: https://github.com/Trendyol/go-dcp/security/advisories/new
- Published advisories: https://github.com/Trendyol/go-dcp/security/advisories

When submitting a vulnerability report, please include:

- A clear description of the vulnerability and potential impact.
- Steps to reproduce, minimal configuration, or a proof-of-concept test case.
- Affected `go-dcp` version(s), Go version, and Couchbase Server version.
- Any suggested remediation or workaround, if known.

## Coordinated Vulnerability Disclosure Policy

We follow a coordinated vulnerability disclosure process:

- **Acknowledgement:** We aim to acknowledge receipt of a private vulnerability report within **48 hours**.
- **Triage & Assessment:** We aim to provide an initial severity assessment and remediation plan within **7 days**.
- **Fix & Disclosure:** Once a fix is verified, we coordinate a patch release and publish a GitHub Security Advisory within **90 days** of the initial report (or earlier by mutual agreement).
