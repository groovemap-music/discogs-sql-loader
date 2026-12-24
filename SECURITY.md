# Security policy

## Reporting a vulnerability

Report vulnerabilities privately through GitHub security advisories:
use the **Report a vulnerability** button on the repository's **Security** tab
(<https://github.com/groovemap-music/discogs-sql-loader/security/advisories/new>).

Please do not open a public issue, pull request or discussion for a vulnerability, and do not
include real credentials, AMQP URLs, PostgreSQL connection strings or private hostnames in a
report. Describe the affected component, the steps to reproduce it and the impact. We
acknowledge a report within a few days and tell you when a fix is released.

## Scope

This repository owns the Discogs SQL loader: the service that consumes catalog events and
writes the PostgreSQL copy of the Discogs catalog. Report here when the loader leaks a
secret, writes data it should refuse, or weakens a hardening setting in its image or
configuration. Vulnerabilities in another GrooveMap service, or in the shared database schema,
belong to that service's repository.

## Supported versions

Releases are tagged `vMAJOR.MINOR.PATCH` and listed in the [CHANGELOG](CHANGELOG.md). The
project is before 1.0, and only the latest release is supported. A fix ships as a new release,
so upgrade to it and read the changelog's release notes first.
