# Security

## Reporting a vulnerability

Please do not open a public issue. Use GitHub's private reporting: the tab **Security** of this
repository, **Report a vulnerability**. Say which version (commit) and configuration it concerns
and how to reproduce it. This is a project of one person: there is no guaranteed time of response.

## Supported versions

The newest release only.

## What was checked

`notes/security-review.md` (in Korean) lists what was checked before 1.0, what was fixed and what
is left. The points an operator should know:

- The HTTP pages (`admin.listen`) have no authentication and no encryption. An address that other
  hosts can reach is refused unless `admin.allow_remote = 1`.
- TLS is off unless the connection string asks for it; `sslmode=require` does not check the server,
  `sslmode=verify-full` does.
- The role of the pipeline needs `REPLICATION`, which in PostgreSQL lets it read the changes of every
  table of the server, not only of those that are published.
- Events are stored as they are: whoever may read the sink sees the content of the published tables.
