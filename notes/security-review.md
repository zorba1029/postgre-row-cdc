# Security review (v1.0)

English | [한국어](security-review-kr.md)

| Item | Description |
|---|---|
| Reader | Someone deciding whether to use this engine in production, someone reviewing later changes |
| Purpose | What was verified, what was fixed and what was left for each item of `v1.0-spec.md` 3.6 |
| Date | 2026-12-27. Branch `v1.0-release`, Step 6 |
| How to verify again | `make deny` (dependencies), `make security` (about 2 minutes 20 seconds, its own containers). Both run in CI |

**Summary.** None of the known vulnerabilities affects the way this program is used. Five paths by which a password showed in the output were found and fixed. The admin address opens on an address that other hosts can reach only if that is explicitly allowed, and slow requests or many requests do not affect the pipeline. What was left is in the last section. There has been no review by an outside organisation.

## 1. Results

| Subject | What was verified | What was fixed |
|---|---|---|
| Rust dependencies | `cargo-deny`: 0 known vulnerabilities, 0 yanked versions, crates.io as the only origin, licences within the list in `deny.toml` | Added the CI job `deny` |
| C sources built along with it | Chapter 2 | Replaced OpenSSL 4.1.0 with 4.0.4 |
| Secrets in the repository | `gitleaks` on the 96 commits of all branches: 0 findings. GitHub's secret scanning and push protection are on | None |
| Supply chain of the CI | Two actions (`checkout`, `upload-artifact`), the permission is `contents: read` | Pinned them to commits instead of tags. `cargo-deny` is verified by checksum |
| Admin address | Chapter 3 | Refusal of remote addresses, limits on the number and the duration of connections |
| Exposure of passwords | Chapter 4 | Five paths |
| Identifiers in SQL | With names of schemas, tables and columns that contain quotes, SQL statements, line breaks, tabs and dots, ran the snapshot, the stream, `cdc snapshot` and the comparison on the PostgreSQL sink and on the Kafka sink in both formats. No name was executed as a statement, and the comparison shows 0 differences | None |
| Privileges | Chapter 5 | None |
| `unsafe` | None in the code of the workspace | Set to `forbid`. Code that adds it does not compile |

## 2. C sources built along with it

`cargo-deny` does not know the vulnerabilities of the C sources that crates contain. They are checked by hand for every release.

| Source | Version | Assessment |
|---|---|---|
| OpenSSL (`openssl-src`) | 4.0.4 | Used only for TLS and SCRAM of the Kafka client. It was 4.1.0 before. 4.1.1 (2026-12-01) fixed 16 vulnerabilities, but there is no crate that contains it yet, so it was pinned to 4.0.4, which was released on the same day |
| librdkafka (`rdkafka-sys`) | 2.16.0 | A search found no vulnerabilities of this version itself |

- The 16 that 4.1.1 fixed are defects in ECH, QUIC, servers, CMS, or APIs that are not used. Two of them can affect a client, when DANE or CRL checking is switched on, and this program does not switch them on.
- For the 3 that 4.1.2 (2026-12-22) fixed (`CVE-2026-120664`, `CVE-2026-121481`, `CVE-2026-95690`, all Low), there is no crate that contains the fix. Whether they are also in 4.0.4 was not verified; it is assumed that they are.
- **`cargo update` turns this pin back to 4.1.0.** When changing `Cargo.lock`, check the version of `openssl-src`. When a crate with 4.1.2 or later is released, move to it.
- The advisories were read as summaries and parts of the original texts. The original text of each item was not read to the end.

TLS of the PostgreSQL connections is not OpenSSL but rustls, which `cargo-deny` covers.

## 3. Admin address

`/metrics`, `/status` and `/health` have no authentication and no encryption. They are read-only, and show the names of the slot and the publication, the names of tables, positions, and numbers of rows. They contain no row contents and no passwords.

- For an address that is not a loopback address, the start is refused without `admin.allow_remote = 1`. **Settings of earlier versions that used a remote address have to add this line.**
- Only 32 connections are accepted at a time. Connections beyond that are closed at once. A connection may last up to 10 seconds, and the head of a request may have up to 16 KB.
- In a test that opened 300 connections that do not respond, 268 were turned away and the rest were closed after 10 seconds. Meanwhile memory did not grow by more than 2 MB, and the pipeline kept delivering.
- If someone keeps all 32 connections occupied, `/health` cannot answer either. Open it only in a trusted network.

## 4. Passwords

60 runs were made with `RUST_LOG=trace`, and all of their output was searched for passwords. Besides normal runs they included wrong passwords, connection strings that cannot be parsed, and invalid settings files. The paths below were fixed, and there are now 0 findings.

| Path | What showed |
|---|---|
| `cdc config`, connection strings of another form (`?password=`, `host=… password=…`, a password that contains `/`) | All of it |
| `cdc config`, a value that is not a connection string | All of it |
| Syntax error in the settings file | The line with the error |
| Error in `CDC_KAFKA_CLIENT` | The part after the comma |
| Error in `VERIFIER_KAFKA_CLIENT` | The part after the comma |

The first, third and fourth were found by reading the code, the second and fifth by the check. A Kafka password cannot contain a comma. A password given in an environment variable can be seen by other processes of the same user, so a file (`password_file`) is recommended. A Kafka password can be kept only in the settings file.

## 5. Privileges

The first start, the stream, `cdc snapshot` and the comparison were run with the roles of `operations.md`, chapter 1. The two roles of the source were made to try writing, DDL, reading tables that are not published, reading passwords and files, running programs, creating roles and terminating other connections, and it was verified that all of this is refused. For the role of the sink, owning one database is enough.

## 6. What was left

| Item | Contents |
|---|---|
| Scope of the `REPLICATION` privilege | By PostgreSQL's rules, a role with this privilege can read the changes of all tables of the server from the WAL, and can create slots and so hold the WAL. The restriction by `SELECT` applies to the snapshot only. Handle the passwords of the two roles accordingly |
| Client certificates | Cannot be used for PostgreSQL connections. Only passwords (SCRAM) are used |
| `sslmode=require` | Only encrypts and does not verify the server. In a network that is not trusted, use `verify-full` |
| Stored events | They contain the rows' contents as they are. There is no function to mask or encrypt columns. Access control of the sink takes the place of that of the source |
| Schemas with a dot in their name | Cannot be named with `cdc snapshot SCHEMA.TABLE`. Use `--all` |
