# Security Policy

## Credential Handling

`ddl-harvester` is designed for automated metadata harvesting in production and enterprise environments:

- **Never commit real `.env` files, `tnsnames.ora`, Oracle wallets (`cwallet.sso`, `ewallet.p12`), `.pgpass`, or Kerberos keytabs.** They are excluded by `.gitignore`.
- Use `--password-env` or `${ENV_VAR}` placeholders in batch manifests rather than inline passwords.
- Grant the crawler a **least-privilege, read-only database account** (metadata catalog SELECT privileges only — no DML/DDL write permissions).
- All logs, error messages, diagnostics, and exported reports automatically scrub embedded URI credentials, Oracle EZConnect passwords, ODBC `Pwd=`, libpq `password=`, and bearer tokens.

## Reporting a Vulnerability

If you discover a security vulnerability in `ddl-harvester`, please report it privately to **mateusz@pierzchala.eu** rather than opening a public issue. Include reproduction steps and affected versions; we will acknowledge receipt within 72 hours.
