![Baton Logo](./docs/images/baton-logo.png)

#

`baton-snowflake` [![Go Reference](https://pkg.go.dev/badge/github.com/conductorone/baton-snowflake.svg)](https://pkg.go.dev/github.com/conductorone/baton-snowflake) ![ci](https://github.com/conductorone/baton-snowflake/actions/workflows/ci.yaml/badge.svg)

`baton-snowflake` is a connector for Baton built using the [Baton SDK](https://github.com/conductorone/baton-sdk). It
works with Snowflake V6 API.

Check out [Baton](https://github.com/conductorone/baton) to learn more about the project in general.

# Prerequisites

This connector uses
[key-pair authentication](https://docs.snowflake.com/en/developer-guide/sql-api/authenticating#using-key-pair-authentication)
to access the Snowflake API. The process of generating the key pair and then assigning those keys to a user is described
in
[the key-pair authentication documentation](https://docs.snowflake.com/en/user-guide/key-pair-auth).

The connector must be passed both the path to the **UNENCRYPTED PRIVATE KEY in
PEM format** or the raw value by . They can be passed as either CLI
flags or as environment variables via the following variable names:

| As Environment Variables    | As CLI flags              | Description                                      |
|-----------------------------|---------------------------|--------------------------------------------------|
| `BATON_PRIVATE_KEY_PATH`    | `--private-key-path`      | Path to private key                              |
| `BATON_PRIVATE_KEY`         | `--private-key`           | Raw private key value                            |
| `BATON_EXCLUDED_DATABASES`  | `--excluded-databases`    | Database names to skip during sync (repeatable)  |

# Getting Started

Alongside the key pair, you must specify the Snowflake account URL, account identifier, and user identifier using
either environment variables or CLI flags. The process of obtaining the these values is described in
[the account identifiers documentation](https://docs.snowflake.com/en/user-guide/admin-account-identifier).

Connect to Tool in UI under Account Icon on lower right can give you the account identifier.

Use the locator or the hyphenated `<orgname>-<accountname>` form. The period form (`<orgname>.<accountname>`) fails authentication with `JWT token is invalid`.

## Setup script for snowflake api key pair

To execute the setup script needs

- [snowflake-cli](https://docs.snowflake.com/en/developer-guide/snowflake-cli/index)
- [jq](https://stedolan.github.io/jq/)

#### 1. Check connection on CLI [snowflake-cli](https://docs.snowflake.com/en/developer-guide/snowflake-cli/index)

Configure your config.toml file

Example:

```toml
default_connection_name = "myconnection"

[connections]
[connections.myconnection]
account = "YOUR_ACCOUNT"
user = "YOUR_USER"
password = "YOUR_PASSWORD"
```

Check if you can connect to Snowflake

```
snow --config-file ./config.toml sql -q "SHOW DATABASES"
```

---

#### 2. Execute script

Will generate a key pair and assign it to a Snowflake user. The script creates rsa_key.p8 and rsa_key.pub if they do
not exist, then compares the local public key fingerprint against the one Snowflake reports for the user and
exits non-zero if the two differ.

```bash
./scripts/setup.sh YOUR_USER
```

---

## Manual Steps to generate a key pair and assign it to a Snowflake user

See on [Docs](https://docs.snowflake.com/en/user-guide/key-pair-auth)

---

### 1. Login to Snowflake using the Snowflake CLI or any other Snowflake client.

---

#### 1.1 CLI

Install [snowflake-cli](https://docs.snowflake.com/en/developer-guide/snowflake-cli/index)

Configure your config.toml file

Check if you can connect to Snowflake

```
snow --config-file ./config.toml sql -q "SHOW DATABASES"
```

---

### 2. Generate an unencrypted private key

Use the following command

```
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out rsa_key.p8 -nocrypt
```

---

### 3. Generate the public key by referencing the private key.

The following command assumes the private key is unencrypted and contained in the file named rsa_key.p8,
which is what the command in step 2 produces.

```
openssl rsa -in rsa_key.p8 -pubout -out rsa_key.pub
```

---

### 4 Execute an ALTER USER command to assign the public key to a Snowflake user.

User must be ACCOUNTADMIN

```

ALTER USER <SNOWFLAKEUSER> SET RSA_PUBLIC_KEY='MIIBIj...';

```

---

### 5 Verify the public key landed on the Snowflake user

```
DESC USER <SNOWFLAKEUSER>;
SELECT SUBSTR((SELECT "value" FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
  WHERE "property" = 'RSA_PUBLIC_KEY_FP'), LEN('SHA256:') + 1);
```

Then compute the fingerprint locally from the public key file:

```

openssl rsa -pubin -in rsa_key.pub -outform DER | openssl dgst -sha256 -binary | openssl enc -base64

```

Compare both outputs. If both outputs match, the user correctly configured their public key.

The connector computes this fingerprint from the private key itself and sends it in the JWT it signs, so it is not part of the connector's configuration.

### Sync Secrets

To sync secrets the account needs this role
permission https://docs.snowflake.com/en/sql-reference/sql/show-secrets#access-control-requirements

#### Last-used dates for RSA keys and programmatic access tokens (optional)

The connector reads when each RSA public key and programmatic access token was last used from
`SNOWFLAKE.ACCOUNT_USAGE.CREDENTIALS`, once per sync. This requires the `SECURITY_VIEWER` database role:

```sql
GRANT DATABASE ROLE SNOWFLAKE.SECURITY_VIEWER TO ROLE <connector-role>;
```

`SECURITY_VIEWER` is read-only, but it also exposes other security views such as `LOGIN_HISTORY`.
Without it the sync still succeeds and logs one warning; RSA keys and tokens are synced without a
last-used date. Unlike the rest of the sync, this query runs on a warehouse: the connector user's
`DEFAULT_WAREHOUSE`, which the connector role needs `USAGE` on:

```sql
GRANT USAGE ON WAREHOUSE <warehouse> TO ROLE <connector-role>;
```

Without a usable warehouse (no `DEFAULT_WAREHOUSE`, no `USAGE` on it, or a warehouse that is suspended
and not set to `AUTO_RESUME`) the sync also succeeds without last-used dates and logs one warning.
Snowflake can take up to 2 hours to record a credential's latest use. The date a key was set is
reported as the key's creation date.

#### Programmatic access tokens (optional)

The **Programmatic access token** resource type is opt-in. While it is enabled, the connector runs
[`SHOW USER PROGRAMMATIC ACCESS TOKENS`](https://docs.snowflake.com/en/sql-reference/sql/show-user-programmatic-access-tokens)
for every user in the account, including the account-owner user. For another user, Snowflake requires
[`OWNERSHIP` or the `MODIFY PROGRAMMATIC AUTHENTICATION METHODS` privilege](https://docs.snowflake.com/en/user-guide/programmatic-access-tokens#privileges-required-for-programmatic-access-tokens)
on that user. Privileges are per user: a role that does not own a user needs the privilege
[granted](https://docs.snowflake.com/en/sql-reference/sql/grant-privilege) on it explicitly.

```sql
GRANT MODIFY PROGRAMMATIC AUTHENTICATION METHODS ON USER <user> TO ROLE <connector-role>;
```

One missing grant fails the whole sync. This is intentional: a sync that skipped the denied user
would report no tokens for it, and ConductorOne would drop its records of tokens that still work in
Snowflake, losing the ability to revoke them. Grant the privilege on every user, or leave the
resource type disabled.

### License data

The connector can sync a `license` resource that reports the Snowflake edition
(Standard, Enterprise, or Business Critical) and, for single-account
organizations, the account's user count as consumed seats. This resource type is
opt-in and requires connecting with an account that can read organization-level
details (`GLOBALORGADMIN` on the organization account). When that access is not
available, license sync is skipped and the rest of the sync is unaffected.

### Excluding Databases from Sync

Use `--excluded-databases` (or `BATON_EXCLUDED_DATABASES`) to skip one or more databases entirely. Excluded databases and all of their tables are omitted from every sync. Matching is case-insensitive.

**CLI flag** (repeatable):
```bash
baton-snowflake \
  --excluded-databases "MY_INTERNAL_DB" \
  --excluded-databases "ANOTHER_DB"
```

**Environment variable** (comma-separated):
```bash
BATON_EXCLUDED_DATABASES="MY_INTERNAL_DB,ANOTHER_DB" baton-snowflake
```

## brew

```

brew install conductorone/baton/baton conductorone/baton/baton-snowflake

BATON_ACCOUNT_URL=https://abcdsa-abcdsa123.snowflakecomputing.com \
BATON_ACCOUNT_IDENTIFIER=abcdsa-abcdsa123 \
BATON_USER_IDENTIFIER=user1 \
BATON_PRIVATE_KEY_PATH=./my-private-key.pem \
baton-snowflake

baton resources

```

## docker

```

docker run --rm \
-v $(pwd):/out \
-e BATON_ACCOUNT_URL=https://abcdsa-abcdsa123.snowflakecomputing.com \
-e BATON_ACCOUNT_IDENTIFIER=abcdsa-abcdsa123 \
-e BATON_USER_IDENTIFIER=user1 \
-e BATON_PRIVATE_KEY_PATH=/out/my-private-key.pem \
public.ecr.aws/conductorone/baton-snowflake:latest -f "/out/sync.c1z"
docker run --rm -v $(pwd):/out ghcr.io/conductorone/baton:latest -f "/out/sync.c1z" resources

```

## source

```

go install github.com/conductorone/baton/cmd/baton@main
go install github.com/conductorone/baton-snowflake/cmd/baton-snowflake@main

BATON_ACCOUNT_URL=https://abcdsa-abcdsa123.snowflakecomputing.com \
BATON_ACCOUNT_IDENTIFIER=abcdsa-abcdsa123 \
BATON_USER_IDENTIFIER=user1 \
BATON_PRIVATE_KEY_PATH=./my-private-key.pem \
baton-snowflake

baton resources

```

# Data Model

`baton-snowflake` will fetch information about the following Baton resources:

- Users
- Account Roles
- Databases
- Tables
- Integrations
- Licenses (opt-in resource type)
- Secrets and RSA public keys (with `--sync-secrets`)
- Programmatic access tokens (opt-in resource type)

## Provisioning

With `--provisioning`, the connector can:

- Grant and revoke account roles to and from users (`GRANT ROLE` / `REVOKE ROLE`). Account roles cannot be granted to other account roles.
- Create and delete users (account provisioning).
- Run the `enable_user` and `disable_user` actions, which take a `user_id` argument.

Databases are sync-only. To provision access to a database from C1, delegate the database's `owns` entitlement to the `assigned` entitlement of the account role that owns the database. Revoking that access revokes the whole role.

## Users

`baton-snowflake` syncs users via `SHOW USERS`. Users with a Snowflake `TYPE` of `SERVICE`,
`SERVICE_AGENT`, or `LEGACY_SERVICE` are marked as non-human identities (app registrations), since
they authenticate with a self-custodied standing credential the account holds and rotates. `PERSON`
and untyped users carry no non-human-identity tag.

## Integrations

`baton-snowflake` syncs account-level integrations via `SHOW INTEGRATIONS` and marks them as
non-human identities by integration type: EXTERNAL OAUTH security integrations are tagged as app
registrations, while STORAGE and API integrations are tagged as assumable roles (they assume a
cloud IAM role).

`SHOW INTEGRATIONS` returns only the integrations the connector's current role has been granted at
least one privilege on. A role holding `MANAGE GRANTS` (e.g. `ACCOUNTADMIN` or `SECURITYADMIN`)
sees every integration in the account; a more restricted role simply sees a smaller set. No
integrations are returned (and the sync is unaffected) if the role can see none.

# Contributing, Support and Issues

We started Baton because we were tired of taking screenshots and manually building spreadsheets. We welcome
contributions, and ideas, no matter how small -- our goal is to make identity and permissions sprawl less painful for
everyone. If you have questions, problems, or ideas: Please open a GitHub Issue!

See [CONTRIBUTING.md](https://github.com/ConductorOne/baton/blob/main/CONTRIBUTING.md) for more details.

# `baton-snowflake` Command Line Usage

```

baton-snowflake

Usage:
baton-snowflake [flags]
baton-snowflake [command]

Available Commands:
capabilities Get connector capabilities
completion Generate the autocompletion script for the specified shell
help Help about any command

Flags:
--account-identifier string   required: Account Identifier. ($BATON_ACCOUNT_IDENTIFIER)
--account-url string          required: Account URL. ($BATON_ACCOUNT_URL)
--client-id string            The client ID used to authenticate with ConductorOne ($BATON_CLIENT_ID)
--client-secret string        The client secret used to authenticate with ConductorOne ($BATON_CLIENT_SECRET)
--excluded-databases strings  Database names to exclude from sync, case-insensitive. Can be specified multiple times. ($BATON_EXCLUDED_DATABASES)
-f, --file string             The path to the c1z file to sync with ($BATON_FILE) (default "sync.c1z")
-h, --help                    help for baton-snowflake
--issue-credentials           Enable issuing Snowflake programmatic access tokens for existing users. ($BATON_ISSUE_CREDENTIALS)
--log-format string           The output format for logs: json, console ($BATON_LOG_FORMAT) (default "json")
--log-level string            The log level: debug, info, warn, error ($BATON_LOG_LEVEL) (default "info")
--private-key string          Private Key (PEM format). ($BATON_PRIVATE_KEY)
--private-key-path string     Private Key Path. ($BATON_PRIVATE_KEY_PATH)
-p, --provisioning            This must be set in order for provisioning actions to be enabled ($BATON_PROVISIONING)
--skip-full-sync              This must be set to skip a full sync ($BATON_SKIP_FULL_SYNC)
--sync-secrets                Enable synchronization of Snowflake secrets. ($BATON_SYNC_SECRETS)
--ticketing                   This must be set to enable ticketing support ($BATON_TICKETING)
--user-identifier string      required: User Identifier. ($BATON_USER_IDENTIFIER)
-v, --version                 version for baton-snowflake

Use "baton-snowflake [command] --help" for more information about a command.

```
