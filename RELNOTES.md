# Barman release notes

© Copyright EnterpriseDB UK Limited 2024-2026 - All rights reserved.

## 3.21.1 (2026-12-28)

### Bugfixes

- Fix `backup.info` files written by 3.21.0 not being readable by older Barman versions

  Barman 3.21.0 wrote the `whpg_dbid` and `whpg_version` (WarehousePG metadata)
  fields as `None` in every `backup.info` file, including backups of plain PostgreSQL
  servers. Older versions do not know these fields so a backup taken with 3.21.0
  could not be read by them.

  These fields are now only written for WarehousePG backups, so `backup.info`
  files of plain PostgreSQL backups can be read by older versions again.

  Files already written by 3.21.0 are not rewritten on upgrade.

  References: BAR-1682.

- Harden `barman-wal-restore` and `barman-cloud-wal-restore` against an untrusted spool directory

  `barman-wal-restore` and `barman-cloud-wal-restore` used the WAL files found in
  their spool directory without verifying it. The default spool directory,
  `/var/tmp/walrestore`, is in a location shared by all the users of the host, so
  another local user could create it and place forged WAL files in it, which Barman
  would deliver to PostgreSQL as if they had been restored from the archive
  (insecure temporary directory).

  Barman now only uses the spool directory, and only downloads additional WAL files
  to it when `--parallel` is given, if it is a directory, and not a symbolic link,
  owned by the user running the command and not writable by group or others.
  Otherwise, it reports a warning and fetches the requested WAL file as if the spool
  directory was empty, without downloading additional WAL files.

  The spool directory is now created so that only its owner can access it. A spool
  directory created by an earlier version that is writable by group or others, for
  example because of the umask, is not used until its mode is restricted.

  References: BAR-1685.

- Fix `barman list-files --target standalone` never terminating on backups without `end_wal`

  When a backup had no `end_wal`, for example because it failed before
  finishing, `barman list-files --target standalone` kept printing WAL segment
  names indefinitely until the command was interrupted. This happened because
  there was no end boundary to compute the WAL segments required by the backup.

  The command now exits with an error explaining that the backup has no
  `end_wal` and might be incomplete. The other targets (`data`, `wal` and
  `full`) are not affected and keep working for such backups.

  Contribution from @Tyagiquamar.

  References: BAR-1595.

- Harden `barman import-backup` against maliciously crafted tarballs

  `barman import-backup` used some of the metadata found inside the imported
  tarball to build paths in the Barman catalog and WAL archive without
  validating it. A tarball crafted with malicious metadata could make Barman
  read, write or delete files outside of the intended locations (path
  traversal).

  Barman now refuses the tarball, and imports nothing, when:

  - the backup ID in its `backup.info` is different from the one in the
    tarball name;
  - a tablespace OID in its `backup.info` is not an integer;
  - a name in its `xlog.db` is not a WAL file name or contains directories.

  Backups exported by Barman are not affected. A `backup.info` with a
  tablespace OID that is not an integer is now also refused when Barman reads
  it from the catalog, but Barman always writes integers.

  References: BAR-1684.

- Redact connection passwords in JSON output

  `barman -f json` could expose passwords in connection strings, even though
  console output and `barman diagnose` already redacted them. JSON output now
  redacts passwords in both keyword/value connection strings and PostgreSQL
  connection URIs, consistently with those other output formats.

  For example, `password=secret` is shown as `password=*REDACTED*`, and
  `postgresql://user:secret@host/db` is shown as
  `postgresql://user:*REDACTED*@host/db`.

  References: BAR-1683.

- Fix S3 backups failing when using `--sse-customer-key`

  `barman-cloud-backup` failed on S3-compatible stores that require the
  customer-provided encryption key (SSE-C) on every request. The key was sent
  when starting the upload and for each part, but not when finishing it, so
  the store rejected the last step.

  The key is now sent on that step too. WAL archiving was not affected.

  References: BAR-1688.

- Allow S3 credentials restricted to a prefix to pass the bucket check

  The bucket check run by `barman-cloud-check-wal-archive`, and by other commands
  such as `barman-cloud-*` commands with `-t`/`--test` and `barman check` when using
  a cloud storage, uses S3 `HeadBucket`, which requires `s3:ListBucket` on the whole
  bucket. It therefore failed for credentials only allowed to list objects under the
  destination prefix, as is common in buckets shared by several tenants.

  When `HeadBucket` is denied, Barman now lists the destination prefix
  instead, and considers the bucket to exist if that succeeds. If it is
  denied as well, the same permission denied error as before is reported.

  Contribution from @AlessandroZanatta.

  References: BAR-1675.

- Harden the backup synchronization of a passive node against invalid tablespace OIDs

  A passive Barman node did not validate the tablespace OIDs in the metadata of the
  backups sent by the primary node, which are used to build paths. It now refuses to
  synchronize a backup with an OID that is not an integer and reports an error, as it
  already does when reading a `backup.info` file.

  Backups taken by Barman are not affected, as it always writes integers.

  References: BAR-1686.

## 3.21.0 (2026-11-17)

### Notable changes

- Support for WarehousePG

  Barman now supports backing up and restoring WarehousePG instances,
  including backups to cloud object storage.

  Barman detects WarehousePG instances automatically and saves their
  `gp_dbid` and `gp_server_version_num` in the backup metadata, which
  `barman show-backup` displays. The `warehousepg_dbid` configuration option
  is deprecated and no longer has any effect, as Barman now infers the
  database id from the instance it is connected to. It should be removed from
  the configuration.

  WarehousePG stores the data of a tablespace in a directory named after the
  `dbid` of the instance, inside the tablespace location. Barman supports this
  layout in rsync and cloud backups, and `barman restore` and
  `barman-cloud-restore` link the restored tablespaces to that directory.
  Backups and restores of other PostgreSQL instances are not affected.

  Barman also reports the WAL retention setting of WarehousePG 7 in
  `barman show-server`, and concurrent restores that share a tablespace
  location no longer fail.

  The documentation has a new WarehousePG page with the details.

  References: BAR-1634, BAR-1640, BAR-1641, BAR-1643, BAR-1660, BAR-1663.

### Minor changes

- `barman check-backup` now exits with an error for backups waiting for WALs

  Previously, `barman check-backup` exited with `0` and printed nothing when
  the backup was `WAITING_FOR_WALS`, so callers could not tell that the backup
  consistency had not been verified yet.

  The command now prints an error message and exits with code `1` in that
  case. It exits with `0` only for `DONE` backups, and with `1` for `FAILED`
  or `WAITING_FOR_WALS` backups, or when the check could not be performed,
  for example because another process holds the backup lock. The exit codes
  are documented in the command reference.

  **Behavior change**: scripts that run `barman check-backup` and expect `0`
  for backups still waiting for WALs must handle the new exit code. The
  periodic checks run by `barman cron` are not affected.

  References: BAR-1633.

- Add `--remote-barman-path` to `barman-wal-archive` and `barman-wal-restore`

  `barman-wal-archive` and `barman-wal-restore` now accept the
  `--remote-barman-path` option, which sets the directory containing the `barman`
  executable on the Barman server. This allows using the clients when `barman` is
  not in the `PATH`. When it is not set, the clients keep calling `barman` from the
  `PATH`, so existing setups are unaffected.

  References: BAR-1639.

- Fix inactive servers modifying the shared backup catalog

  Barman 3.20.0 allowed `check-backup` and `keep` to run on inactive servers
  (`active = false`), and `delete` was also allowed. That is only safe when the
  inactive server owns its backup catalog. When several Barman installations
  share the same cloud bucket, and an inactive one does not own the catalog,
  these commands could:

  - overwrite the status of a backup in the shared catalog with `check-backup`.
    A check that saw a different set of WAL files could mark a good backup as
    `FAILED` for every installation.
  - write keep annotations to the shared bucket with `keep`.
  - delete a backup that was marked to be kept by the installation that owns
    it with `delete`, as that keep annotation was not taken into account.

  `check-backup`, `keep` and `delete` are now skipped on inactive servers, as
  `check-backup` and `keep` were before 3.20.0. Read-only and diagnostic
  commands, `restore`, `get-wal`, `cloud-wal-restore` and `terminate-process`
  remain available.

  References: BAR-1645.

### Bugfixes

- Fix unrelated directories being included in cloud backups of tablespaces

  When taking a backup to cloud object storage, Barman only intends to back
  up the `PG_<major>_*` directory of each tablespace. However, directories
  inside the tablespace location could still be included in the tablespace backup.
  This caused undesired behaviors, such as when tablespace located inside PGDATA
  would have its contents duplicated in the backup.

  Barman now correctly handles tablespace directories, ensuring that only the
  intended `PG_<major>_*` directories are included in the backup.

  References: BAR-1635.

- Fix WAL existence checks for cloud WAL storage when compression differs

  When WALs are stored in cloud storage, `check-backup`,
  `check-archived-wal-range` and the wait for WALs to be archived (as in
  `switch-wal --archive` and `backup --wait`) looked for each WAL using the
  extension of the `compression` currently configured for the server. WALs
  archived with a different compression, or none, were wrongly reported as
  missing. This happened, for example, when `compression` was changed after
  some WALs had been archived. In the case of `check-backup`, healthy backups
  were marked as `FAILED`.

  These commands now find the WAL regardless of its compression, as
  `barman cloud-wal-restore` already does.

  References: BAR-1628.

- Fix backups to Google Cloud Storage failing on Python 3.14

  When running on Python 3.14, backups to Google Cloud Storage failed as soon
  as Barman started uploading data, even with a single upload job, with the
  error `Backup failed uploading data (Pickling client objects is explicitly
  not supported.)`.

  This happened because Python 3.14 changed the default way subprocesses are
  started on Linux, from `fork` to `forkserver`, which the Google Cloud
  Storage upload code was not compatible with. This issue is now fixed.

  Special thanks to @dpippenger who reported and contributed to this fix in
  the PR #1236.

  References: BAR-1670.

- Fix parallel WAL archiving failing on Python 3.14

  When running on Python 3.14, archiving WAL files in parallel did not work.
  The additional WAL files requested through the `--parallel` option of
  `barman cloud-wal-archive` (or through the `cloud_wal_archive_parallel`
  server option) could not be archived, because the worker processes failed
  to start with a `TypeError` mentioning `CsvOption.__init__()`.

  This happened because Python 3.14 changed how new processes are started on
  Linux, from `fork` to `forkserver`. Barman now explicitly starts the worker
  processes with the `fork` start method, ensuring compatibility with Python 3.14.

  References: BAR-1646.

- Fix Barman not deleting compressed WAL files from cloud storage

  When using the `local-to-cloud` backup method, or the `postgres` backup
  method with `s3://` URLs for `wals_directory`, Barman silently failed to delete
  compressed WAL files from the cloud storage when applying retention policies,
  leaving unneeded files in the storage forever.

  The issue is fixed for WAL files archived after upgrading. WAL files that
  were archived by earlier versions are still recorded without their
  compression in the WAL catalog, so Barman is still unable to delete them.
  Those files have to be removed manually from the cloud storage.

  Note: this bug only affects Barman servers running with backup method `local-to-cloud`
  or `postgres` with `s3://` URLs for `wals_directory`.

  References: BAR-1629.

- Fix delta restore removing unrelated content from tablespace locations

  A delta restore removed everything in a tablespace location that was not part
  of the backup. This included content that belongs to something else, such as the
  directory of the old Postgres major version left in the location by
  `pg_upgrade`.
  Now only the extra files within the backup's own tablespace directory
  (`PG_<major>_<catversion>`) are removed, and any other content in the location
  is kept.

  References: BAR-1637.

- Reject delta restore of cloud backups to a local destination

  When restoring a backup stored in cloud storage to a local destination,
  Barman accepted `--delta-restore` (or `delta-restore` in `recovery_options`)
  without performing an actual delta restore. Delta restores are not possible
  for local restores of cloud backups at the moment.

  `barman restore` now exits with an error in that case, as it already does
  for local restores of incremental, compressed or encrypted backups. Restores
  of cloud backups to a remote destination are not affected.

  If `delta-restore` is set in `recovery_options`, use `--no-delta-restore` to
  restore cloud backups locally.

  References: BAR-1636.

- Fix local restore of cloud backups overwriting backup.info in cloud storage

  When restoring a backup stored in cloud storage to a local directory, Barman
  uploaded a copy of the `backup.info` file back to the bucket, replacing the
  catalog object. As a consequence, `barman restore` required write access to
  the bucket, and restores performed from a second Barman instance reading the
  same catalog would write to the catalog of the primary site.

  Barman now only updates `backup.info` in cloud storage when the backup
  catalog itself is modified. Restores no longer write to the bucket.

  This issue was introduced in Barman 3.19.0.

  References: BAR-1630.

- Fix `FileNotFoundError` traceback printed at exit by `barman-cloud-backup` on Python 3.13+

  On Python 3.13 and later, `barman-cloud-backup` printed a `FileNotFoundError`
  traceback at exit after a successful backup, causing confusion for users. The
  backup itself was not affected. This was caused by a temporary directory being
  removed twice after some behavior changes of Python 3.13.

  This has been fixed, and the traceback is no longer printed.

  Contribution from @Muhtasim-Munif-Fahim.

  References: BAR-1673.

- Resolve backup names for backups in any status

  Backup names given to `barman backup --name` were only resolved for backups
  in `WAITING_FOR_WALS` or `DONE` status. For `STARTED` and `FAILED` backups,
  commands such as `delete`, `show-backup` and `check-backup` failed with
  `Unknown backup`, although `list-backup` showed the name and the same
  commands worked with the backup ID. This made it hard to clean up failed
  backups by name.

  Backup names now resolve for backups in any status, as backup IDs do.
  Commands which require a usable backup, such as `restore`, keep checking
  the backup status and report an error for backups that cannot be used.

  As before, if more than one backup has the same name, commands fail with
  an error listing the IDs of the matching backups, and the backup ID must be
  used instead. This now also takes `STARTED` and `FAILED` backups into
  account, for example when a failed backup is retried using the same name.

  References: BAR-1638.

## 3.20.1 (2026-09-29)

### Bugfixes

- Fix CVE-2026-93853 - privilege escalation issue that could delete unrelated cloud snapshots

  Before deleting a snapshot-based backup, Barman now checks, using
  metadata read directly from the cloud provider rather than from the
  backup catalog, that the snapshot's name (or, for AWS, its `Name` tag)
  matches the naming convention Barman uses for the backup being
  deleted. If it doesn't match, deletion is refused and an error is
  raised instead. A snapshot that cannot be found at all is treated as
  already deleted, with no error raised.

  Previously, Barman trusted the snapshot identifiers recorded in the
  backup catalog (`backup.info`) without further verification. On AWS,
  Azure and Google Cloud alike, anyone able to overwrite that catalog
  object could cause Barman to delete unrelated cloud snapshots --
  including snapshots outside the backup being removed -- using
  Barman's own cloud credentials on the next retention run or manual
  deletion.

  This is a privilege escalation risk specifically where the principal
  able to write the backup catalog is more restricted than Barman's own
  cloud identity (for example, a separate upload or CI principal without
  snapshot-delete permissions), the kind of least-privilege setup that
  is recommended. Deployments using a single, shared identity for both
  are not granted a new capability by this issue, but upgrading is still
  recommended.

  CVE ID: CVE-2026-93853

  References: BAR-1608.

- Fix GCS multipart backup uploads ignoring `STORAGE_EMULATOR_HOST`

  The multipart upload support added for Google Cloud Storage in 3.20.0
  only accounted for a custom `GOOGLE_CLOUD_UNIVERSE_DOMAIN`, ignoring
  `STORAGE_EMULATOR_HOST` and other endpoint overrides such as
  `API_ENDPOINT_OVERRIDE`. As a result, `barman-cloud-backup` against a
  GCS-compatible emulator failed, even though every other GCS operation
  correctly honored the emulator. The multipart upload URL is now
  resolved the same way as every other request made by the GCS client,
  so it respects the configured endpoint.

  References: BAR-1621.

- Fix `barman-cloud-wal-restore` serving an incomplete WAL, or crashing, when both the complete and `.partial` versions exist

  When cloud storage held both a complete WAL file and its `.partial`
  counterpart for the same segment (it happens only with CloudNativePG),
  `barman-cloud-wal-restore` could result in the incomplete `.partial` file being
  restored instead of the complete WAL.

  Also, even when `parallel` was unused, Barman would still attempt to create a spool
  directory, which could fail on a read-only filesystem or in the lack of the
  necessary permissions.

  The complete WAL is now always preferred over its `.partial` counterpart when both
  are present and no attempt is made to create a spool directory unnecessarily.

  NOTE: This behavior is specific to CloudNativePG and does not apply to other cloud
  storage setups.

  References: BAR-1620.

- Fix Azure disk snapshot creation with recent versions of the Azure SDK

  Creating Azure snapshots backups could fail with recent versions of the
  `azure-mgmt-compute` SDK (>= 38.0), which changed its API interface.
  This issue has been addressed to ensure compatibility with the updated SDK.
  Please update your `azure-mgmt-compute` lib to a version >= 38.0 for this release.

  References: BAR-1619.

- Fix `barman-cloud-backup-delete` crashing when deleting GCP snapshot backups

  `barman-cloud-backup-delete` could crash with an `AttributeError` when
  deleting a snapshot backup taken with `--cloud-provider google-cloud-storage`.
  This issue is now fixed.

  References: BAR-1624.

## 3.20.0 (2026-08-27)

### Notable changes

- Barman now requires Python 3.12 or later

  The minimum supported Python version has been raised to 3.12. Installations
  running on Python 3.8, 3.9, 3.10, or 3.11 must upgrade their Python
  interpreter before upgrading Barman.

  References: BAR-1332.

- Add support for AWS S3 SSE-C (Server-Side Encryption with Customer Keys)

  Barman now supports SSE-C (Server-Side Encryption with Customer-Provided Keys)
  for AWS S3. The `--sse-customer-key` option is available across all backup, restore,
  and WAL management `barman-cloud-*` commands. The key is supplied as a `file://` URI
  pointing to a file containing a base64-encoded 256-bit (32-byte) key
  (e.g. `file:///etc/barman/sse-c.b64`). SSE-C cannot be used together with
  `--encryption` or `--sse-kms-key-id`. The equivalent server configuration parameter
  `aws_sse_customer_key` is also supported when using `backup_method = local-to-cloud`
  or `postgres` with cloud destination directories.

  All backups and WAL files for a given server must be encrypted with the same SSE-C
  key. Mixing SSE-C-encrypted and unencrypted objects, or using different keys, will
  cause commands to fail.

  References: BAR-1006.

- Stop WAL receiver on inactive servers through `barman cron`

  When a server is switched to `active = false`, the next run of
  `barman cron` now stops any background `receive-wal` subprocess that
  is still streaming for that server, and skips all other cron work.
  Previously inactive servers were silently filtered out at the cron
  level, which meant a receiver spawned while the server was active
  kept running indefinitely until it was stopped manually.

  Note however that, while the server remains inactive, the upstream
  Postgres server will retain WAL on its side for the still-existing slot,
  so on re-enabling the Barman server the next cron run will resume streaming
  from where the slot left off.

  References: BAR-1139.

- Make command handling consistent for inactive servers

  Inactive servers (configured with `active = false`) are Barman instances
  that no longer actively manage backups, but their existing catalogs remain
  fully accessible for inspection, verification, and maintenance.

  The behavior of Barman commands has been made consistent with this principle.

  Now the following commands work on inactive servers: read-only commands for
  inspection, like check-wal-archive, list-processes and sync-info.

  Also the following maintenance commands for catalog management work on inactive
  servers: terminate-process, keep and check-backup.

  Commands that ingest new data remain rejected on inactive servers.
  Specifically, import-backup now cannot be used with inactive servers.

  References: BAR-1343.

- Add support for parallel uploads to Google Cloud Storage

  Previously, backups to Google Cloud Storage required the entire tarball
  to be written locally before upload could begin. This was because the GCS
  implementation did not support multipart uploads, resulting in slower
  backups and higher disk space usage compared to AWS S3 and Azure Blob Storage.

  Multipart upload is now supported for GCS backups. Data is now streamed in chunks
  and uploaded in parallel using multiple workers (specified via `-J` / `--jobs`
  in `barman-cloud-backup`), matching the behavior of the other cloud providers.

  References: BAR-972.

- Performance improvements for restoring compressed backups from cloud storage

  Restoring a compressed backup from cloud storage could take significantly
  longer than necessary, because downloading, decompressing and extracting
  the backup ran sequentially instead of overlapping. This has been fixed by
  reworking the restore pipeline so these stages now run concurrently,
  which is expected to noticeably improve restore performance for compressed
  backups.

  As a result of this change, the `tar` package is now a required
  dependency whenever restoring a backup stored in the cloud.

  References: BAR-1546.

- Add parallel WAL prefetching support to `barman-wal-archive`

  The `barman-wal-archive` script now supports a `--parallel` option, which
  enables opportunistic prefetching of additional WAL files during archival. When
  `--parallel N` is set (N > 1), up to N - 1 extra WAL files that are ready in
  `pg_wal/archive_status` are archived concurrently in background worker processes
  after the primary WAL has been successfully archived. This can significantly
  reduce WAL archival backlog during periods of high WAL generation.

  Using `--parallel` requires a writable cache directory to store metadata about the
  WAL files being parallelized. By default, this cache directory is located at
  `/tmp/barman-SERVER_NAME-COMPUTED_HASH`, where `SERVER_NAME` is the name of the
  PostgreSQL server being archived, and `COMPUTED_HASH` is a hash of the
  destination (barman host, port, and config). The cache directory can be overridden
  with the `--prefetch-cache-dir` option.

  References: BAR-551.

### Minor changes

- Script `barman-cloud-wal-restore` now exits with code 2 on network failures

  `barman-cloud-wal-restore` previously always exited with code 4
  (general error) when a WAL download failed, regardless of the cause.
  It now exits with code 2 when the failure is caused by a loss of
  connectivity to the cloud provider, consistent with the behaviour of
  `barman-cloud-check-wal-archive`. This allows callers such as
  CloudNativePG to apply different retry policies for transient network
  errors versus permanent failures.

  References: BAR-1325.

- Deprecate `--stop` option of `barman receive-wal`

  The `--stop` option of `barman receive-wal` is deprecated and will be removed in a future
  release. Use `barman terminate-process <server> receive-wal` instead.

  References: BAR-724.

- Add check-archived-wal-range command to detect gaps in the WAL archive

  A new `check-archived-wal-range` command has been added to Barman. It accepts a
  server name, a `begin_wal`, and an `end_wal`, and verifies that every WAL segment
  in that range is present in the archive. Missing segments are listed on exit, and
  the command returns a non-zero status if any are found.

  References: BAR-1324.

- Support S3 access point ARNs, including S3 on Outposts, as cloud storage destinations

  Barman's S3 cloud storage support previously required a plain bucket name
  in the destination URL. This prevented using S3 access points as a backup
  or WAL archive destination, including Amazon S3 on Outposts access
  points, since access point ARNs contain characters that were not handled
  correctly, causing the ARN to be silently truncated and the destination
  never reached.

  Destination URLs can now specify an S3 access point ARN in place of a
  bucket name, using the same ``s3://<access-point-arn>/<key>`` convention
  already used by the AWS CLI's own S3 commands. This applies to all
  `barman-cloud-*` commands, as well as to ``basebackups_directory`` and
  ``wals_directory`` when configured with a cloud storage URL (for example
  with ``backup_method = local-to-cloud`` or ``backup_method = postgres``
  with streaming backups to the cloud).

  If the destination is an access point ARN that does not exist (for
  example due to a typo), Barman now raises a clear error explaining that
  access points cannot be auto-created and that the underlying bucket must
  already exist, instead of failing with a confusing, low-level error from
  the AWS SDK.

  References: BAR-1561.

- Store EBS snapshots locally on the Outpost for AWS Outposts-hosted instances

  As part of AWS Outposts support, Barman now detects when a PostgreSQL
  instance targeted for a snapshot backup is running on an AWS Outpost,
  and creates its EBS snapshots locally on that Outpost rather than in the
  instance's parent AWS Region. This preserves the data residency and
  latency benefits of running on Outposts. No additional configuration is
  required.

  AWS does not support locking local EBS snapshots on Outposts, so
  ``aws_snapshot_lock_mode`` cannot be combined with a snapshot backup of an
  Outposts-attached instance. Barman now raises a clear error for this
  combination instead of attempting an unsupported lock.

  References: BAR-1562.

- Add keepalive support to barman-cloud-backup

  `barman-cloud-backup` now sends periodic heartbeat queries (`SELECT 1`) to the
  PostgreSQL server during the backup phase to prevent idle connection
  timeouts caused by intermediate network devices such as firewalls and load
  balancers. This ensures the backup session remains valid so that
  `pg_backup_stop()` can be successfully executed after the data transfer
  or snapshot creation is complete.

  This applies to both the standard data upload path and the snapshot backup path.

  The interval can be configured via the `--keepalive-interval` flag (default:
  60 seconds). Setting the value to `0` disables the mechanism.

  References: BAR-1557, BAR-1571.

- Add Zstd compression support for cloud backups

  ``barman-cloud-backup`` now supports Zstd compression via the ``--zstd`` option.
  Zstd offers a good balance between compression ratio and speed, making it
  well-suited for cloud backup workloads.

  Zstd compression requires the optional ``zstandard`` Python library to
  be installed.

  References: BAR-729.

- Add --skip-archive-wal flag to ``barman restore`` command

  Added a new `--skip-archive-wal` CLI argument for `barman restore` which allows
  users to skip the archiving of staged WAL files before initiating the restore process.
  By default, `barman restore` archives any WAL files in the server's incoming or
  streaming directories to reduce RPO in DR scenarios. Use this flag when you want
  to skip this step.

  References: BAR-1329.

- Improve error messages when bucket access is denied or returns a bad request

  When a `barman-cloud-*` command fails to access the configured bucket due to
  a permission error (HTTP 403 / AccessDenied / Forbidden) or a bad request
  (HTTP 400), Barman now raises a clear, actionable error message instead of
  a generic cloud provider exception.

  The 400 case is particularly relevant for S3-compatible providers,
  which returns a 400 response instead of a 403 when credentials
  are invalid or misconfigured.

  References: BAR-1135.

### Bugfixes

- Fix `AttributeError` in `barman-cloud-backup-delete` with S3-compatible storage

  When using `barman-cloud-backup-delete` against S3-compatible object storage,
  an `AttributeError` could occur if the provider returned an error response with
  an empty or absent `Message` field. This prevented the delete operation from
  completing and obscured the underlying error code. The issue has been fixed and
  such errors should no longer occur.

  References: BAR-1207.

- Fix restore not defaulting to the latest timeline for Postgres 12 and later

  Release 3.19 attempted to make PITR restores of Postgres 12 and later
  default to the latest timeline, mirroring Postgres own
  `recovery_target_timeline = 'latest'` default. However, that change
  only took effect when the PITR was specified with `--target-lsn`, i.e. restoring
  using `--target-time` or `--target-xid` still defaulted to the timeline of the
  backup itself, potentially missing WAL files from a later timeline.

  Barman now always defaults to the latest timeline for all backups taken on Postgres
  12 or later and, even when not doing PITR.

  Note: This change is only relevant for restores performed in `--no-get-wal` mode (default).

  References: BAR-1373.

- Fix `barman restore` incorrectly requiring live connection to the source PG server

  Release 3.19 introduced a regression that caused `barman restore` in `--no-get-wal`
  mode (default) to require a live connection to the source Postgres server, creating
  a dependency that is not necessary for the restore operation.

  This has been fixed and no connection to the source server is required.

  References: BAR-1373.

- Fix wrong end_wal recorded for postgres-method backups after a timeline switch

  For backups taken with `backup_method = postgres`, the `end_wal` stored
  in `backup.info` was computed using the timeline the backup started on,
  rather than the server's current timeline at the time the backup
  stopped. If a switchover or failover happened while such a backup was
  running, this produced an incorrect `end_wal`, referring to a WAL
  segment that was never generated on that timeline.

  Barman now queries the PostgreSQL server for its current timeline when
  computing `end_wal`, so backups that span a timeline switch are
  recorded correctly. Though multi-timeline backups are not supported and
  they will be marked as `FAILED`.

  References: BAR-1570.

- Fix restoring incremental backups on a new Barman instance

  Fixed an issue where restoring an incremental backup from the cloud on a new
  Barman instance, which is not the same that originally took the backup, would
  fail with a message like:

  ```text
  pg_combinebackup: error: backup at "/tmp/barman-download2628030/20260804T180402/data" is an incremental backup, but the first backup should be a full backup
  ```

  The issue is fixed and incremental backups can now be restored normally.

  NOTE: This only affected incremental backups taken with a Barman server
  (not barman-cloud-* script) and only when restoring on a new Barman instance
  (not the same that took the backup).

  References: BAR-1553.

- Fix `barman restore` failing to restore snapshot backups

  Restoring a snapshot backup could fail in a few ways:

  - On AWS instances that present their disks as NVMe devices, Barman
    failed to locate the disk while checking mount points, even though it
    was correctly attached and mounted:

    ```text
    ERROR: Error checking mount points: Error finding mount point for disk vol-04f4a47f8a04a7067: Could not find device /dev/sdd at any mount point
    ```

    The same error also caused the corresponding `barman check` snapshot
    checks to fail with a similar message.

  - Barman refused to restore, even though a snapshot recovery is expected
    to already contain data (the disks cloned from the backup snapshots
    are attached and mounted before the restore begins):

    ```text
    ERROR: The restore operation cannot proceed because the destination folder '/pg-volume/18/data' is not empty. To prevent accidental data loss, the destination must be empty. Please choose a different location or manually empty the folder.
    ```

  - Restoring from a snapshot backup could failed immediately with an internal
    error when using the `--delta-restore` flag, before any recovery work was performed,
    making recovery from snapshot backups impossible.

  All of these issues have been fixed, and restoring snapshot backups now
  works end to end.

  Restores from other backup types were never affected by any of the
  above, and still require an empty destination for both the data
  directory and any tablespaces.

  References: BAR-1554, BAR-1556, BAR-1558.

- Mark backups starting and ending on different timelines as FAILED

  If a switchover or failover occurred while a backup of a standby was
  running, causing it to start on one PostgreSQL timeline and end on
  another, that backup remained in status `WAITING_FOR_WALS` forever,
  never transitioning to `DONE`. Such backups are currently not supported
  and are now detected and immediately marked as `FAILED`.

  References: BAR-1053.

- Fix possible encryption passphrase leakage in debug log file

  Fixed an issue where the stdout of `encryption_passphrase_command` could be logged
  to the Barman log file when running in debug mode, potentially exposing sensitive
  information. The passphrase command output is now captured without any logging to
  prevent accidental exposure.

  References: BAR-1320.

- Fix "cannot pickle '_thread.lock' object" error on rsync backups and restores

  Python 3.14 changes the default subprocess start method from "fork"
  to "forkserver" on POSIX platforms, which requires pickling objects to pass
  them to worker processes. This change caused errors like the one below whenever
  performing rsync-related operations using Python >= 3.14, e.g. performing a backup
  with `backup_method = rsync` or restoring a backup locally or remotely.

  ```text
  ERROR: Backup failed copying files.
  DETAILS: cannot pickle '_thread.lock' object
  ```

  The issue has been fixed by properly handling serialization of lock objects and
  such errors should no longer occur regardless of the Python version.

  References: BAR-1296.

- Fix passive node crash with KeyError when running retention on incremental backups

  Fixed a bug where passive nodes would crash with a `KeyError` when running
  retention policies on servers that have incremental backups. The crash was
  caused by a serialization issue: when syncing backup metadata from the primary,
  the list of child backup IDs was not correctly deserialized, resulting in a
  corrupted `backup.info` file being written to disk. This prevented retention
  policies from correctly associating incremental backups with their parent,
  leading to the crash.

  References: BAR-927.

- Fix WAL queue count when no `.partial` file is present

  Previously, `barman check` could report an incorrect number of WAL
  files queued for archiving. The previous logic always subtracted
  one from the file count to compensate for the `.partial` file that the WAL
  receiver normally keeps in the directory, but no such file exists when
  streaming is not active or when WALs are shipped via `archive_command`.
  Now, `.partial` files are ignored when computing the queue size, so the
  count reflects only complete WAL segments waiting to be archived.

  References: BAR-1294.

## 3.19.1 (2026-05-26)

### Bugfixes

- Fix `cloud-wal-restore` failing to find compressed WAL files

  Fixed a bug where `barman-cloud-wal-restore` and `barman cloud-wal-restore` commands
  would fail to locate a compressed WAL file when a backup file with the same prefix
  existed in the cloud storage bucket.

  For example, when requesting WAL `00000001000000030000001A` and the bucket
  contained both `00000001000000030000001A.gz` and
  `00000001000000030000001A.00000028.backup.gz`, Barman would only locate the backup
  file and then write an error log like:

  ```text
  ERROR: WAL file 00000001000000030000001A for server pg does not exist
  ```

  The issue is now fixed and WAL files are correctly identified even when backup
  files with the same prefix are present in the bucket.

  References: BAR-1315.

## 3.19.0 (2026-05-20)

### Notable changes

- Add support for restoring backups from cloud storage

  Barman can now restore backups taken with `backup_method = local-to-cloud`
  or `backup_method = postgres` when stored in cloud object storage.

  The standard `barman restore` command can be used to restore such backups.

  For WAL restore, a new `barman cloud-wal-restore` command was introduced to fetch
  WAL files directly from cloud storage during recovery. This command can be
  used as the `restore_command` in PostgreSQL and supports parallel
  fetching for improved performance.

  Also, when a server has `wals_directory` configured to use cloud storage,
  `get-wal` is now always required for restore operations. If `--no-get-wal`
  is specified or `get-wal` is absent from `recovery_options`, Barman will
  automatically enable `get-wal` and issue a warning so the restore can
  proceed without interruption.

  This completes the cloud backup lifecycle, enabling seamless backup and recovery
  workflows entirely in the cloud.

  References: BAR-929.

- Add new barman export-backup command for exporting backups to tarball

  Introduced a new `barman export-backup` command that exports a backup to a
  tarball format. The command takes a server name, backup ID, and destination
  directory as arguments, and creates a tarball containing the backup data.
  This provides an easy way to share or archive backups.

  References: BAR-1180.

- Add the `barman import-backup` command for importing backups from tarball

  Introduced a new `barman import-backup` command that imports a backup from a
  tarball format. The command takes a server name and tarball path as arguments,
  and provides a way to register previously exported backups back into a Barman
  catalog.

  References: BAR-1223.

### Minor changes

- Support alternative GCP universes via GOOGLE_CLOUD_UNIVERSE_DOMAIN environment variable

  Barman now supports alternative GCP universes (e.g. S3NS/T-Systems) by
  reading the `GOOGLE_CLOUD_UNIVERSE_DOMAIN` environment variable. When set,
  the value is passed as `client_options` to the GCS storage client, allowing
  `barman-cloud-*` commands to operate against non-standard GCP endpoints.
  This feature was contributed by community member @mgarstecki.

  References: BAR-1017.

- Add support for parallel WAL restore in `barman-cloud-wal-restore`

  Support for parallelism has been added to the `barman-cloud-wal-restore`
  command, allowing users to specify a number of WALs to be downloaded in parallel
  during the recovery of WALs. This enhancement improves the overall performance of WAL
  restoration by prefetching multiple WAL files concurrently. Check the documentation
  of `barman-cloud-wal-restore` for more details.

  References: BAR-1253.

- Add aws_check_object_lock config option to check S3 object lock before deletion

  Introduced a new `aws_check_object_lock` configuration option. When enabled,
  Barman checks for S3 Object Lock before attempting to delete base backup files
  from S3 storage. If an object is locked, the deletion is aborted. This aligns
  Barman's behavior with `barman-cloud-delete` for locked objects. Only applies
  to S3 storage; a warning is logged if this option is enabled with a non-S3
  cloud provider.

  References: BAR-1113.

- Make in-progress cloud backups visible in the backup catalog

  In-progress cloud backups are now immediately visible in
  `barman-cloud-backup-list` with `STARTED` in the archival status column
  and an empty end time. Previously, a backup only became visible once it
  completed successfully. `barman-cloud-backup-delete`,
  `barman-cloud-restore`, and the `last`/`latest`/`first`/`oldest`
  shortcuts all treat in-progress backups safely by excluding them from
  redundancy counts, auto-restore selection, and shortcut resolution
  respectively.

  References: BAR-1235.

- Removed setuptools as a runtime dependency

  Setuptools is no longer required as a runtime dependency for Barman. Setuptools
  was previously included to provide the deprecated distutils module for Python 3.12+
  compatibility, but it has been replaced with another implementation. Setuptools
  remains available during build time for packaging purposes.

  References: BAR-1170.

- Add --partial-wal flag to barman restore for opt-in .partial WAL file copying

  A new `--partial-wal` flag has been added to `barman restore
  --no-get-wal`. When set, Barman includes `.partial` WAL files in
  the recovery, stripping the `.partial` suffix so that PostgreSQL can
  find them during replay. Two sources are supported:

  - The streaming WALs directory: the in-progress segment being written
    by `pg_receivewal` at the time of the restore. Including it reduces
    RPO by making any transactions written since the last completed WAL
    segment available during recovery.
  - The WAL archive (`wals/`): segments archived with the `.partial`
    suffix, e.g. when a standby is promoted and PostgreSQL calls
    `archive_command` with an in-progress segment. Compressed and
    encrypted files are handled transparently.

  The flag has no effect when `--get-wal` is used, as `.partial`
  files are already handled transparently in that case.

  References: BAR-695.

- Add parallel WAL archiving support to `barman cloud-wal-archive`

  `barman cloud-wal-archive` now supports a `--parallel` flag (and the
  corresponding `cloud_wal_archive_parallel` configuration option) that enables
  opportunistic prefetching of additional WAL files during archival. When
  `--parallel N` is set (N > 1), up to N - 1 extra WAL files that are ready in
  `pg_wal/archive_status` are identified and uploaded concurrently in background
  worker processes after the primary WAL has been successfully archived. This can
  significantly reduce WAL archival backlog during periods of high WAL generation.
  If a WAL file was already uploaded by a previous invocation, subsequent calls to
  `archive_command` for that WAL will detect it and exit immediately with 0,
  avoiding redundant uploads.

  References: BAR-1101.

### Bugfixes

- Fix backup metadata not being updated in the cloud storage

  NOTE: This fix is for the cloud integration of Barman servers i.e. those configured
  with `backup_method = local-to-cloud` or `backup_method = postgres` which uses
  a cloud storage as backup destination. This is not an issue in the `barman-cloud-*`
  scripts (e.g. barman-cloud-backup).

  Backup metadata (backup.info files) was not being updated in the cloud storage, which
  led, for example, to the status of the backup in the cloud being outdated compared
  to the local one. This can be a problem during the restore phase, where the metadata
  from the cloud might be the primary source of information. This issue is now fixed.

  References: BAR-1227.

- Fix `barman restore --no-get-wal` copying unusable .partial WAL files

  When running `barman restore --no-get-wal`, `.partial` WAL files
  present in the WAL archive were copied to the recovery destination.
  However, the `restore_command` generated by Barman uses `cp` from
  the `barman_wal` directory, which does not account for `.partial`
  suffixes — so these files were never used by PostgreSQL during
  recovery. Barman now skips `.partial` files by default. To
  explicitly include them (with the suffix stripped so PostgreSQL can
  find them), use the new `--partial-wal` flag.

  References: BAR-1265.

- Fix `--no-get-wal` restore not copying WALs from newer timelines on PostgreSQL 12+

  Since PostgreSQL 12, the default for `recovery_target_timeline` changed from
  `current` to `latest`. When restoring with PITR options (e.g., `--target-time`)
  in `--no-get-wal` mode, Barman was only copying WAL files from the backup's
  original timeline. This could cause restores to fail when the recovery target
  is on a newer timeline.

  Barman now correctly copies WAL files from all timelines up to the latest
  available when performing PITR on PostgreSQL 12+, matching the default
  Postgres recovery behavior.

  References: BAR-1054.

- Fix multiple warnings about intermediary files not being removed

  When using WAL compression, Barman creates intermediary files in the
  archive directory during the compression process. Intermediary file paths
  are stored in a list and removed at the end of the file archival.

  However, when archiving multiple files in batch, the list of intermediary
  files was not being cleared after each processed file, causing later
  archivals to attempt to remove files that no longer exist, resulting in
  warnings like the below:

  ```text
  WARNING: Could not remove intermediary file /home/gustavo/pg/streaming/0000000100000013000000FD: [Errno 2] No such file or directory: '/home/gustavo/pg/streaming/0000000100000013000000FD'
  ```

  This bug was introduced in version 3.18, commit 5db8ca9b. It is now fixed and such
  warnings should no longer occur.

  References: BAR-1228, CP-59700.

## 3.18.0 (2026-03-12)

### Notable changes

- Add support for incremental backups in cloud storages

  Added support for block-level incremental backups in cloud storages, allowing users
  to efficiently manage backup storage and reduce costs by only uploading changed data.

  This new feature relies on streaming native Postgres backups (taken with `pg_basebackup`)
  to Barman and from Barman directly to a cloud storage dynamically, without ever
  storing the full backup in the Barman host, only using a small staging area. The
  staging area location and size can be configured via the new `cloud_staging_directory`
  and `cloud_staging_max_size` configuration options, respectively.

  To configure this feature, set `backup_method = postgres` and `basebackups_directory`
  and `wals_directory` to a cloud storage URL (e.g., `s3://my-bucket/barman`).

  Example configuration:

  ```ini
  [myserver]
  backup_method = postgres
  basebackups_directory = s3://my-bucket/barman
  wals_directory = s3://my-bucket/barman
  cloud_staging_directory = /tmp/barman/cloud-staging
  cloud_staging_max_size = 30Gi
  ```

  The backup structure in the cloud storage follows the same patterns as the current
  barman-cloud-* scripts i.e. backup files are archived with `tar` and live under
  directories named after the server name and the backup ID, e.g.
  `my-bucket/barman/<server_name>/base/<backup_id>/...`, while WAL files are
  stored in a `wals` subdirectory under the server directory, i.e.
  `my-bucket/barman/<server_name>/wals/...`. In this sense, `basebackups_directory`
  and `wals_directory` act as a prefix for the backup and WAL paths in the cloud
  storage. This ensures compatibility with existing backup management practices.

  Important notes:
  - This is an experimental feature, and there are some limitations to be aware of (see
    the documentation for details).
  - Restoring backups taken with this method is currently not supported directly in Barman,
    and it's the user's responsibility to perform this manually or through custom
    scripts/processes. Restoring such backups will come in a future release.
  - This is the first step toward unifying the barman cloud experience and simplifying
    cloud backup operations, and more features and improvements will be added in
    future releases.

  References: BAR-928.

- Add `local-to-cloud` backup method to `barman` CLI

  Introduced support for direct cloud backups through the main `barman` CLI by
  adding a new `local-to-cloud` backup method. Previously, cloud backups were only
  available through standalone `barman-cloud-*` scripts.

  With this enhancement, you can now configure cloud backups directly in the barman
  configuration file using `backup_method = local-to-cloud` along with a cloud storage
  URL in `basebackups_directory` (e.g., `s3://bucket/path`). This provides a unified
  interface for all backup methods and is the first step toward deprecating the
  standalone `barman-cloud-*` scripts.

  The new `CloudBackupExecutor` integrates seamlessly with the existing barman
  backup infrastructure, coordinating with PostgreSQL using the low-level backup
  API and uploading backups directly to cloud object storage.

  Example configuration:

  ```ini
  [myserver]
  backup_method = local-to-cloud
  basebackups_directory = s3://my-bucket/barman/backups
  conninfo = host=postgres-host dbname=postgres
  ```

  This is the first step toward unifying the barman cloud experience and simplifying
  cloud backup operations.

  The following configuration options were reused or added to the Barman
  configuration to provide feature parity with the `barman-cloud` scripts:

  - `cloud_upload_min_chunk_size`
  - `aws_region`
  - `aws_read_timeout`
  - `aws_encryption`
  - `aws_sse_kms_key_id`
  - `bandwidth_limit`
  - `cloud_delete_batch_size`
  - `cloud_upload_max_archive_size`

  References: BAR-1095, BAR-1116, BAR-1122, BAR-1109, BAR-1120, BAR-1121, BAR-1117, BAR-1112, BAR-1115.

- Add 'barman cloud-wal-archive' command for local-to-cloud WAL archiving

  Introduced a new `barman cloud-wal-archive` command that enables direct WAL file
  archiving from the PostgreSQL `pg_wal` directory to cloud object storage when
  using the 'local-to-cloud' backup method. This command is designed to be used
  as the PostgreSQL `archive_command` when the Barman server runs on the same
  host as the PostgreSQL instance.

  WAL files sent to cloud object storage can also be compressed before uploading,
  using the existing `compression` and `compression_level` configuration options.
  Compressed WAL files are stored with the appropriate file extension (e.g.
  `.gz`, `.lz4`), consistent with the convention already used by
  `barman-cloud-wal-archive`.

  The following in-memory compression algorithms are supported: `gzip`, `bzip2`,
  `xz`, `snappy`, `zstd`, and `lz4`. `pigz` and `custom` are not supported for
  cloud WAL storage because they rely on external processes.

  Example configuration:

  ```ini
  [myserver]
  backup_method = local-to-cloud
  archiver = on
  wals_directory = s3://my-bucket/barman/wals
  compression = gzip
  compression_level = 6
  ```

  References: BAR-1098, BAR-1124.

### Minor changes

- Add `--addressing-style` option for S3-compatible storage providers

  A new `--addressing-style` option is now available for barman-cloud commands
  when using AWS S3 or S3-compatible storage providers. This option allows
  users to explicitly set the S3 addressing style to `auto`, `virtual`, or
  `path`. This is useful when working with S3-compatible storage systems that
  require virtual-hosted-style addressing, as `boto3` automatically defaults
  to path-style addressing for non-S3 endpoints.

  Special thanks to @ChandonPierre who reported and contributed to this feature
  in the PR #1134.

  References: BAR-1011.

- Add Python 3.14 compatibility support for cloud operations

  Added support for Python 3.14 by fixing a breaking change in `functools.partial`
  that affected cloud backup operations. In this version, `functools.partial` became
  a method descriptor which changed its behavior when used as a class attribute.
  This update ensures Barman cloud operations continues to work seamlessly
  when upgrading to Python 3.14.

  This patch is based on the original idea by @pvbiesen, who suggested the feature
  and contributed in the PR #1143. A similar fix was also suggested by @mjlshen in
  PR #1109.

  References: BAR-1012.

- Prevent usage of barman-cloud-backup as hook for backups with compression

  The usage of `barman-cloud-backup` as a hook for backups taken with compression is
  now prevented by erroring out with an appropriate message.

  This change ensures that backups with compression are not inadvertently used with
  cloud backup hooks, given that such usage was never supported.

  The behavior is also documented with a warning note.

  References: BAR-1015.

- Add LZ4 compression support for Barman cloud

  Added support for LZ4 compression in `barman-cloud-backup` command.
  You can now specify the --lz4 option to compress backup files using LZ4
  compression before uploading to cloud storage. This option is mutually exclusive
  with other compression options (--gzip, --bzip2, --snappy), and it requires
  the `lz4` Python library to be installed.

  This feature was suggested and implemented by @vietcgi in the PR #1144.

  References: BAR-1013.

- Experimental support for WarehousePG database ID configuration

  Addition of experimental support for WarehousePG, which includes a new configuration
  option `warehousepg_dbid` that allows users to specify the database ID of the
  WarehousePG segment when using the PostgreSQL backup method. This configuration is
  intended to enable better integration with WarehousePG for backup and restore
  operations.

  There's also an improvement in the collection of Postgres parameters due to
  `archive_timeout` not being exposed in `pg_settings` on WarehousePG segments.

  References: BAR-1092.

- Add custom restore command support for barman recover operations

  Added a new `--restore-command` option to the `barman recover` command that allows
  users to override Barman's default restore command with a custom command. While the
  default restore command built by Barman is suitable for most cases, this option
  allows you to specify an alternative command if your setup requires it.

  Previously, users had to manually edit PostgreSQL recovery configuration files after
  recovery to change the restore command, which was error-prone and required additional
  manual intervention. With this new option, users can now specify a custom restore
  command directly through the command line.

  This enhancement was applied due to an issue reported in #881 by @PaganMuffin.

  References: BAR-201.

### Bugfixes

- Fix file handle leak for long-running WAL archiving services

  Fixed a resource leak in the cloud WAL archiving functionality where file handles
  were not being properly closed after uploading WAL files to cloud storage. This
  issue could primarily affect long-running WAL archiving services that process
  multiple WAL files in sequence, where the accumulating open file handles could
  eventually cause "Too many open files" errors, preventing further WAL archiving
  operations.

  The fix ensures that file handles are properly closed immediately after each
  upload operation completes, regardless of whether compression is used and even
  when upload failures occur. This prevents handle exhaustion in services that
  perform continuous or high-frequency WAL archiving to cloud providers.

  Special thanks to @ethiebautgeorge-nasuni who contributed to this feature in
  the PR #1129.

  References: BAR-973.

## 3.17.0 (2026-01-07)

### Notable changes

- Enable query, fetch, and selective operations on inactive/disabled servers

  Multiple Barman commands now work with inactive and disabled servers based
  on their safety profile:

  **Query commands**:
  - `list-backups`: view backups from inactive/disabled servers
  - `status`: check status of inactive/disabled servers
  - `show-backup`: display backup details from inactive/disabled servers
  - `list-files`: list files from backups on inactive/disabled servers
  - `verify-backup`: verify backups on inactive/disabled servers

  **Fetch commands**:
  - `restore`: restore backups from inactive servers
  - `get-wal`: retrieve WAL files from inactive servers

  **Modification commands**:
  - `delete`: delete backups from inactive servers
  - `config-switch`: switch configuration models for inactive/disabled servers

  This change improves operational flexibility by allowing users to query
  backup information and perform restore operations even when servers are
  manually disabled (inactive) or have configuration issues (disabled). The
  different behavior for disabled servers provides safety against operations
  on servers with potential configuration conflicts or path issues.

  References: BAR-976.

- Deprecate custom compression for WAL files

  The `custom` compression option and its related configuration options
  (`custom_compression_filter`, `custom_decompression_filter`, and
  `custom_compression_magic`) are now deprecated and will be removed in a
  future release.

  Users currently using custom compression are advised to migrate to one of the
  built-in compression algorithms supported by Barman: `gzip`, `bzip2`, `lz4`,
  `xz`, `zstd`, or `pigz`.

  The custom compression feature was designed to provide flexibility for users
  with specific compression requirements, but maintaining compatibility with
  arbitrary external compression tools has proven to be complex and error-prone.
  The built-in compression options provide better performance, reliability, and
  maintainability.

  Existing configurations using custom compression will continue to work in the
  current release, but users should plan to migrate their configurations before
  the feature is removed.

  References: BAR-993.

### Minor changes

- Handle non-UTF8 output when checking for file encryption

  In certain scenarios, such as when recovering WALs via `barman-wal-restore` or
  running `barman rebuild-xlogdb`, Barman executes the `file` command to check
  whether a file is encrypted.

  On macOS systems (which are not officially supported), this command was reported
  to be raising a `UnicodeDecodeError` exception if its output contained bytes that
  could not be decoded using UTF-8.

  To prevent this, Barman now handles undecodable bytes gracefully, allowing the
  process to continue without interruption.

  Github issue: #1117

  References: BAR-926.

- Add `--recovery-option-port` to `barman restore` command

  When doing a remote restore with `get-wal` mode, Barman writes a `restore_command`
  which invokes `barman-wal-restore` to fetch WALs. However, there was currently no
  way to specify a custom port to the written `barman-wal-restore` command.

  This change introduces the `--recovery-option-port` flag to the `barman restore`
  command, allowing users to specify a value for the `--port` option of
  `barman-wal-restore` command during remote restores.

  References: BAR-943.

- Add S3 Object Lock support for the deletion of backups in barman-cloud

  `barman-cloud-backup-delete` now supports checking for Object Lock before
  deleting backups in AWS S3. This feature helps prevent deletion of objects
  protected by compliance or governance retention policies.

  A new `--check-object-lock` option has been added, which enables Object Lock
  verification before deletion. When enabled, the deletion operation for all objects of
  a base backup will be aborted if any of those objects is locked. For performance
  reasons, lock checks are only performed for base backup files, since once the
  base backup is removed, the corresponding WAL files are no longer useful.

  Note that this feature adds overhead to the delete operation, as it requires an
  additional API call for each object being deleted. This feature is only available
  for AWS S3-compatible object stores and requires the appropriate permissions
  to function correctly.

  References: BAR-946.

### Bugfixes

- Increase coverage of non-compliant S3 object stores for backup deletion

  With this fix we increase the coverage of non-compliant S3 object stores for backup
  deletion.

  We've reduced the expression we were matching for the message returned on failure
  to catch any error code that returns a message that contains "content-MD5".

  We believe with this, almost all non-compliant S3 object stores for backup deletion
  will be covered

  References: BAR-974.

- Fix passive node not syncing

  In Barman 3.16 the "name" field was removed from the "config" key of
  the `barman diagnose` command. Turns out the same "config" data is also
  used when syncing a passive node, and the absence of the "name" field
  caused the sync to fail.

  This change adds back the "name" field to the "config" key, fixing
  the sync of passive nodes.

  Reported in GitHub issue #1125.

  References: BAR-971.

- Fix delta restore not working

  The delta restore feature was not functioning correctly due to an oversight
  where Barman was removing the destination directory before performing a restore.
  The problem was fixed by avoiding the removal of the destination directory on
  certain operations.
  Reported in GitHub issue #1139.

  References: BAR-1002.

- Fix "rm execution failed" errors during restore

  As a consequence of a refactoring implemented during the release of
  version 3.15, Barman started removing the destination directory of the
  restore operation before copying backup files. This was to ensure that
  the files were always being copied to a clean directory.

  However, when the destination directory is a mount point, or a
  subdirectory where the user does not have sufficient permissions on its parent,
  the removal of the directory fails, leading to errors
  like "rm execution failed".

  The issue is now fixed by avoiding the removal of the destination
  directory for PGDATA and tablespaces on the restore final destination.

  References: BAR-975.

## 3.16.2 (2025-11-04)

### Bugfixes

- Improve barman-cloud delete workaround to inspect error message content

  Some S3-compatible storages return an "InvalidRequest" error instead of
  "MissingContentMD5" during delete operations. Since we cannot rely on the error code
  alone, this updates the logic to also inspect the error message text to detect
  MissingContentMD5-like issues and apply the appropriate fallback.

  References: BAR-947.

## 3.16.1 (2025-10-14)

### Notable changes

- Automatic bucket creation added to barman-cloud-check-wal-archive

  The `barman-cloud-check-wal-archive` command now verifies whether the target bucket
  exists in the configured cloud storage (e.g., AWS S3) and automatically creates it
  if it does not.

  Previously, automatic bucket creation was handled by `barman-cloud-backup`. This
  change restores compatibility with CloudNativePG (CNPG) automations that depend on
  this behavior, which were affected after the release of Barman 3.16.0.

  In collaboration with the CloudNativePG team, we have reintroduced this
  functionality specifically in `barman-cloud-check-wal-archive` to ensure seamless
  operation of CNPG workflows and internal tests — all while preserving the intended
  behavior and simplicity for regular Barman users.

  References: BAR-931.

## 3.16.0 (2025-10-02)

### Notable changes

- The `restore_command` for local restores no longer includes `sudo`

  When using `barman restore --get-wal` for a local restore (i.e. without
  `--remote-ssh-command`), the generated `restore_command` no longer includes a
  `sudo -u $USER` prefix. This simplifies the process for the common case where the
  locally restored Postgres cluster is run by the `barman` user, whom already owns the
  files by the end of the `barman restore` operation.

  **Action Required:** If you intend to run the restored cluster as a different
  user (e.g., `postgres`), you must now manually add the appropriate
  `sudo -u postgres` prefix to the `restore_command` in the recovery configuration and
  ensure file ownership is correct.

  References: BAR-675.

- Deprecate `pygzip` and `pybzip2` compression options

  The `pygzip` and `pybzip2` compression options are now deprecated and will be
  removed in a future release. Users should migrate to the `gzip` and `bzip2` options,
  which now use Python's internal libraries.

  This change was made to improve performance and code consistency. Previously, the
  `gzip` and `bzip2` options relied on external subprocesses, while their `py`
  counterparts used native Python libraries. The core compression logic for `gzip` and
  `bzip2` has been updated to also use Python's built-in libraries, making the
  `pygzip` and `pybzip2` options redundant.

  References: BAR-878.

- Add delta-restore flag and recovery option to barman restore

  Introduces the --delta-restore flag for barman restore, enabling delta
  restore mode. This mode restores a backup by reusing identical data already present
  in the destination directory, which drastically reduces restore time and network
  traffic.

  This feature is also configurable per-server via 'recovery_options' as a new field
  called delta-restore in the server configuration file.

  References: BAR-788.

- S3 Object Deletion Fallback for Object Stores non-compliant with boto3 >=1.36

  When using `delete_objects()` with some non-compliant S3-compatible object
  stores, users could encounter a `MissingContentMD5` `ClientError` due to a breaking
  change in boto3 1.36 that Botocore will no longer automatically compute and populate
  the `Content-MD5` header.

  To address this, Barman now implements a fallback mechanism:

  - Bulk deletion via `delete_objects()` is still attempted first.
  - If `delete_objects()` fails with `MissingContentMD5`, Barman automatically falls back
    to deleting objects individually using `delete_object()`, which does not require a
    `Content-MD5` header.
  - Other errors continue to raise exceptions as before.

  This change ensures Barman remains compatible with non-compliant object
  stores without requiring changes on the user's side.

  Users with older S3-compatible storage can continue performing backup cleanups
  without failures, while newer object stores are unaffected.

  References: BAR-909.

- Cloud connectivity checks are now only performed with the `-t`/`--test` flag.

  Previously, Barman always tested cloud connectivity and bucket existence
  for most of the commands, raising errors if connectivity failed or if the bucket
  did not exist. Both checks are now executed only when the `-t`/`--test` flag is
  specified. The only exception was `barman-cloud-check-wal-archive`, which still
  checks connectivity and the existence of the bucket.

  Additionally, buckets are no longer created automatically — Barman assumes the
  target bucket already exists, making it the user's responsibility to provision
  the bucket in advance.

  References: BAR-895, BAR-908, BAR-918.

### Minor changes

- Add `combine-mode` option to `barman restore` command

  Added a `--combine-mode` option to the `barman restore` command, which can be used
  to specify a copy mode for `pg_combinebackup` when combining incremental backups
  during a restore. Available modes are `copy`, `link`, `clone`, and `copy-file-range`
  which are equivalent to the `pg_combinebackup` options `--copy`, `--link`,
  `--clone`, and `--copy-file-range`, respectively. An equivalent `combine_mode`
  configuration option can be specified in the configuration file.

  This feature allows for greater optimization of the restore process
  based on the underlying filesystem capabilities.

  References: BAR-870.

- Reorganize fields in barman diagnose JSON

  In the barman diagnose JSON, some fields appeared under the server's "config"
  section even though they were not actual configuration fields.

  The fields "barman_lock_directory", "lock_directory_cleanup", and
  "config_changes_queue" were relocated under the "global" key, since they represent
  global configurations. The "name" field was removed since the server name is already
  used as the key. Additionally, "msg_list" is now stored under the server's name key.

  References: BAR-134.

- Add '-p JOBS' to barman-wal-restore command when `--get-wal` is `True`

  Adds '-p JOBS' to barman-wal-restore command when `--get-wal` or `get_wal`
  configuration option is ``True``, `JOBS` being the number of jobs chosen by the user
  via `-p` flag or `parallel_jobs` configuration option.

  References: BAR-857.

- The `barman show-backup`` command now displays the backup compression method

  The output of the `barman show-backup` command has been enhanced to include a new
  `Backup Compression` field. If a backup was taken with compression enabled, this
  field will now display the compression algorithm that was used (e.g., `zstd`). This
  makes it easier to quickly verify the compression status of a backup.

  References: BAR-901.

### Bugfixes

- Fix parallelism (--parallel option) in barman-wal-restore

  There has been a regression in `barman-wal-restore` when introducing the
  `--keep-compression` option in Barman 3.12.0, which made the `--parallel` option
  not invoke processes as expected. This issue has now been fixed.

  References: BAR-865.

- Fix `pg_combinebackup` not being found in `PATH` when `staging_location` is `remote`

  When recovering an incremental backup to a remote server with `staging_location`
  set to `remote`, Barman checks if `pg_combinebackup` is available in the remote `PATH`.
  However, a previous issue was making it incorrectly check the local `PATH` as well,
  leading to errors if `pg_combinebackup` was not installed locally.
  The problem has been fixed by ensuring that the check is only performed on the
  server where `pg_combinebackup` is actually executed.

  References: BAR-903.

## 3.15.0 (2025-08-05)

### Notable changes

- Allow incremental backups to be taken with compression and encryption

  Previously, Barman prevented incremental backups to be taken if compression was
  enabled or if the parent backup was already compressed. Since encryption in Barman
  requires compression, this also meant that incremental backups could not be taken
  with encryption.

  This limitation existed due to the complexity of restoring such backups, which
  involves multiple staging phases for decryption, decompression, and combination of
  backups.

  After a significant refactoring effort, Barman now fully supports taking incremental
  backups with both compression and/or encryption. This allows for more flexible backup
  strategies, enabling users to take advantage of all available features without
  restrictions.

  References: BAR-764, BAR-801, BAR-841.

- Deprecate `local_staging_path` and `recovery_staging_path` configuration options

  The `local_staging_path` and `recovery_staging_path` configuration options have been
  deprecated in favor of the new `staging_path` and `staging_location` options.
  The old options will continue to work for backwards compatibility, but users are
  encouraged to migrate to the new configuration options for better clarity and
  flexibility.

  References: BAR-571, BAR-801.

- Improve flexibility and consistency of staging area configuration

  Whenever restoring a compressed, encrypted or incremental backup, Barman needs a
  staging area to handle intermediate files, such as decompressed or decrypted files,
  or the combined incremental backup data.

  Previously, Barman used to have different configuration options for each scenario:

  - For incremental backups, the staging area was specified via the `local_staging_path`
    in the Barman configuration, which could only be a path in the Barman host.

  - For compressed backups, the staging area was specified via the `recovery_staging_path`,
    which could be a path in the Barman host (in case of local recovery) or a path
    in the target server (in case of remote recovery to a different server).

  - For encrypted backups, the staging area was specified via the `local_staging_path`
    in the Barman configuration, which could only be a path in the Barman host.
    Note that, since encryption requires compression to be enabled, when restoring an
    encrypted backup, users needed to specify both `recovery_staging_path` and
    `local_staging_path`.

  Barman now provides a single, unified and more flexible staging area configuration:

  - The new `staging_path` configuration option can be used to specify an absolute path
    for the staging area, where intermediate files will be stored. The default value
    is `/tmp`.

  - The new `staging_location` configuration option can be used to specify whether the
    staging area is on the Barman host (`local`) or on the remote server (`remote`).
    The default value is `local`.

  This means that, besides having a unified configuration for the staging path, users
  are now also able to specify with more flexibility where the staging area should
  be located, either on the Barman host or on the remote Postgres server.

  Storage usage has also been optimized to reduce resource consumption whenever
  possible. This includes:

  - Removing intermediate files as soon as they are no longer needed.
  - Avoid using the staging area when not necessary, e.g. when restoring a
    compressed backup locally, no staging is needed and the backup is decompressed
    directly to its final destination.

  This change simplifies configuration and improves consistency and resource usage,
  making the recovery management more transparent and predictable for end users.

  References: BAR-764, BAR-765, BAR-801, BAR-841.

### Minor changes

- Add `--staging-path` and `--staging-location` to `barman restore`

  Added `--staging-path` and `--staging-location` options to `barman restore`
  command to allow the user to specify a custom path for the staging area
  during the restore process. `--staging-path` is the absolute path to be used while
  `--staging-location` defines its location i.e. `local` or `remote`. They also have
  its equivalent configuration options in `barman.conf` as `staging_path` and
  `staging_location` respectively.

  References: BAR-570.

- Add option `--if-not-exists` to `barman receive-wal --create-slot`

  A new `--if-not-exists` flag has been added to the `barman receive-wal --create-slot`
  command. This prevents the command from failing when attempting to create a
  replication slot that has already been created, making it more reliable for
  use in scripts.

  Special thanks to @crazybolillo <antonio@zoftko.com> a.k.a @antonag32 for
  creating a PR and contributing to Barman.

  References: BAR-527.

- Fail gracefully when an unexpected field is found in the backup metadata.

  This update improves how Barman handles backup metadata that includes fields unknown
  to the current version. This situation can occur when attempting to restore a backup
  created with a newer version of Barman using an older one. For example, if a newer
  version adds metadata about encryption, and the older version doesn't recognize that
  field. That's a case where this change is relevant.

  Previously, this would cause an unhelpful exception. Now, Barman will display a
  clearer message explaining that the backup was created with a newer version and may
  not be compatible with the current version.

  References: BAR-763.

- Improve orphan backup warning for proper cleanup

  The warning message for orphan backups has been improved to help users fully
  clean up incomplete or manually removed backups. Previously, the message did not
  mention the location of the `backup.info` file, which led to confusion. The updated
  message now clearly indicates the location of the `backup.info` file to help users
  properly remove it.

  References: BAR-793.

- Improve tag handling in cloud commands to fix parsing errors

  The `--tags` command-line option in `barman-cloud-backup` and
  `barman-cloud-wal-archive` has been replaced to improve parsing
  reliability and align with standard CLI practices. The previous
  space-separated format could cause parsing errors, especially when
  placed before positional arguments.

  The commands now accept multiple `--tag` flags, one for each key-value pair.

  **Before:**
  `barman-cloud-backup ... --tags key1,val1 key2,val2`

  **After:**
  `barman-cloud-backup ... --tag key1,val1 --tag key2,val2`

  The ``--tags`` option is now deprecated. While existing scripts using the old
  ``--tags`` format will continue to work, users are encouraged to update their
  scripts to the new format. This change is backward compatible and does not introduce
  a breaking change.

  References: BAR-441.

- Clarify `WAL Number` label in barman show-backup output

  Rename misleading `WAL Number` label in `barman show-backup` output to
  `Number of WALs`.

  References: BAR-791.

- Change "No of files" to "Number of files" in show-backup command

  In the Wal Information section of the show-backup command, the output of
  "No of files" was changed to "Number of files".

  References: BAR-798.

- Validate options passed for servers and models through `config-update`

  The `barman config-update` command now performs extra validation on each
  provided section before enqueuing changes. It verifies, among other things,
  that all required fields are present, that the provided values conform to
  the expected types, and that each value also passes its respective parser.
  In addition, the command will now error out if any of the checks fail. This
  prevents partial or malformed updates from being applied.

  References: BAR-142.

- Add `--check-timeout` argument to `barman check` and `barman backup` commands

  A new CLI option has been introduced for the `barman check` and `barman backup`
  commands to address situations where the check operation duration exceeds the
  configured `check_timeout`, preventing backups from being scheduled. This option
  allows users to disable the timeout or override the default or configured
  `check_timeout` value.

  References: BAR-219.

- Add `--list-empty-directories` to `barman list-files` command

  Adds a new `--list-empty-directories` argument to the `list-files`
  command to add empty directories to the listing.

  References: BAR-220.

- Improve archiving check with automatic WAL switching and archiving

  To improve the user experience, especially during initial server configuration, the
  `barman check` command is now more robust.

  Previously, when the WAL archive was empty, the check would fail and require manual
  intervention.

  Barman now intelligently handles this by first attempting to archive any existing
  WAL present in the Barman server. If none exists, it automatically triggers a WAL
  switch in the Postgres server and tries to archive the resulting file. This enhancement
  automates a common manual step and makes the initial health check more reliable
  out-of-the-box.

  References: BAR-718.

- Support shortcuts as backup IDs in Barman cloud scripts

  It is now possible to specify the shortcuts `first`/`oldest`, `last`/`latest` and
  `last-failed` when referencing backups in the Barman cloud commands. Barman now
  automatically parses these shortcuts and returns their associated backup ID.

  References: BAR-717.

### Bugfixes

- Ignore data files of temporary tables during backups

  Files that match the pattern of temporary relation files will now be
  ignored during a `rsync` backup, similar to the exclusion implicitly
  performed by `pg_basebackup`. This is needed to avoid errors when running
  Barman in rsync-concurrent mode against a Postgres instance that creates
  and drops many temporary tables, since rsync might try to copy a temp file
  that had already been removed, causing Barman to hang until manually unblocked.

  References: BAR-266.

- Improve error message when `pg_combinebackup` is not found

  Previously, when restoring an incremental backup and `pg_combinebackup` was
  not available in the PATH, Barman did not handle the exception properly, which
  made it difficult to understand and fix the error.
  Now, a proper exception is raised with a clear message indicating that
  `pg_combinebackup` could not found in the target server.

  References: BAR-840.

- Fail on restore if the target data or tablespace directories are not empty.

  Previously, Barman did not verify whether tablespace destination directories were
  empty before restoring, which could result in their contents being silently
  overwritten — potentially causing data loss or corruption. Now, the restore process
  ensures that all destination directories, including those for data and tablespaces,
  are empty before proceeding. If any are not, Barman will halt the operation and
  display an appropriate error message, significantly improving safety and data
  integrity for both local and remote restores.

  References: BAR-787.

- Fix errors when deleting orphaned and obsolete backups

  Resolved an issue where applying retention policies could fail if a backup
  was both orphaned and obsolete. Barman now verifies that a base backup
  directory exists before attempting to delete it, preventing errors when the
  directory has already been removed.

  References: BAR-794.

- Ensure correct WAL segment naming for PG17 boundary LSNs

  Addresses a backup hang issue experienced with PostgreSQL 17 and later versions when
  using barman backup `<server>` --wait on low-activity instances and modifies the logic
  within the methods and properties that interact with pg_walfile_name() and
  pg_walfile_name_offset().

  As described in barman#1041, PostgreSQL 17 altered the behavior where the end WAL of
  a backup is now the currently written WAL file, rather than the last completed one.
  On servers with minimal activity, this current WAL file might not be completed or
  archived promptly, leading to the backup process stalling indefinitely until a
  pg_switch_wal() occurs.

  More details on the PostgreSQL change can be found at
  `https://www.postgresql.org/docs/release/17.0/`.

  References: BAR-519.

- Snapshot Backup Now Supports Non-Root EBS Volumes of Nitro instances on AWS

  Resolved an issue where snapshot backups failed to detect non-root EBS volumes on
  NVMe (Nitro) devices in AWS. Snapshot backups now work reliably with all non-root
  EBS volumes attached to the instance.

  References: BAR-500.

## 3.14.1 (2025-06-18)

### Bugfixes

- Fix WAL archiving performance issues

  The Barman WAL archiving process was suffering from a performance degradation due to
  processing of WAL files that would not be archived in the current run. There was also an
  oversight in the encryption logic introduced in 3.14, that caused Barman to check
  for encryption in WAL files streamed to the server, which is unnecessary as streamed
  WALs are never GPG-encrypted, nor compressed. With both issues fixed, the archiving
  process will be significantly faster and more resource-efficient.

  Thanks to @thealex55 for the detailed analysis in the issue #1087.

  References: BAR-775.

## 3.14.0 (2025-05-15)

### Notable changes

- Implementation of GPG encryption for tar backups and WAL files

  Implement GPG encryption of tar backups. Encryption starts at the end of the backup,
  encrypting the backup of PGDATA and tablespaces present in the backup directory.
  Encrypted backup files will have the `.gpg` extension added.

  Barman supports the decryption and restoration of GPG-encrypted backups using a
  passphrase obtained through the new `encryption_passphrase_command` configuration
  option. During the restore process, decrypted files are staged in the `local_staging_path`
  setting on the Barman host, ensuring a reliable and safe restore process.

  New configuration options required for encryption and decryption of backups
  and WAL files needed to be added. The new options are `encryption`,
  `encryption_key_id`, and `encryption_passphrase_command`.

  WAL files are all encrypted with GPG when `encryption = gpg`. This includes
  changing the way that xlogdb records are read and written (maintaining backwards
  compatibility), and a new logic to detect when files are encrypted and the
  encryption process itself.

  Decryption of GPG-encrypted WAL files during the restore process when using the
  get-wal and no-get-wal flags of the barman restore command. This extends the
  functionality added for decrypting backups via the
  `encryption_passphrase_command` configuration option.

  There's a new field in `show-backup` to expose if a backup was encrypted, and
  specifies the encryption method that was used, if any.

  The `barman check` command verifies if the user's encryption settings are
  correctly configured in the Barman server and functioning as expected.

  References: BAR-683, BAR-687, BAR-693, BAR-669, BAR-671, BAR-692, BAR-685, BAR-680, BAR-670, BAR-681, BAR-702.

- Deprecation of Python versions 3.6 and 3.7

  As of version 3.14 of Barman, we are deprecating support for Python
  3.6 and 3.7, which are not supported by the Python community anymore.
  Barman still supports Python 3.8 as it's the newest version available on
  RHEL 8 systems which contains all needed modules.

  References: BAR-737.

### Minor changes

- Allow compression level to be specified for WAL compression in Barman server

  Add a new `compression_level` parameter to the Barman configuration.
  This option accepts a valid integer value or one of the predefined options:
  `low`, `medium`, and `high`. Each option corresponds to a different
  level depending on the compression algorithm chosen.

  References: BAR-540.

- Add client-side compression to `barman-wal-archive`

  Client-side compression options have been added to `barman-wal-archive`,
  supporting the same algorithms that are available on a Barman server.
  When enabled, compression is applied on the client side before sending the WAL to
  the Barman server. The `--compression-level` parameter allows specifying a desired
  compression level for the chosen algorithm.

  References: BAR-262.

- Add --compression-level parameter to barman-cloud-wal-archive

  A parameter called `compression-level` was added to `barman-cloud-wal-archive`,
  which allows a level to be specified for the compression algorithm in use.

  References: BAR-557.

- Add Snappy compression algorithm to Barman server

  The Snappy compression, previously only available in `barman-cloud-wal-archive`, is
  now also available for standard Barman server. As with all other algorithms, it can
  be configured by setting `snappy` in the `compression` configuration parameter.

  References: BAR-557.

- Introduce the new `list-processes` sub-command for listing the server processes

  Add a new `list-processes` command that outputs all active subprocesses for
  a Barman server. The command displays each process's PID and task.

  References: BAR-664.

- Introduce the new `terminate-process` sub-command for terminating Barman subprocesses

  Add a new `terminate-process` command that allows users to terminate an active
  Barman subprocess for a given server by specifying its task name. Barman will
  terminate the subprocess as long as it belongs to the specified server and it is
  currently active.

  References: BAR-665.

- Remove the pin from boto3 version used in cloud scripts

  After thorough investigation of issues with boto3 >= 1.36, we've
  decided to remove the pin that kept the dependency at version
  1.35.

  Both AWS and MinIO object stores work correctly with the latest version, and using
  a version of boto3 that is >= 1.36 ensures the Barman cloud scripts work in a
  FIPS-compliant environment.

  References: BAR-637.

### Bugfixes

- Ensure minimum redundancy check considers only 'non-incremental backups'

  An issue was reported where the `minimum_redundancy` rule could be violated due to
  the inclusion of incremental backups in the redundancy count. As an example: in a
  scenario where the catalog contained one full backup and two dependent incremental
  backups, and the user had `minimum_redundancy = 2`, the rule was incorrectly
  considered satisfied. As a result, deleting the full backup triggered cascading
  deletion of its incremental dependents, leaving zero backups in the catalog.

  This issue has been fixed by updating the `minimum_redundancy` logic to consider
  only non-incremental backups (i.e. only full, rsync, snapshot). This ensures that
  full backups cannot be deleted if doing so would violate the configured minimum
  redundancy level.

  References: BAR-707.

- Fix usage of `barman-wal-restore` with `--keep-compression` using `gzip`, `bzip2`, and `pigz` compression algorithms

  Fix an issue in `barman-wal-restore` where, when trying to restore WALs
  compressed with `gzip`, `bzip2` or `pigz` while having `--keep-compression`
  specified, leading to unexpected errors.

  References: BAR-722.

## 3.13.3 (2025-04-24)

### Bugfixes

- Fix local restore of block-level incremental backups

  When performing a local restore of block-level incremental backups, Barman was
  facing errors like the following:

  ```text
  ERROR: Destination directory '/home/vagrant/restore/internal_no_get_wal' must be empty
  ```

  That error was caused by a regression when the option `--staging-wals-directory`
  was introduced in version 3.13.0. Along with it came a new check to ensure the WAL
  destination directory was empty before proceeding. However, when restoring
  block-level incremental backups locally, Barman was setting up the WAL destination
  directory before performing this check, triggering the error above.

  References: BAR-655.

- Fix regression when running `barman-cloud-backup` as a hook

  Barman 3.13.2 changed the location of the `backup.info` metadata file as part
  of the work delivered to fix issues in WORM environments.

  However, those changes introduced a regression when using `barman-cloud-backup`
  as a backup hook in the Barman server: the hook was not aware of the new location
  of the metadata file.

  This update fixes that issue, so `barman-cloud-backup` becomes aware of the new
  folder structure, and properly locates the `backup.info` file, avoiding runtime
  failures.

  References: BAR-696.

- Avoid decompressing partial WAL files when custom compression is configured

  Fixed an issue where Barman attempted to decompress partial WAL files when
  custom compression was configured. Partial WAL files are never compressed,
  so any attempt to decompress them is incorrect and caused errors when using
  the `--partial` flag with `barman-wal-restore` or `barman get-wal`.

  References: BAR-697.

- Fixed `barman-cloud-backup` not recycling temporary part files

  This fixes a `barman-cloud-backup` problem where temporary part files were not
  deleted after being uploaded to the cloud, leading to disk space exhaustion.
  The issue happened only when using Python >= 3.12 and it was due to a change
  in Python that removed the `delete` attribute of named-temporary file
  objects, which Barman used to rely on when performing internal checks.

  References: BAR-674.

- Fixed backup annotations usage in WORM environments

  Barman previously stored backup annotation files, used to track operations like
  `barman keep` and `barman delete`, inside the backup directory itself. These
  annotations help determine whether a backup should be kept or marked for deletion.
  However, in WORM environments, files in the backup directory cannot be modified or
  deleted after a certain period, which caused issues with managing backup states.
  This fix relocates annotation files to a dedicated metadata directory, as to
  ensure that such operations function correctly in WORM environments.

  References: BAR-663.

## 3.13.2 (2025-03-27)

### Minor changes

- Fix errors when using an immutable storage

  Added a new `worm_mode` configuration to enable WORM (Write Once Read Many)
  handling in Barman, allowing it to support backups on immutable storage.

  This fix also provides automatic relocation of the backup.info file in a new
  directory `meta` inside `backup_directory`. This will let Barman update it
  in future when needed.

  Barman will also _not_ purge the wals directory for WAL files that are not
  needed when running the first backup. This will add some extra space
  which will be reclaimed when this first backup is obsolete and removed
  (by that time, the backups and the WALs will be outside the retention
  policy window).

  Added additional notes to the documentation explaining limitations when
  running with an immutable storage for backups. In particular the need
  for a grace period in the immutability of files and the fact that
  `barman keep` is not supported in these environments.

  References: BAR-649, BAR-645, BAR-650, BAR-651, BAR-652.

## 3.13.1 (2025-03-20)

### Minor changes

- Improve behavior of the backup shortcuts `last-full` / `latest-full`

  The shortcuts `last-full` / `latest-full` were retrieving not the last full backup of
  the server, but the last full backup of the server which was eligible as the parent
  for an incremental backup.

  While this was the expected behavior, the feedback from the community has shown that
  it was confusing for the users.

  From now on, the shortcuts `last-full` / `latest-full` will retrieve the last full
  backup of the Barman server, independently if that backup is eligible as the parent
  for an incremental backup or not.

  The eligibility of the full backup as the parent of an incremental backup will still
  be validated by Barman in a later step, and a proper message will be displayed in
  case it doesn't suit as a parent.

  References: BAR-555.

### Bugfixes

- Fix error message when parsing invalid `--target-time` in `barman restore`

  When using the `barman restore` command, the error message when parsing invalid
  `--target-time` string was:

  ```text
  EXCEPTION: local variable 'parsed_target' referenced before assignment
  ```

  That exception was replaced with an understandable error message.

  References: BAR-627.

- Fix mutual exclusive arguments in the cloud restore command

  In the `barman-cloud-restore` command, we were checking that `target_tli` and
  `target_lsn` were mutually exclusive arguments, where the correct pair to check
  would be `target_time` and `target_lsn`.

  References: BAR-624.

- Fix Barman not honoring `custom_decompression_filter`

  Fixed an issue where Barman was not honoring the configured
  `custom_decompression_filter` if the compression algorithm specified
  was natively supported by Barman. Custom filters now take priority
  over native handlers when decompressing WAL files.

  References: BAR-584.

- Fix barman restore with --no-get-wal and --standby

  Fixed an issue where Barman was removing the `pg_wal` directory during
  recovery if `--no-get-wal` and `--standby-mode` were specified together.
  The issue happened due to Barman incorrectly filling the recovery parameters
  referencing `pg_wal`, including `recovery_end_command`, which led to this
  issue. Barman will now ignore filling such parameters as they are not required
  for this specific case.

  References: BAR-630.

- Fix argument parsing issue in `barman restore` and `barman-cloud-restore`

  In Barman 3.13.0, a regression was introduced causing errors when using
  `barman restore` and `barman-cloud-restore` commands. Specifically, the
  `backup_id` positional argument, which was made optional in that version,
  conflicted with other arguments, causing unrecognized arguments and errors.

  For example, running `barman-cloud-restore` like this:

  ```text
  barman-cloud-restore source_url server_name backup_id --cloud-provider aws-s3 recovery_dir
  ```

  Would trigger an error like this:

  ```text
  barman-cloud-restore: error: unrecognized arguments: recovery_dir
  ```

  This fix resolves the issue by making `backup_id` a required argument
  again. Additionally, a new "auto" value is now accepted as a `backup_id`,
  allowing Barman to automatically choose the best backup for restoration
  without needing a specific `backup_id`. This update fixes argument handling
  and still allows a smooth and flexible restoration process for the user.

  References: BAR-596.

## 3.13.0 (2025-02-20)

### Notable changes

- Add new xlogdb_directory configuration

  Introduces a new `xlogdb_directory` configuration option. This parameter can be
  set either globally or per-server, and allows you to specify a custom directory
  for the `xlog.db` file. This file stores metadata of archived WAL files and is used
  internally by Barman in various scenarios. If unset, it defaults to the value of
  `wals_directory`. Additionally, the file was also renamed to contain the server name
  as a prefix.

  References: BAR-483.

- Make "backup_id" optional when restoring a backup

  Historically, Barman always required a "backup_id" to restore a backup, and would
  use that backup as the source for the restore.

  This feature removes the need for specifying which backup to use as a source for
  restore, making it optional.

  This change applies to both Barman and the barman-cloud scripts.

  Now the user is able to restore a backup in the following ways:
    1. Provide a "backup_id"
    2. Do not provide a "backup_id". It will retrieve the most recent backup
    3. Do not provide a "backup_id", but provide a recovery target, such as:
      - "target_time" (mutually exclusive with target_lsn)
        Will get the closest backup prior to the "target_time"
      - "target_lsn" (mutually exclusive with "target_time")
        Will get the closest backup prior to the "target_lsn"
      - "target_tli" (can be used combined with "target_time" or "target_lsn")
        Will get the most recent backup that matches the timeline. If combined with
        other recovery targets, it will get the most recent backup prior to the
        target_time or target_lsn that matches the timeline

  The recovery targets `--target-xid`, `--target-name` and `--target-immediate`
  are not supported, and will error out with a message if used.

  This feature will provide flexibility and ease when restoring a postgres cluster.

  References: BAR-541, BAR-473.

### Minor changes

- Add current active model to `barman show-server` and `barman status`

  Previously, after applying a configuration model, the only way to check
  which model is currently active for a server was via the `barman diagnose`
  command. With this update, the `barman status` and `barman show-server`
  commands now also display the current active configuration model for a
  server, if any.

  References: BAR-524, BAR-400.

- Add `--staging-wal-directory` option to `barman restore` command to allow alternative WAL directory on PITR

  A new command line option `--staging-wal-directory` was added to the `restore`/`recover`
  command to allow an alternative destination directory for WAL files when performing
  PITR. Previously, WAL files were copied to a `barman_wal` directory within
  the restore destination directory. This enhancement provides greater flexibility, such as
  storing WALs on separate partitions during recovery.

  References: BAR-224.

- Pin boto3 version to any version <= 1.35.99

  Boto3 version 1.36 has changed the way S3 integrity is checked making this version
  incompatible with the current Barman code, generating the following error:

    An error occurred (MissingContentLength) when calling the PutObject operation

  As a temporary workaround, the version for boto3 is pinned to any version <= 1.35.99
  until support for 1.36 is implemented in Barman.

  References: BAR-535.

- Make barman-wal-archive smarter when dealing with duplicate WAL files

  Under some corner cases, Postgres could attempt to archive the same WAL twice.
  For example: if `barman-wal-archive` copies the WAL file over to the Barman host,
  but the script is interrupted before reporting success to Postgres. New executions
  of `barman-wal-archive` could fail when trying to archive the same file again
  because the WAL was already copied from Postgres to Barman, but not yet processed by
  the asynchronous Barman WAL archiver.

  This minor change deals with this situation by verifying the checksum of the
  existing and the incoming file. If the checksums match the incoming file is
  ignored, otherwise an output info message is sent and the incoming file is moved to
  the errors directory. The code will exit with 0 in both situations, avoiding WALs
  piling up in the Postgres host due to a failing `archive_command`.

  References: BAR-225.

- Document procedure to clear WAL archive failure check

  While redesigning the Barman docs we missed adding a note advising
  users to run a `switch-wal` command if the server is idle and
  `barman check` returns a failure on "WAL archiving".

  This addresses the gap left from the previous documentation.

  References: BAR-521.

- Delete WALs by deleting the entire directory at once, when possible

  Previously, when WAL files needed to be deleted (e.g., due to deletion of a backup),
  Barman would iterate over every WAL file and delete them individually. This could
  cause performance issues, mainly in systems which use ZFS filesystem. With this
  change, the entire directory will be deleted whenever noticed that all files in
  the directory are no longer needed by Barman.

  References: BAR-511.

- Add support for `DefaultAzureCredential` option on Azure authentication

  Users can now explicitly use Azure's `DefaultAzureCredential` for authentication
  by using the `default` option for `azure_credential` in the server configuration
  or the `--azure-credential default` option in the case of `barman-cloud-*`.
  Previously, that could only be set as a fallback when no credential was provided
  and no environment variables were set.

  References: BAR-539.

- Improve diagnose output for retention policy info

  Improves the output of the barman diagnose command to display a more user-friendly
  string representations. Specifically, "REDUNDANCY 2" is shown instead of
  "redundancy 2 b" for the 'retention_policy' attribute, and "MAIN" is shown instead
  of "simple-wal 2 b" for the 'wal_retention_policy' attribute.

  References: BAR-100.

### Bugfixes

- Fix PITR when using `barman restore` with `--target-tli`

  Barman was not creating the `recovery.signal` nor filling `recovery_target_timeline`
  in `postgresql.auto.conf` in these cases:

  - The only recovery target passed to `barman restore` was `--target-tli`; or
  - `--target-tli` was specified with some other `--target-*` option, but the
    specified target timeline was the same as the timeline of the chosen backup.

  Now, if any `--target-*` option is passed to `barman restore`, that will be
  correctly treated as PITR.

  References: BAR-543.

- Fix bug when AWS 'profile' variable is referenced before assignment

  An issue was introduced by BAR-242 as part of the Barman 3.12.0 release.
  The issue was causing `barman-cloud-backup-delete` (and possibly other
  commands) to fail with errors like this when `--aws-profile` argument or
  `aws_profile` configuration were not set:

  ```bash
  ERROR: Barman cloud backup delete exception: local
  variable 'profile' referenced before assignment`
  ```

  References: BAR-518.

- Fix --zstd flag on barman-cloud-wal-archive

  Fixed a bug with the `--zstd` flag on `barman-cloud-wal-archive` where it was
  essentially being ignored and not really compressing the WAL file before upload.

  References: BAR-567.

## 3.12.1 (2024-12-09)

### Bugfixes

- Add isoformat fields for backup start and end times in json output

  This patch modifies the json output of the infofile object
  adding two new fields: `begin_time_iso` and `end_time_iso`.
  The new fields allow the use of a more standard and timezone aware
  time format, preserving compatibility with previous versions.
  It is worth noting that in the future the iso format for dates will be the
  standard used by barman for storing dates and will be used everywhere
  non human readable output is requested.

  As part of the work, this patch reverts BAR-316, which was introduced on Barman
  3.12.0.

  References: BAR-494.

## 3.12.0 (2024-11-21)

### Minor changes

- Add FIPS support to Barman

  The `md5` hash algorithm is not FIPS compliant, so it is going to be replaced by
  `sha256`. `sha256` is FIPS compliant, vastly used, and is considered secure for most
  practical purposes.
  Up until this release, Barman's WAL archive client used `hashlib.md5` to generate
  checksums for tar files before they were sent to the Barman server. Here, a tar file is
  a file format used for bundling multiple files together with a `MD5SUMS` file that lists
  the checksums and their corresponding paths.
  In this release, the `md5` hashing algorithm is replaced by `sha256` as the default.
  As a result, checksums for the tar files will be calculated using `sha256`, and the
  `MD5SUMS` file will be named `SHA256SUMS`. Barman still has the ability to use the
  nondefault `md5` algorithm and the `MD5SUMS` file from the client if there is a use
  case for it. The user just needs to add the `--md5` flag to the `barman-wal-archive`
  `archive_command`.

  References: BAR-155, CP-34954, CP-34391.

- Removed el7, debian10, and ubuntu1804 support; updated Debian and SLES.

  Support for el7, debian10, and ubuntu1804 has been removed. Additionally, version 12
  and version name "bookworm" has been added for Debian, addressing a previously
  missing entry. The SLES image version has also been updated from sp4 to sp5.

  References: BAR-389.

- Add support for Postgres Extended 17 (PGE) and Postgres Advanced Server 17 (EPAS)

  Tests were conducted on Postgres Extended 17 (PGE) and Postgres Advanced Server 17
  (EPAS), confirming full compatibility with the latest features in Barman. This
  validation ensures that users of the latest version of PGE and EPAS can leverage all the new
  capabilities of Barman with confidence.

  References: BAR-331.

- Improve WAL compression with `zstd`, `lz4` and `xz` algorithms

  Introduced support for xz compression on WAL files. It can be enabled by specifying
  `xz` in the `compression` server parameter. WALs will be compressed when entering
  the Barman's WAL archive. For the cloud, it can be enabled by specifying `--xz`
  when running `barman-cloud-wal-archive`.

  Introduced support for zstandard compression on WAL files. It can be enabled by
  specifying `zstd` in the `compression` server parameter. WALs will be compressed
  when entering the Barman's WAL archive. For the cloud, it can be enabled by
  specifying `--zstd` when running `barman-cloud-wal-archive`.

  Introduced support for lz4 compression on WAL files. It can be enabled by
  specifying `lz4` in the `compression` server parameter. WALs will be compressed
  when entering the Barman's WAL archive. For the cloud, it can be enabled by
  specifying `--lz4` when running `barman-cloud-wal-archive`.

  References: BAR-265, BAR-423, BAR-264.

- Improve WAL upload performance on S3 buckets by avoiding multipart uploads

  Previously, WAL files were being uploaded to S3 buckets using multipart uploads
  provided by the boto3 library via the `upload_fileobj` method. It was noticed that
  multipart upload is slower when used for small files, such as WAL segments,
  compared to when uploading it in a single PUT request.
  This has been improved by avoiding multipart uploads for files smaller than 100MB.
  The average upload time of each WAL file is expected to be reduced by around 15%
  with this change.

  References: BAR-374.

- Modify behavior when enforcing retention policy for `KEEP:STANDALONE` full backups

  When enforcing the retention policy on full backups created with
  `backup_method = postgres`, Barman was previously marking all dependent (child)
  incremental backups as `VALID`, regardless of the KEEP target used. However, this
  approach is incorrect:

  - For backups labeled `KEEP:STANDALONE`, Barman only retains the WAL files needed to
  restore the server to the exact state of that backup. Because these backups are
  self-contained, any dependent child backups are no longer needed once the root
  backup is outside the retention policy.

  - In contrast, backups marked `KEEP:FULL` are intended for point-in-time recovery.
  To support this, Barman retains all WALs, as well as any child backups, to ensure
  the backup's consistency and allow recovery to the latest possible point.

  This distinction ensures that `KEEP:STANDALONE` backups serve as snapshots of a
  specific moment, while `KEEP:FULL` backups retain everything needed for full
  point-in-time recovery.

  References: BAR-366.

- Update documentation and user-facing features for Barman's recovery process.

  Barman docs and the tool itself used to use the terms "recover"/"recovery" both for
  referencing:

  - The Postgres recovery process;
  - The process of restoring a backup and preparing it for recovery.

  Both the code and documentation have been revised to accurately reflect the usage of
  the terms "restore" and "recover"/"recovery".

  Also, the `barman recover` command was renamed to `barman restore`. The old name is
  still kept as an alias for backward compatibility.

  References: BAR-337.

- Add --keep-compression flag to barman-wal-restore and get-wal

  A new `--keep-compression` option has been added to both `barman-wal-restore` and
  `get-wal`. This option controls whether compressed WAL files should be decompressed
  on the Barman server before being fetched. When specified with `get-wal`, default
  decompression is skipped, and the output is the WAL file content in its original
  state. When specified with `barman-wal-restore`, the WAL file is fetched as-is and,
  if compressed, decompressed on the client side.

  References: BAR-435.

- Ransomware protection - Add AWS Snapshot Lock Support

  Barman now supports AWS EBS Snapshot Lock, a new integrated feature to prevent
  accidental or malicious deletions of Amazon EBS snapshots. When a snapshot is
  locked, it can't be deleted by any user but remains fully accessible for use. This
  feature enables you to store snapshots in WORM (Write-Once-Read-Many) format for a
  specified duration, helping to meet regulatory requirements by keeping the data
  secure and tamper-proof until the lock expires.

  Special thanks to Rui Marinho, our community contributor who started this feature.

  References: BAR-242.

- Prevent orphan files from being left from a crash while deleting a backup

  This commit fixes an issue where backups could leave behind files if the system
  crashed during the deletion of a backup.

  Now, when a backup is deleted, it will get a "delete marker" at the start.
  If a crash happens while the backup is being deleted, the marker will help
  recognize incomplete backup removals when the server restarts.

  The Barman cron job has been updated to look for these deleted markers. If it finds
  a backup with a "delete marker", it will complete the process.

  References: BAR-244.

- Add support for using tags with snapshots

  Barman now supports tagging the snapshots when creating backups using the
  barman-cloud-backup script command. A new argument called --tags was added.

  Special thanks to Rui Marinho, our community contributor who started this feature.

  References: BAR-417.

- Use ISO format instead of ctime when producing JSON output of Barman cloud commands

  The ctime format has no information about the time zone associated with the timestamp.
  Besides that, that format is better suited for human consumption. For machine
  consumption the ISO format is better suited.

  References: BAR-316.

### Bugfixes

- Fix barman check which returns wrong results for Replication Slot

  Previously, when using architectures which backup from a standby node and stream WALs
  from the primary, Barman would incorrectly use `conninfo` (pointing to a standby server)
  for replication checks, leading to errors such as:

  `replication slot (WAL streaming): FAILED (replication slot 'barman' doesn't exist.
  Please execute 'barman receive-wal --create-slot pg17')`

  This fixes the following issue
  [#1024](https://github.com/EnterpriseDB/barman/issues/1024) by ensuring
  `wal_conninfo` is used for WAL replication checks if it's set.

  `wal_conninfo` takes precedence over `wal_streaming_conninfo`, when both are set.
  With this change, if only `wal_conninfo` is set, it will be used and will not fall
  back to `conninfo`.

  Also, in the documentation, changes were made so it is explicit that when `conninfo`
  points to a standby server, `wal_conninfo` must be set and used for accurate
  replication status checks.

  References: BAR-409.

- Fix missing options for `barman keep`

  The error message that the Barman CLI emitted when running `barman keep`
  without any options suggested there were shortcut aliases for status and
  release. These aliases, -s and -r, do not exist, so the error message was
  misleading.
  This fixes the issue by including these short options in the Barman CLI,
  aligning it with other tools like `barman-cloud-backup-keep`, where these
  shortcuts already exist.

  References: BAR-356.

- Lighten standby checks related to conninfo and primary_conninfo

  When backing up a standby server, Barman performs some checks to assert
  that `conninfo` is really pointing to a standby (in recovery mode) and
  that `primary_conninfo` is pointing to a primary (not in recovery).

  The problem, as reported in the issues #704 and #744, is that when a
  failover occurs, the `conninfo` will now be pointing to a primary
  instead and the checks will start failing, requiring the user to change
  Barman configs manually whenever a failover occurs.

  This fix solved the issue by making such checks non-critical, which
  means they will still fail but Barman will keep operating regardless.
  Essentially, Barman will ignore `primary_conninfo` if `conninfo` does
  not point to a standby. Warnings about this misconfiguration will also
  be emitted whenever running any Barman command so the user can be aware.

  References: BAR-348.

- Check for USAGE instead of MEMBER when calling pg_has_role in Barman

  To work correctly Barman database user needs to be included in some roles. Barman was
  verifying the conditions was satisfied by calling `pg_has_role` in Postgres. However,
  it was check for the `MEMBER` privilege instead of `USAGE`. This oversight was fixed.

  This change is a contribution from @RealGreenDragon.

  References: BAR-489.

## 3.11.1 (2024-08-22)

### Bugfixes

- Fix failures in `barman-cloud-backup-delete`. This command was failing when
  applying retention policies due to a bug introduced by the previous release.

## 3.11.0 (2024-08-22)

### Notable changes

- Add support for Postgres 17+ incremental backups. This major feature is
  composed of several small changes:

  - Add `--incremental` command-line option to `barman backup` command. This is
    used to specify the parent backup when taking an incremental backup. The
    parent can be either a full backup or another incremental backup.

  - Add `latest-full` shortcut backup ID. Along with `latest`, this can be used
    as a shortcut to select the parent backup for an incremental backup. While
    `latest` takes the latest backup independently if it is full or incremental,
    `latest-full` takes the latest full backup.

  - `barman keep` command can only be applied to full backups when
    `backup_method = postgres`.

  - Retention policies do not take incremental backups into consideration. As
    incremental backups cannot be recovered without having the complete chain of
    backups available up to the full backup, only full backups account for
    retention policies. If a full backup has dependent incremental backups and the
    retention policy is applied, the full backup will propagate its status to the
    associated incremental backups. When the full backup is flagged with any `KEEP`
    target, Barman will set the status of all related incremental backups to `VALID`.

  - When deleting a backup all the incremental backups depending on it, if any,
    are also removed.

  - `barman recover` needs to combine the full backup with the chain of incremental
    backups when recovering. The new CLI option `--local-staging-path`, and the
    corresponding `local_staging_path` configuration option, are used to specify
    the path in the Barman host where the backups will be combined when recovering
    an incremental backup.

- Changes to `barman show-backup` output:

  - Add the “Estimated cluster size” field. It's useful to have an estimation
    of the data directory size of a cluster when restoring a backup. It’s
    particularly useful when recovering compressed backups or incremental
    backups, situations where the size of the backup doesn’t reflect the size of the
    data directory in Postgres. In JSON format, this is stored as
    `cluster_size`.

  - Add the “WAL summarizer” field. This field shows if `summarize_wal` was
    enabled in Postgres at the time the backup was taken. In JSON format, this
    is stored as `server_information.summarize_wal`. This field is omitted for
    Postgres 16 and older.

  - Add “Data checksums” field. This shows if `data_checkums` was enabled in
    Postgres at the time the backup was taken. In JSON format, this is stored as
    `server_information.data_checksums`.

  - Add the “Backup method” field. This shows the backup method used for this
    backup. In JSON format, this is stored as
    `base_backup_information.backup_method`.

  - Rename the field “Disk Usage” as “Backup Size”. The latter provides a more
    comprehensive name which represents the size of the backup in the Barman
    host. The JSON field under `base_backup_information` was also renamed from
    `disk_usage` to `backup_size`.

  - Add the “WAL size” field. This shows the size of the WALs required by the
    backup. In JSON format, this is stored as
    `base_backup_information.wal_size`.

  - Refactor the field “Incremental size”. It is now named “Resources saving”
    and it now shows an estimation of resources saved when taking incremental
    backups with `rsync` or `pg_basebackup`. It compares the backup size with
    the estimated cluster size to estimate the amount of disk and network
    resources that were saved by taking an incremental backup. In JSON format,
    the field was renamed from `incremental_size` to `resource_savings` under
    `base_backup_information`.

  - Add the `system_id` field to the JSON document. This field contains the
    system identifier of Postgres. It was present in console format, but was
    missing in JSON format.

  - Add fields related with Postgres incremental backups:

    - “Backup type”: indicates if the Postgres backup is full or incremental. In
      JSON format, this is stored as `backup_type` under `base_backup_information`.

    - “Root backup”: the ID of the full backup that is the root of a chain of
      one or more incremental backups. In JSON format, this is stored as
      `catalog_information.root_backup_id`.

    - “Parent backup”: the ID of the full or incremental backup from which this
      incremental backup was taken. In JSON format, this is stored as
      `catalog_information.parent_backup_id`.

    - “Children Backup(s)”: the IDs of the incremental backups that were taken
      with this backup as the parent. In JSON format, this is stored as
      `catalog_information.children_backup_ids`.

    - “Backup chain size”: the number of backups in the chain from this
      incremental backup up to the root backup. In JSON format, this is
      stored as `catalog_information.chain_size`.

- Changes to `barman list-backup` output:

  - It now includes the backup type in the JSON output, which can be either
    `rsync` for backups taken with rsync, `full` or `incremental` for backups
    taken with `pg_basebackup`, or `snapshot` for cloud snapshots. When printing
    to the console the backup type is represented by the corresponding labels
    `R`, `F`, `I` or `S`.

  - Remove tablespaces information from the output. That was bloating the
    output. Tablespaces information can still be found in the output of
    `barman show-backup`.

- Always set a timestamp with a time zone when configuring
  `recovery_target_time` through `barman recover`. Previously, if no time zone
  was explicitly set through `--target-time`, Barman would configure
  `recovery_target_time` without a time zone in Postgres. Without a time zone,
  Postgres would assume whatever is configured through `timezone` GUC in
  Postgres. From now on Barman will issue a warning and configure
  `recovery_target_time` with the time zone of the Barman host if no time zone
  is set by the user through `--target-time` option.

- When recovering a backup with the “no get wal” approach and `--target-lsn` is set,
  copy only the WAL files required to reach the configured target. Previously
  Barman would copy all the WAL files from its archive to Postgres.

- When recovering a backup with the “no get wal” approach and `--target-immediate`
  is set, copy only the WAL files required to reach the consistent point.
  Previously Barman would copy all the WAL files from its archive to Postgres.

- `barman-wal-restore` now moves WALs from the spool directory to `pg_wal`
  instead of copying them. This can improve performance if the spool directory
  and the `pg_wal` directory are in the same partition.

- `barman check-backup` now shows the reason why a backup was marked as `FAILED`
  in the output and logs. Previously for a user to know why the backup was
  marked as `FAILED`, they would need to run `barman show-backup` command.

- Add configuration option `aws_await_snapshots_timeout` and the corresponding
  `--aws-await-snapshots-timeout` command-line option on `barman-cloud-backup`.
  This specifies the timeout in seconds to wait for snapshot backups to reach
  the completed state.

- Add a keep-alive mechanism to rsync-based backups. Previously the Postgres
  session created by Barman to run `pg_backup_start()` and `pg_backup_stop()` would
  stay idle for as long as the base backup copy would take. That could lead to a
  firewall or router dropping the connection because it was idle for a long
  time. The keep-alive mechanism sends heartbeat queries to Postgres
  through that connection, thus reducing the likelihood of a connection
  getting dropped. The interval between heartbeats can be controlled through the new
  configuration option `keepalive_interval` and the corresponding CLI
  option `--keepalive-interval` of the `barman backup` command.

### Bugfixes

- When recovering a backup with the “no get wal” approach and `--target-time`
  set, copy all WAL files. Previously Barman would attempt to “guess” the WAL
  files required by Postgres to reach the configured target time. However,
  the mechanism was not robust enough as it was based on the stats of the WAL
  file in the Barman host (more specifically the creation time). For example:
  if there were archiving or streaming lag between Postgres and Barman, that
  could be enough for recovery to fail because Barman would miss to copy all
  the required WAL files due to the weak check based on file stats.

- Pin `python-snappy` to `0.6.1` when running Barman through Python 3.6 or
older. Newer versions of `python-snappy` require `cramjam` version `2.7.0` or
newer, and these are only available for Python 3.7 or newer.

- `barman receive-wal` now exits with code `1` instead of `0` in the following
  cases:

  - Being unable to run with `--reset` flag because `pg_receivewal` is
    running.

  - Being unable to start `pg_receivewal` process because it is already
    running.

- Fix and improve information about Python in `barman diagnose` output:

  - The command now makes sure to use the same Python interpreter under which
    Barman is installed when outputting the Python version through
    `python_ver` JSON key. Previously, if an environment had multiple Python
    installations and/or virtual environments, the output could eventually be
    misleading, as it could be fetched from a different Python interpreter.

  - Added a `python_executable` key to the JSON output. That contains the path
    to the exact Python interpreter being used by Barman.

## 3.10.1 (2024-06-12)

### Bugfixes

- Make `argcomplete` optional to avoid installation issues on some
  platforms.
- Load `barman.auto.conf` only when the file exists.
- Emit a warning when the `cfg_changes.queue` file is malformed.
- Correct in documentation the postgresql version where
  `pg_checkpoint` is available.
- Add `--no-partial` option to `barman-cloud-wal-restore`.

## 3.10.0 (2024-01-24)

### Notable changes

- Limit the average bandwidth used by `barman-cloud-backup` when backing
  up to either AWS S3 or Azure Blob Storage according to the value set by
  a new CLI option `--max-bandwidth`.

- Add the new configuration option `lock_directory_cleanup`
  That enables cron to automatically clean up the barman_lock_directory
  from unused lock files.

- Add support for a new type of configuration called `model`.
  The model acts as a set of overrides for configuration options
  for a given Barman server.

- Add a new barman command `barman config-update` that allows the creation
  and the update of configurations using JSON

### Bugfixes

- Fix a bug that caused `--min-chunk-size` to be ignored when using
  barman-cloud-backup as hook script in Barman.

## 3.9.0 (2023-10-03)

### Notable changes

- Allow `barman switch-wal --force` to be run against PG>=14 if the
  user has the `pg_checkpoint` role (thanks to toydarian for this patch).

- Log the current check at `info` level when a check timeout occurs.

- The minimum size of an upload chunk when using `barman-cloud-backup`
  with either S3 or Azure Blob Storage can now be specified using the
  `--min-chunk-size` option.

- `backup_compression = none` is supported when using `pg_basebackup`.

- For PostgreSQL 15 and later: the allowed `backup_compression_level`
  values for `zstd` and `lz4` have been updated to match those allowed by
  `pg_basebackup`.

- For PostgreSQL versions earlier than 15: `backup_compression_level = 0`
  can now be used with `backup_compression = gzip`.

### Bugfixes

- Fix `barman recover` on platforms where Multiprocessing uses spawn by
  default when starting new processes.

## 3.8.0 (2023-08-31)

### Notable changes

- Clarify package installation. barman is packaged with default python version
  for each operating system.

- The `minimum-redundancy` option is added to `barman-cloud-backup-delete`.
  It allows to set the minimum number of backups that should always be available.

- Add a new `primary_checkpoint_timeout` configuration option. Allows define
  the amount of seconds that Barman will wait at the end of a backup if no
  new WAL files are produced, before forcing a checkpoint on the primary server.

### Bugfixes

- Fix race condition in barman retention policies application. Backup
  deletions will now raise a warning if another deletion is in progress
  for the requested backup.

- Fix `barman-cloud-backup-show` man page installation.

## 3.7.0 (2023-07-25)

### Notable changes

- Support is added for snapshot backups on AWS using EBS volumes.

- The `--profile` option in the `barman-cloud-*` scripts is renamed
  `--aws-profile`. The old name is deprecated and will be removed in
  a future release.

- Backup manifests can now be generated automatically on completion
  of a backup made with `backup_method = rsync`. This is enabled by
  setting the `autogenerate_manifest` configuration variable and can
  be overridden using the `--manifest` and `--no-manifest` CLI options.

### Bugfixes

- The `barman-cloud-*` scripts now correctly use continuation
  tokens to page through objects in AWS S3-compatible object
  stores. This fixes a bug where `barman-cloud-backup-delete`
  would only delete the oldest 1000 eligible WALs after backup
  deletion.

- Minor documentation fixes.

## 3.6.0 (2023-06-15)

### Notable changes

- PostgreSQL version 10 is no longer supported.

- Support is added for snapshot backups on Microsoft Azure using
  Managed Disks.

- The `--snapshot-recovery-zone` option is renamed `--gcp-zone` for
  consistency with other provider-specific options. The old name
  is deprecated and will be removed in a future release.

- The `snapshot_zone` option and `--snapshot-zone` argument are
  renamed `gcp_zone` and `--gcp-zone` respectively. The old names
  are deprecated and will be removed in a future release.

- The `snapshot_gcp_project` option and `--snapshot-gcp-project`
  argument are renamed to `gcp_project` and `--gcp-project`. The
  old names are deprecated and will be removed in a future release.

### Bugfixes

- Barman will no longer attempt to execute the `replication-status`
  command for a passive node.

- The `backup_label` is deleted from cloud storage when a
  snapshot backup is deleted with `barman-cloud-backup-delete`.

- Man pages for the `generate-manifest` and `verify-backup`
  commands are added.

- Minor documentation fixes.

## 3.5.0 (2023-03-29)

### Notable changes

- Python 2.7 is no longer supported. The earliest Python version
  supported is now 3.6.

- The `barman`, `barman-cli` and `barman-cli-cloud` packages for
  EL7 now require python 3.6 instead of python 2.7. For other
  supported platforms, Barman packages already require python
  versions 3.6 or later so packaging is unaffected.

- Support for PostgreSQL 10 will be discontinued in future Barman
  releases; 3.5.x is the last version of Barman with support for
  PostgreSQL 10.

- Backups and WALs uploaded to Google Cloud Storage can now be
  encrypted using a specific KMS key by using the `--kms-key-name`
  option with `barman-cloud-backup` or `barman-cloud-wal-archive`.

- Backups and WALs uploaded to AWS S3 can now be encrypted using a
  specific KMS key by using the `--sse-kms-key-id` option with
  `barman-cloud-backup` or `barman-cloud-wal-archive` along with
  `--encryption=aws:kms`.

- Two new configuration options are provided which make it possible
  to limit the rate at which parallel workers are started during
  backups with `backup_method = rsync` and recoveries.
  `parallel_jobs_start_batch_size` can be set to limit the amount of
  parallel workers which will be started in a single batch, and
  `parallel_jobs_start_batch_period` can be set to define the time
  in seconds over which a single batch of workers will be started.
  These can be overridden using the arguments `--jobs-start-batch-size`
  and `--jobs-start-batch-period` with the `barman backup` and
  `barman recover` commands.

- A new option `--recovery-conf-filename` is added to `barman recover`.
  This can be used to change the file to which Barman should write the
  PostgreSQL recovery options from the default `postgresql.auto.conf`
  to an alternative location.

### Bugfixes

- Fix a bug which prevented `barman-cloud-backup-show` from
  displaying the backup metadata for backups made with
  `barman backup` and uploaded by `barman-cloud-backup` as a
  post-backup hook script.

- Fix a bug where the PostgreSQL connection used to validate backup
  compression settings was left open until termination of the
  Barman command.

- Fix an issue which caused rsync-concurrent backups to fail when
  running for a duration greater than `idle_session_timeout`.

- Fix a bug where the backup name was not saved in the backup
  metadata if the `--wait` flag was used with `barman backup`.

- Thanks to mojtabash78, mhkarimi1383, epolkerman, barthisrael and
  hzetters for their contributions.

## 3.4.0 (2023-01-26)

### Notable changes

- This is the last release of Barman which will support Python 2 and
  new features will henceforth require Python 3.6 or later.

- A new `backup_method` named `snapshot` is added. This will create
  backups by taking snapshots of cloud storage volumes. Currently
  only Google Cloud Platform is supported however support for AWS
  and Azure will follow in future Barman releases. Note that this
  feature requires a minimum Python version of 3.7. Please see the
  Barman manual for more information.

- Support for snapshot backups is also added to `barman-cloud-backup`,
  with minimal support for restoring a snapshot backup added to
  `barman-cloud-restore`.

- A new command `barman-cloud-backup-show` is added which displays
  backup metadata stored in cloud object storage and is analogous to
  `barman show-backup`. This is provided so that snapshot metadata
  can be easily retrieved at restore time however it is also a
  convenient way of inspecting metadata for any backup made with
  `barman-cloud-backup`.

- The instructions for installing Barman from RPMs in the docs are
  updated.

- The formatting of NFS requirements in the docs is fixed.

- Supported PostgreSQL versions are updated in the docs (this is a
  documentation fix only - the minimum supported major version is
  still 10).

## 3.3.0 (2022-12-14)

### Notable changes

- A backup can now be given a name at backup time using the new
  `--name` option supported by the `barman backup` and
  `barman-cloud-backup` commands. The backup name can then be used
  in place of the backup ID when running commands to interact with
  backups. Additionally, the commands to list and show backups have
  been been updated to include the backup name in the plain text and
  JSON output formats.

- Stricter checking of PostgreSQL version to verify that Barman is
  running against a supported version of PostgreSQL.

### Bugfixes

- Fix inconsistencies between the barman cloud command docs and
  the help output for those commands.

- Use a new PostgreSQL connection when switching WALs on the
  primary during the backup of a standby to avoid undefined
  behaviour such as `SSL error` messages and failed connections.

- Reduce log volume by changing the default log level of stdout
  for commands executed in child processes to `DEBUG` (with the
  exception of `pg_basebackup` which is deliberately logged at
  `INFO` level due to it being a long-running process where it is
  frequently useful to see the output during the execution of the
  command).

## 3.2.0 (2022-10-20)

### Notable changes

- `barman-cloud-backup-delete` now accepts a `--batch-size` option
  which determines the maximum number of objects deleted in a single
  request.

- All `barman-cloud-*` commands now accept a `--read-timeout` option
  which, when used with the `aws-s3` cloud provider, determines the
  read timeout used by the boto3 library when making requests to S3.

### Bugfixes

- Fix the failure of `barman recover` in cases where
  `backup_compression` is set in the Barman configuration but the
  PostgreSQL server is unavailable.

## 3.1.0 (2022-09-14)

### Notable changes

- Backups taken with `backup_method = postgres` can now be compressed
  using lz4 and zstd compression by setting `backup_compression = lz4`
  or `backup_compression = zstd` respectively. These options are only
  supported with PostgreSQL 15 (beta) or later.

- A new option `backup_compression_workers` is available which sets
  the number of threads used for parallel compression. This is
  currently only available with `backup_method = postgres` and
  `backup_compression = zstd`.

- A new option `primary_conninfo` can be set to avoid the need for
  backups of standbys to wait for a WAL switch to occur on the primary
  when finalizing the backup. Barman will use the connection string
  in `primary_conninfo` to perform WAL switches on the primary when
  stopping the backup.

- Support for certain Rsync versions patched for CVE-2022-29154 which
  require a trailing newline in the `--files-from` argument.

- Allow `barman receive-wal` maintenance options (`--stop`, `--reset`,
  `--drop-slot` and `--create-slot`) to run against inactive servers.

- Add `--port` option to `barman-wal-archive` and `barman-wal-restore`
  commands so that a custom SSH port can be used without requiring any
  SSH configuration.

- Various documentation improvements.

- Python 3.5 is no longer supported.

### Bugfixes

- Ensure PostgreSQL connections are closed cleanly during the
  execution of `barman cron`.

- `barman generate-manifest` now treats pre-existing
  backup_manifest files as an error condition.

- backup_manifest files are renamed by appending the backup ID
  during recovery operations to prevent future backups including
  an old backup_manifest file.

- Fix epoch timestamps in json output which were not
  timezone-aware.

- The output of `pg_basebackup` is now written to the Barman
  log file while the backup is in progress.

- We thank barthisrael, elhananjair, kraynopp, lucianobotti, and mxey
  for their contributions to this release.

## 3.0.1 (2022-06-27)

### Bugfixes

- Fix package signing issue in PyPI (same sources as 3.0.0)

## 3.0.0 (2022-06-23)

### Breaking changes

- PostgreSQL versions 9.6 and earlier are no longer
  supported. If you are using one of these versions you will need to
  use an earlier version of Barman.

- The default backup mode for Rsync backups is now
  concurrent rather than exclusive. Exclusive backups have been
  deprecated since PostgreSQL 9.6 and have been removed in PostgreSQL
  15. If you are running Barman against PostgreSQL versions earlier
  than 15 and want to use exclusive backups you will now need to set
  `exclusive_backup` in `backup_options`.

- The backup metadata stored in the `backup.info` file
  for each backup has an extra field. This means that earlier versions
  of Barman will not work in the presence of any backups taken with
  3.0.0. Additionally, users of pg-backup-api will need to upgrade it
  to version 0.2.0 so that pg-backup-api can work with the updated
  metadata.

### Notable changes

- Backups taken with `backup_method = postgres` can now be compressed
  by pg_basebackup by setting the `backup_compression` config option.
  Additional options are provided to control the compression level,
  the backup format and whether the pg_basebackup client or the
  PostgreSQL server applies the compression. NOTE: Recovery of these
  backups requires Barman to stage the compressed files on the recovery
  server in a location specified by the `recovery_staging_path` option.

- Add support for PostgreSQL 15. Exclusive backups are not supported
  by PostgreSQL 15 therefore Barman configurations for PostgreSQL 15
  servers are not allowed to specify `exclusive_backup` in
  `backup_options`.

- Use custom_compression_magic, if set, when identifying compressed
  WAL files. This allows Barman to correctly identify uncompressed
  WALs (such as `*.partial` files in the `streaming` directory) and
  return them instead of attempting to decompress them.

### Minor changes

- Various documentation improvements.

### Bugfixes

- Fix an ordering bug which caused Barman to log the message
  "Backup failed issuing start backup command." while handling a
  failure in the stop backup command.

- Fix a bug which prevented recovery using `--target-tli` when
  timelines greater than 9 were present, due to hexadecimal values
  from WAL segment names being parsed as base 10 integers.

- Fix an import error which occurs when using barman cloud with
  certain python2 installations due to issues with the enum34
  dependency.

- Fix a bug where Barman would not read more than three bytes from
  a compressed WAL when attempting to identify the magic bytes. This
  means that any custom compressed WALs using magic longer than three
  bytes are now decompressed correctly.

- Fix a bug which caused the `--immediate-checkpoint` flag to be
  ignored during backups with `backup_method = rsync`.

## 2.19 (2022-03-09)

### Notable changes

- Change `barman diagnose` output date format to ISO8601.

- Add Google Cloud Storage (GCS) support to barman cloud.

- Support `current` and `latest` recovery targets for the `--target-tli`
  option of `barman recover`.

- Add documentation for installation on SLES.

### Bugfixes

- `barman-wal-archive --test` now returns a non-zero exit code when
  an error occurs.

- Fix `barman-cloud-check-wal-archive` behaviour when `-t` option is
  used so that it exits after connectivity test.

- `barman recover` now continues when `--no-get-wal` is used and
    `"get-wal"` is not set in `recovery_options`.

- Fix `barman show-servers --format=json ${server}` output for
  inactive server.

- Check for presence of `barman_home` in configuration file.

- Passive barman servers will no longer store two copies of the
  tablespace data when syncing backups taken with
  `backup_method = postgres`.

- We thank richyen for his contributions to this release.

## 2.18 (2022-01-21)

### Notable changes

- Add snappy compression algorithm support in barman cloud (requires the
  optional python-snappy dependency).

- Allow Azure client concurrency parameters to be set when uploading
  WALs with barman-cloud-wal-archive.

- Add `--tags` option in barman cloud so that backup files and archived
  WALs can be tagged in cloud storage (aws and azure).

- Update the barman cloud exit status codes so that there is a dedicated
  code (2) for connectivity errors.

- Add the commands `barman verify-backup` and `barman generate-manifest`
  to check if a backup is valid.

- Add support for Azure Managed Identity auth in barman cloud which can
  be enabled with the `--credential` option.

### Bugfixes

- Change `barman-cloud-check-wal-archive` behavior when bucket does
  not exist.

- Ensure `list-files` output is always sorted regardless of the
  underlying filesystem.

- Man pages for barman-cloud-backup-keep, barman-cloud-backup-delete
  and barman-cloud-check-wal-archive added to Python packaging.

- We thank richyen and stratakis for their contributions to this
  release.

## 2.17 (2021-12-01)

### Notable changes

- Resolves a performance regression introduced in version 2.14 which
  increased copy times for `barman backup` or `barman recover` commands
  when using the `--jobs` flag.

- Ignore rsync partial transfer errors for `sender` processes so that
  such errors do not cause the backup to fail (thanks to barthisrael).

## 2.16 (2021-11-17)

### Notable changes

- Add the commands `barman-check-wal-archive` and `barman-cloud-check-wal-archive`
  to validate if a proposed archive location is safe to use for a new PostgreSQL
  server.

- Allow Barman to identify WAL that's already compressed using a custom
  compression scheme to avoid compressing it again.

- Add `last_backup_minimum_size` and `last_wal_maximum_age` options to
  `barman check`.

### Bugfixes

- Use argparse for command line parsing instead of the unmaintained
  argh module.

- Make timezones consistent for `begin_time` and `end_time`.

- We thank chtitux, George Hansper, stratakis, Thoro, and vrms for their
  contributions to this release.

## 2.15 (2021-10-12)

### Notable changes

- Add plural forms for the `list-backup`, `list-server` and
  `show-server` commands which are now `list-backups`, `list-servers`
  and `show-servers`. The singular forms are retained for backward
  compatibility.

- Add the `last-failed` backup shortcut which references the newest
  failed backup in the catalog so that you can do:

  - `barman delete <SERVER> last-failed`

### Bugfixes

- Tablespaces will no longer be omitted from backups of EPAS
  versions 9.6 and 10 due to an issue detecting the correct version
  string on older versions of EPAS.

## 2.14 (2021-09-22)

### Notable changes

- Add the `barman-cloud-backup-delete` command which allows backups in
  cloud storage to be deleted by specifying either a backup ID or a
  retention policy.

- Allow backups to be retained beyond any retention policies in force by
  introducing the ability to tag existing backups as archival backups
  using `barman keep` and `barman-cloud-backup-keep`.

- Allow the use of SAS authentication tokens created at the restricted
  blob container level (instead of the wider storage account level) for
  Azure blob storage

- Significantly speed up `barman restore` into an empty directory for
  backups that contain hundreds of thousands of files.

### Bugfixes

- The backup privileges check will no longer fail if the user lacks
  "userepl" permissions and will return better error messages if any
  required permissions are missing (#318 and #319).

## 2.13 (2021-07-26)

### Notable changes

- Add Azure blob storage support to barman-cloud

- Support tablespace remapping in barman-cloud-restore via
  `--tablespace name:location`

- Allow barman-cloud-backup and barman-cloud-wal-archive to run as
  Barman hook scripts, to allow data to be relayed to cloud storage
  from the Barman server

### Bugfixes

- Stop backups failing due to idle_in_transaction_session_timeout
  <https://github.com/EnterpriseDB/barman/issues/333>

- Fix a race condition between backup and archive-wal in updating
  xlog.db entries (#328)

- Handle PGDATA being a symlink in barman-cloud-backup, which led to
  "seeking backwards is not allowed" errors on restore (#351)

- Recreate pg_wal on restore if the original was a symlink (#327)

- Recreate pg_tblspc symlinks for tablespaces on restore (#343)

- Make barman-cloud-backup-list skip backups it cannot read, e.g.,
  because they are in Glacier storage (#332)

- Add `-d database` option to barman-cloud-backup to specify which
  database to connect to initially (#307)

- Fix "Backup failed uploading data" errors from barman-cloud-backup
  on Python 3.8 and above, caused by attempting to pickle the boto3
  client (#361)

- Correctly enable server-side encryption in S3 for buckets that do
  not have encryption enabled by default.

  In Barman 2.12, barman-cloud-backup's `--encryption` option did
  not correctly enable encryption for the contents of the backup if
  the backup was stored in an S3 bucket that did not have encryption
  enabled. If this is the case for you, please consider deleting
  your old backups and taking new backups with Barman 2.13.

  If your S3 buckets already have encryption enabled by default
  (which we recommend), this does not affect you.

## 2.12.1 (2021-06-30)

### Bugfixes

- Allow specifying target-tli with other `target-*` recovery options.
- Fix incorrect NAME in barman-cloud-backup-list manpage.
- Don't raise an error if SIGALRM is ignored.
- Fetch wal_keep_size, not wal_keep_segments, from Postgres 13.

## 2.12 (2020-11-05)

### Notable changes

- Introduce a new backup_method option called local-rsync which
  targets those cases where Barman is installed on the same server
  where PostgreSQL is and directly uses rsync to take base backups,
  bypassing the SSH layer.

### Bugfixes

- Avoid corrupting boto connection in worker processes.
- Avoid connection attempts to PostgreSQL during tests.

## 2.11 (2020-07-09)

### Notable changes

- Introduction of the barman-cli-cloud package that contains all cloud
  related utilities.

- Add barman-cloud-wal-restore to restore a WAL file previously
  archived with barman-cloud-wal-archive from an object store.

- Add barman-cloud-restore to restore a backup previously taken with
  barman-cloud-backup from an object store.

- Add barman-cloud-backup-list to list backups taken with
  barman-cloud-backup in an object store.

- Add support for arbitrary archive size for barman-cloud-backup.

- Add support for --endpoint-url option to cloud utilities.

- Remove strict superuser requirement for PG 10+ (by Kaarel Moppel).

- Add --log-level runtime option for barman to override default log
  level for a specific command.

- Support for PostgreSQL 13

### Bugfixes

- Suppress messages and warning with SSH connections in barman-cli
  (GH-257).
- Fix a race condition when retrieving uploaded parts in
  barman-cloud-backup (GH-259).
- Close the PostgreSQL connection after a backup (GH-258).
- Check for uninitialized replication slots in receive-wal --reset
  (GH-260).
- Ensure that begin_wal is valorised before acting on it (GH-262).
- Fix bug in XLOG/WAL arithmetic with custom segment size (GH-287).
- Fix rsync compatibility error with recent rsync.
- Fix PostgreSQLClient version parsing.
- Fix PostgreSQL exception handling with non ASCII messages.
- Ensure each postgres connection has an empty search_path.
- Avoid connecting to PostgreSQL while reading a backup.info file.

If you are using already `barman-cloud-wal-archive` or `barman-cloud-backup`
installed via RPM/Apt package and you are upgrading your system, you
must install the barman-cli-cloud package. All cloud related tools are
now part of the barman-cli-cloud package, including
`barman-cloud-wal-archive` and `barman-cloud-backup` that were previously
shipped with `barman-cli`. The reason is complex dependency management of
the boto3 library, which is a requirement for the cloud utilities.

## 2.10 (2019-12-05)

### Notable changes

- Pull .partial WAL files with get-wal and barman-wal-restore,
  allowing restore_command in a recovery scenario to fetch a partial
  WAL file's content from the Barman server. This feature simplifies
  and enhances RPO=0 recovery operations.

- Store the PostgreSQL system identifier in the server directory and
  inside the backup information file. Improve check command to verify
  the consistency of the system identifier with active connections
  (standard and replication) and data on disk.

- A new script called barman-cloud-wal-archive has been added to the
  barman-cli package to directly ship WAL files from PostgreSQL (using
  archive_command) to cloud object storage services that are
  compatible with AWS S3. It supports encryption and compression.

- A new script called barman-cloud-backup has been added to the
  barman-cli package to directly ship base backups from a local
  PostgreSQL server to cloud object storage services that are
  compatible with AWS S3. It supports encryption, parallel upload,
  compression.

- Automated creation of replication slots through the server/global
  option create_slot. When set to auto, Barman creates the replication
  slot, in case streaming_archiver is enabled and slot_name is
  defined. The default value is manual for back-compatibility.

- Add '-w/--wait' option to backup command, making Barman wait for all
  required WAL files to be archived before considering the backup
  completed. Add also the --wait-timeout option (default 0, no
  timeout).

- Redact passwords from Barman output, in particular from
  barman diagnose (InfoSec)

- Improve robustness of receive-wal --reset command, by verifying that
  the last partial file is aligned with the current location or, if
  present, with replication slot's.

- Documentation improvements

### Bugfixes

- Wrong string matching operation when excluding tablespaces
  inside PGDATA (GH-245).
- Minor fixes in WAL delete hook scripts (GH-240).
- Fix PostgreSQL connection aliveness check (GH-239).

## 2.9 (2019-08-01)

### Notable changes

- Transparently support PostgreSQL 12, by supporting the new way of
  managing recovery and standby settings through GUC options and
  signal files (recovery.signal and standby.signal)

- Add --bwlimit command line option to set bandwidth limitation for
  backup and recover commands

- Ignore WAL archive failure for check command in case the latest
  backup is WAITING_FOR_WALS

- Add --target-lsn option to set recovery target Log Sequence Number
  for recover command with PostgreSQL 10 or higher

- Add --spool-dir option to barman-wal-restore so that users can
  change the spool directory location from the default, avoiding
  conflicts in case of multiple PostgreSQL instances on the same
  server (thanks to Drazen Kacar).

- Rename barman_xlog directory to barman_wal

- JSON output writer to export command output as JSON objects and
  facilitate integration with external tools and systems (thanks to
  Marcin Onufry Hlybin). Experimental in this release.

### Bugfixes

- `replication-status` doesn’t show streamers with no slot (GH-222)

- When checking that a connection is alive (“SELECT 1” query),
  preserve the status of the PostgreSQL connection (GH-149). This
  fixes those cases of connections that were terminated due to
  idle-in-transaction timeout, causing concurrent backups to fail.

## 2.8 (2019-05-17)

### Notable changes

- Add support for reuse_backup in geo-redundancy for incremental
  backup copy in passive nodes

- Improve performance of rsync based copy by using strptime instead of
  the more generic dateutil.parser (#210)

- Add ‘--test’ option to barman-wal-archive and barman-wal-restore to
  verify the connection with the Barman server

- Complain if backup_options is not explicitly set, as the future
  default value will change from exclusive_backup to concurrent_backup
  when PostgreSQL 9.5 will be declared EOL by the PGDG

- Display additional settings in the show-server and diagnose
  commands: archive_timeout, data_checksums, hot_standby,
  max_wal_senders, max_replication_slots and wal_compression.

- Merge the barman-cli project in Barman

### Minor changes

- Improve messaging of check --nagios for inactive servers.
- Log remote SSH command with recover command.
- Hide logical decoding connections in replication-status command.

This release officially supports Python 3 and deprecates Python 2 (which
might be discontinued in future releases).

PostgreSQL 9.3 and older is deprecated from this release of Barman.
Support for backup from standby is now limited to PostgreSQL 9.4 or
higher and to WAL shipping from the standby (please refer to the
documentation for details).

### Bugfixes

- Fix encoding error in get-wal on Python 3 (Jeff Janes, #221).
- Fix exclude_and_protect_filter (Jeff Janes, #217).
- Remove spurious message when resetting WAL (Jeff Janes, #215).
- Fix sync-wals error if primary has WALs older than the first
  backup.
- Support for double quotes in synchronous_standby_names setting.

## 2.7 (2019-03-12)

### Notable changes

- Fix error handling during the parallel backup. Previously an
  unrecoverable error during the copy could have corrupted the barman
  internal state, requiring a manual kill of barman process with
  SIGTERM and a manual cleanup of the running backup in PostgreSQL.
  (GH#199).

- Fix support of UTF-8 characters in input and output (GH#194 and
  GH#196).

- Ignore history/backup/partial files for first sync of geo-redundancy
  (GH#198).

- Fix network failure with geo-redundancy causing cron to break
  (GH#202).

- Fix backup validation in PostgreSQL older than 9.2.

- Various documentation fixes.

## 2.6 (2019-02-04)

### Notable changes

- Add support for Geographical redundancy, introducing 3 new commands:
  sync-info, sync-backup and sync-wals. Geo-redundancy allows a Barman
  server to use another Barman server as data source instead of a
  PostgreSQL server.

- Add put-wal command that allows Barman to safely receive WAL files
  via PostgreSQL's archive_command using the barman-wal-archive script
  included in barman-cli.

- Add ANSI colour support to check command.

### Bugfixes

- Fix switch-wal on standby with an empty WAL directory.
- Honour archiver locking in wait_for_wal method.
- Fix WAL compression detection algorithm.
- Fix current_action in concurrent stop backup errors.
- Do not treat lock file busy as an error when validating a backup.

## 2.5 (2018-10-23)

### Notable changes

- Add support for PostgreSQL 11

- Add check-backup command to verify that WAL files required for
  consistency of a base backup are present in the archive. Barman now
  adds a new state (WAITING_FOR_WALS) after completing a base backup,
  and sets it to DONE once it has verified that all WAL files from
  start to the end of the backup exist. This command is included in
  the regular cron maintenance job. Barman now notifies users
  attempting to recover a backup that is in WAITING_FOR_WALS state.

- Allow switch-xlog --archive to work on a standby (just for the
  archive part)

### Bugfixes

- Fix decoding errors reading external commands output (issue
  #174).

- Fix documentation regarding WAL streaming and backup from
  standby.

## 2.4 (2018-05-25)

### Notable changes

- Add standard and retry hook scripts for backup deletion (pre/post).
- Add standard and retry hook scripts for recovery (pre/post).
- Add standard and retry hook scripts for WAL deletion (pre/post).
- Add --standby-mode option to barman recover to add standby_mode = on
  in pre-generated recovery.conf.
- Add --target-action option to barman recover, allowing users to add
  shutdown, pause or promote to the pre-generated recovery.conf file.
- Improve usability of point-in-time recovery with consistency checks
  (e.g. recovery time is after end time of backup).
- Minor documentation improvements.
- Drop support for Python 3.3.

### Bugfixes

- Fix remote get_file_content method (GitHub #151), preventing
  incremental recovery from happening.
- Unicode issues with command (GitHub #143 and #150).
- Add --wal-method=none when pg_basebackup >= 10 (GitHub #133).
- Stop process manager module from overwriting lock files content
- Relax the rules for rsync output parsing
- Ignore vanished files in streaming directory
- Case insensitive slot names (GitHub #170)
- Make DataTransferFailure.from_command_error() more resilient
  (GitHub #86)
- Rename command() to barman_command() (GitHub #118)
- Initialise synchronous standby names list if not set (GitHub #111)
- Correct placeholders ordering (GitHub #138)
- Force datestyle to iso for replication connections
- Returns error if delete command does not remove the backup
- Fix exception when calling is_power_of_two(None)
- Downgraded sync standby names messages to debug (GitHub #89)

## 2.3 (2017-09-05)

### Notable changes

- Add support to PostgreSQL 10

- Follow naming changes in PostgreSQL 10:

  - The switch-xlog command has been renamed to switch-wal.
  - In commands output, the xlog word has been changed to WAL and
    location has been changed to LSN when appropriate.

- Add the --network-compression/--no-network-compression options to
  barman recover to enable or disable network compression at run-time
- Add --target-immediate option to recover command, in order to exit
  recovery when a consistent state is reached (end of the backup,
  available from PostgreSQL 9.4)
- Show cluster state (master or standby) with barman status command
- Documentation improvements

### Bugfixes

- Fix high memory usage with parallel_jobs > 1 (#116)
- Better handling of errors using parallel copy (#114)
- Make barman diagnose more robust with system exceptions
- Let archive-wal ignore files with .tmp extension

## 2.2 (2017-07-17)

### Notable changes

- Implement parallel copy for backup/recovery through the
  parallel_jobs global/server option to be overridden by the --jobs or
  -j runtime option for the backup and recover command. Parallel
  backup is available only for the rsync copy method. By default, it
  is set to 1 (for behaviour compatibility with previous versions).

- Support custom WAL size for PostgreSQL 8.4 and newer. At backup
  time, Barman retrieves from PostgreSQL wal_segment_size and
  wal_block_size values and computes the necessary calculations.

- Improve check command to ensure that incoming directory is empty
  when archiver=off, and streaming directory is empty when
  streaming_archiver=off (#80).

- Add external_configuration to backup_options so that users can
  instruct Barman to ignore backup of configuration files when they
  are not inside PGDATA (default for Debian/Ubuntu installations). In
  this case, Barman does not display a warning anymore.

- Add --get-wal and --no-get-wal options to barman recover

- Add max_incoming_wals_queue global/server option for the check
  command so that a non blocking error is returned in case incoming
  WAL directories for both archiver and the streaming_archiver contain
  more files than the specified value.

- Documentation improvements

- File format changes:

  - The format of backup.info file has changed. For this reason a
    backup taken with Barman 2.2 cannot be read by a previous
    version of Barman. But, backups taken by previous versions can
    be read by Barman 2.2.

### Bugfixes

- Allow replication-status to work against a standby
- Close any PostgreSQL connection before starting pg_basebackup
  (#104, #108)
- Safely handle paths containing special characters
- Archive .partial files after promotion of streaming source
- Recursively create directories during recovery (SF#44)
- Improve xlog.db locking (#99)
- Remove tablespace_map file during recover (#95)
- Reconnect to PostgreSQL if connection drops (SF#82)

## 2.1 (2017-01-05)

### Notable changes

- Add --archive and --archive-timeout options to switch-xlog command.

- Preliminary support for PostgreSQL 10 (#73).

- Minor additions:

  - Add last archived WAL info to diagnose output.
  - Add start time and execution time to the output of delete
    command.

### Bugfixes

- Return failure for get-wal command on inactive server
- Make streaming_archiver_names and streaming_backup_name options
  global (#57)
- Fix rsync failures due to files truncated during transfer (#64)
- Correctly handle compressed history files (#66)
- Avoid de-referencing symlinks in pg_tblspc when preparing
  recovery (#55)
- Fix comparison of last archiving failure (#40, #58)
- Avoid failing recovery if postgresql.conf is not writable (#68)
- Fix output of replication-status command (#56)
- Exclude files from backups like pg_basebackup (#65, #72)
- Exclude directories from other Postgres versions while copying
  tablespaces (#74)
- Make retry hook script options global

## 2.0 (2016-09-27)

### Notable changes

- Support for pg_basebackup and base backups over the PostgreSQL
  streaming replication protocol with backup_method=postgres
  (PostgreSQL 9.1 or higher required)

- Support for physical replication slots through the slot_name
  configuration option as well as the --create-slot and --drop-slot
  options for the receive-wal command (PostgreSQL 9.4 or higher
  required). When slot_name is specified and streaming_archiver is
  enabled, receive-wal transparently integrates with pg_receivexlog,
  and check makes sure that slots exist and are actively used

- Support for the new backup API introduced in PostgreSQL 9.6, which
  transparently enables concurrent backups and backups from standby
  servers using the standard rsync method of backup. Concurrent backup
  was only possible for PostgreSQL 9.2 to 9.5 versions through the
  pgespresso extension. The new backup API will make pgespresso
  redundant in the future

- If properly configured, Barman can function as a synchronous standby
  in terms of WAL streaming. By properly setting the
  streaming_archiver_name in the synchronous_standby_names priority
  list on the master, and enabling replication slot support, the
  receive-wal command can now be part of a PostgreSQL synchronous
  replication cluster, bringing RPO=0 (PostgreSQL 9.5.5 or
  higher required)

- Introduce barman-wal-restore, a standard and robust script written
  in Python that can be used as restore_command in recovery.conf files
  of any standby server of a cluster. It supports remote parallel
  fetching of WAL files by efficiently invoking get-wal through SSH.
  Currently available as a separate project called barman-cli. The
  barman-cli package is required for remote recovery when get-wal is
  listed in recovery_options

- Control the maximum execution time of the check command through the
  check_timeout global/server configuration option (30 seconds
  by default)

- Limit the number of WAL segments that are processed by an
  archive-wal run, through the archiver_batch_size and
  streaming_archiver_batch_size global/server options which control
  archiving of WAL segments coming from, respectively, the standard
  archiver and receive-wal

- Removed locking of the XLOG database during check operations

- The show-backup command is now aware of timelines and properly
  displays which timelines can be used as recovery targets for a given
  base backup. Internally, Barman is now capable of parsing .history
  files

- Improved the logic behind the retry mechanism when copy operations
  experience problems. This involves backup (rsync and postgres) as
  well as remote recovery (rsync)

- Code refactoring involving remote command and physical copy
  interfaces

### Bugfixes

- Correctly handle .history files from streaming
- Fix replication-status on PostgreSQL 9.1
- Fix replication-status when sent and write locations are not
  available
- Fix misleading message on pg_receivexlog termination

## 1.6.1 (2016-05-23)

### Minor changes

- Add --peek option to get-wal command to discover existing WAL files
  from the Barman's archive

- Add replication-status command for monitoring the status of any
  streaming replication clients connected to the PostgreSQL server.
  The --target option allows users to limit the request to only hot
  standby servers or WAL streaming clients

- Add the switch-xlog command to request a switch of a WAL file to the
  PostgreSQL server. Through the '--force' it issues a CHECKPOINT
  beforehand

- Add streaming_archiver_name option, which sets a proper
  application_name to pg_receivexlog when streaming_archiver is
  enabled (only for PostgreSQL 9.3 and above)

- Check for _superuser_ privileges with PostgreSQL's standard
  connections (#30)

- Check the WAL archive is never empty

- Check for 'backup_label' on the master when server is down

- Improve barman-wal-restore contrib script

### Bugfixes

- Treat the "failed backups" check as non-fatal
- Rename '-x' option for get-wal as '-z'
- Add archive_mode=always support for PostgreSQL 9.5 (#32)
- Properly close PostgreSQL connections when necessary
- Fix receive-wal for pg_receive_xlog version 9.2

## 1.6.0 (2016-02-29)

### Notable changes

- Support for streaming replication connection through the
  streaming_conninfo server option

- Support for the streaming_archiver option that allows Barman to
  receive WAL files through PostgreSQL's native streaming protocol.
  When set to 'on', it relies on pg_receivexlog to receive WAL data,
  reducing Recovery Point Objective. Currently, WAL streaming is an
  additional feature (standard log archiving is still required)

- Implement the receive-wal command that, when streaming_archiver is
  on, wraps pg_receivexlog for WAL streaming. Add --stop option to
  stop receiving WAL files via streaming protocol. Add --reset option
  to reset the streaming status and restart from the current xlog
  in Postgres.

- Automatic management (startup and stop) of receive-wal command via
  cron command

- Support for the path_prefix configuration option

- Introduction of the archiver option (currently fixed to on) which
  enables continuous WAL archiving for a specific server, through log
  shipping via PostgreSQL's archive_command

- Support for streaming_wals_directory and errors_directory options

- Management of WAL duplicates in archive-wal command and integration
  with check command

- Verify if pg_receivexlog is running in check command when
  streaming_archiver is enabled

- Verify if failed backups are present in check command

- Accept compressed WAL files in incoming directory

- Add support for the pigz compressor (thanks to Stefano Zacchiroli
  <zack@upsilon.cc>)

- Implement pygzip and pybzip2 compressors (based on an initial idea
  of Christoph Moench-Tegeder <christoph@2ndquadrant.de>)

- Creation of an implicit restore point at the end of a backup

- Current size of the PostgreSQL data files in barman status

- Permit archive_mode=always for PostgreSQL 9.5 servers (thanks to
  Christoph Moench-Tegeder <christoph@2ndquadrant.de>)

- Complete refactoring of the code responsible for connecting to
  PostgreSQL

- Improve messaging of cron command regarding sub-processes

- Native support for Python >= 3.3

- Changes of behaviour:
  - Stop trashing WAL files during archive-wal (commit:e3a1d16)

### Bugfixes

- Atomic WAL file archiving (#9 and #12)
- Propagate "-c" option to any Barman subprocess (#19)
- Fix management of backup ID during backup deletion (#22)
- Improve archive-wal robustness and log messages (#24)
- Improve error handling in case of missing parameters

## 1.5.1 (2015-11-16)

### Minor changes

- Add support for the 'archive-wal' command which performs WAL
  maintenance operations on a given server
- Add support for "per-server" concurrency of the 'cron' command
- Improved management of xlog.db errors
- Add support for mixed compression types in WAL files (SF.net#61)

### Bugfixes

- Avoid retention policy checks during the recovery
- Avoid 'wal_level' check on PostgreSQL version < 9.0 (#3)
- Fix backup size calculation (#5)

## 1.5.0 (2015-09-28)

### Notable changes

- Add support for the get-wal command which allows users to fetch any
  WAL file from the archive of a specific server
- Add support for retry hook scripts, a special kind of hook scripts
  that Barman tries to run until they succeed
- Add active configuration option for a server to temporarily disable
  the server by setting it to False
- Add barman_lock_directory global option to change the location of
  lock files (by default: 'barman_home')
- Execute the full suite of checks before starting a backup, and skip
  it in case one or more checks fail
- Forbid to delete a running backup
- Analyse include directives of a PostgreSQL server during backup and
  recover operations
- Add check for conflicting paths in the configuration of Barman, both
  intra (by temporarily disabling a server) and inter-server (by
  refusing any command, to any server).
- Add check for wal_level
- Add barman-wal-restore script to be used as restore_command on a
  standby server, in conjunction with barman get-wal
- Implement a standard and consistent policy for error management
- Improved cache management of backups
- Improved management of configuration in unit tests
- Tutorial and man page sources have been converted to Markdown format
- Add code documentation through Sphinx
- Complete refactor of the code responsible for managing the backup
  and the recover commands
- Changed internal directory structure of a backup
- Introduce copy_method option (currently fixed to rsync)

### Bugfixes

- Manage options without '=' in PostgreSQL configuration files
- Preserve Timeline history files (Fixes: #70)
- Workaround for rsync on SUSE Linux (Closes: #13 and #26)
- Disables dangerous settings in postgresql.auto.conf
  (Closes: #68)

## 1.4.1 (2015-05-05)

### Minor changes

- Improved management of xlogdb file, which is now correctly fsynced
  when updated. Also, the rebuild-xlogdb command now operates on a
  temporary new file, which overwrites the main one when finished.
- Add unit tests for dateutil module compatibility
- Modified Barman version following PEP 440 rules and added support
  of tests in Python 3.4

### Bugfixes

- Fix for WAL archival stop working if first backup is EMPTY
  (Closes: #64)
- Fix exception during error handling in Barman recovery
  (Closes: #65)
- After a backup, limit cron activity to WAL archiving only
  (Closes: #62)
- Improved robustness and error reporting of the backup delete
  command (Closes: #63)
- Fix computation of WAL production ratio as reported in the
  show-backup command

## 1.4.0 (2015-01-26)

### Notable changes

- Incremental base backup implementation through the reuse_backup
  global/server option. Possible values are off (disabled,
  default), copy (preventing unmodified files from being
  transferred) and link (allowing for deduplication through hard
  links).
- Store and show deduplication effects when using reuse_backup=
  link.
- Added transparent support of pg_stat_archiver (PostgreSQL 9.4) in
  check, show-server and status commands.
- Improved administration by invoking WAL maintenance at the end of
  a successful backup.
- Changed the way unused WAL files are trashed, by differentiating
  between concurrent and exclusive backup cases.
- Improved performance of WAL statistics calculation.
- Treat a missing pg_ident.conf as a WARNING rather than an error.
- Refactored output layer by removing remaining yield calls.
- Check that rsync is in the system path.
- Include history files in WAL management.
- Improved robustness through more unit tests.

### Bugfixes

- Fixed bug #55: Ignore fsync EINVAL errors on directories.
- Fixed bug #58: retention policies delete.

## 1.3.3 (2014-08-21)

### Notable changes

- Added "last_backup_max_age", a new global/server option that
  allows administrators to set the max age of the last backup in a
  catalogue, making it easier to detect any issues with periodical
  backup execution
- Improved robustness of "barman backup" by introducing two global/
  server options: "basebackup_retry_times" and
  "basebackup_retry_sleep". These options allow an administrator to
  specify, respectively, the number of attempts for a copy
  operation after a failure, and the number of seconds of wait
  before retrying
- Improved the recovery process via rsync on an existing directory
  (incremental recovery), by splitting the previous rsync call into
  several ones - invoking checksum control only when necessary
- Added support for PostgreSQL 8.3

### Minor changes

- Support for comma separated list values configuration options
- Improved backup durability by calling fsync() on backup and
  WAL files during "barman backup" and "barman cron"
- Improved Nagios output for "barman check --nagios"
- Display compression ratio for WALs in "barman show-backup"
- Correctly handled keyboard interruption (CTRL-C) while
  performing barman backup
- Improved error messages of failures regarding the stop of a
  backup
- Wider coverage of unit tests

### Bugfixes

- Copies "recovery.conf" on the remote server during "barman
  recover" (#45)
- Correctly detect pre/post archive hook scripts (#41)

## 1.3.2 (2014-04-15)

### Bugfixes

- Fixed incompatibility with PostgreSQL 8.4 (Closes #40, bug
  introduced in version 1.3.1)

## 1.3.1 (2014-04-14)

### Minor changes

- Added support for concurrent backup of PostgreSQL 9.2 and 9.3
  servers that use the "pgespresso" extension. This feature is
  controlled by the "backup_options" configuration option (global/
  server) and activated when set to "concurrent_backup". Concurrent
  backup allows DBAs to perform full backup operations from a
  streaming replicated standby.
- Added the "barman diagnose" command which prints important
  information about the Barman system (extremely useful for support
  and problem solving)
- Improved error messages and exception handling interface

### Bugfixes

- Fixed bug in recovery of tablespaces that are created inside the
  PGDATA directory (bug introduced in version 1.3.0)
- Fixed minor bug of unhandled -q option, for quiet mode of
  commands to be used in cron jobs (bug introduced in version
  1.3.0)
- Minor bug fixes and code refactoring

## 1.3.0 (2014-02-03)

### Notable changes

- Refactored BackupInfo class for backup metadata to use the new
  FieldListFile class (infofile module)

- Refactored output layer to use a dedicated module, in order to
  facilitate integration with Nagios (NagiosOutputWriter class)

- Refactored subprocess handling in order to isolate stdin/stderr/
  stdout channels (command_wrappers module)

- Refactored hook scripts management

- Extracted logging configuration and userid enforcement from the
  configuration class.

- Support for hook scripts to be executed before and after a WAL
  file is archived, through the 'pre_archive_script' and
  'post_archive_script' configuration options.

- Implemented immediate checkpoint capability with
  --immediate-checkpoint command option and 'immediate_checkpoint'
  configuration option

- Implemented network compression for remote backup and recovery
  through the 'network_compression' configuration option (#19)

- Implemented the 'rebuild-xlogdb' command (Closes #27 and #28)

- Added deduplication of tablespaces located inside the PGDATA
  directory

- Refactored remote recovery code to work the same way local
  recovery does, by performing remote directory preparation
  (assuming the remote user has the right permissions on the remote
  server)

- 'barman backup' now tries and create server directories before
  attempting to execute a full backup (#14)

### Bugfixes

- Fixed bug #22: improved documentation for tablespaces relocation

- Fixed bug #31: 'barman cron' checks directory permissions for
  lock file

- Fixed bug #32: xlog.db read access during cron activities

## 1.2.3 (2013-09-05)

### Minor changes

- Added support for PostgreSQL 9.3

- Added support for the "--target-name" recovery option, which allows to
  restore to a named point previously specified with pg_create_restore_point
  (only for PostgreSQL 9.1 and above users)

- Introduced Python 3 compatibility

### Bugfixes

- Fixed bug #27 about flock() usage with barman.lockfile (many thanks to
  Damon Snyder <damonsnyder@users.sf.net>)

## 1.2.2 (2013-06-24)

### Bugfixes

- Fix python 2.6 compatibility

## 1.2.1 (2013-06-17)

### Minor changes

- Added the "bandwidth_limit" global/server option which allows
  to limit the I/O bandwidth (in KBPS) for backup and recovery operations

- Added the "tablespace_bandwidth_limit" global/server option which allows
  to limit the I/O bandwidth (in KBPS) for backup and recovery operations
  on a per tablespace basis

- Added /etc/barman/barman.conf as default location

### Bugfixes

- Avoid triggering the minimum_redundancy check
  on FAILED backups (thanks to Jérôme Vanandruel)

## 1.2.0 (2013-01-31)

### Notable changes

- Added the "retention_policy_mode" global/server option which defines
  the method for enforcing retention policies (currently only "auto")

- Added the "minimum_redundancy" global/server option which defines
  the minimum number of backups to be kept for a server

- Added the "retention_policy" global/server option which defines
  retention policies management based on redundancy (e.g. REDUNDANCY 4)
  or recovery window (e.g. RECOVERY WINDOW OF 3 MONTHS)

- Added retention policy support to the logging infrastructure, the
  "check" and the "status" commands

- The "check" command now integrates minimum redundancy control

- Added retention policy states (valid, obsolete and potentially obsolete)
  to "show-backup" and "list-backup" commands

- The 'all' keyword is now forbidden as server name

- Added basic support for Nagios plugin output to the 'check'
  command through the --nagios option

- Barman now requires argh => 0.21.2 and argcomplete-

- Minor bug fixes

## 1.1.2 (2012-11-29)

### Minor changes

- Added "configuration_files_directory" option that allows
  to include multiple server configuration files from a directory

- Support for special backup IDs: latest, last, oldest, first

- Management of  multiple servers to the 'list-backup' command.
  'barman list-backup all' now list backups for all the configured servers.

- Added "application_name" management for PostgreSQL >= 9.0

### Bugfixes

- Fixed bug #18: ignore missing WAL files if not found during delete

## 1.1.1 (2012-10-16)

### Bugfixes

- Fix regressions in recover command.

## 1.1.0 (2012-10-12)

### Notable changes

- Support for hook scripts to be executed before and after
  a 'backup' command through the 'pre_backup_script' and 'post_backup_script'
  configuration options.

- Management of  multiple servers to the 'backup' command.
  'barman backup all' now iteratively backs up all the configured servers.

- Add warning in recovery when file location options have been defined
  in the postgresql.conf file (issue #10)

- Fail fast on recover command if the destination directory contains
  the ':' character (Closes: #4) or if an invalid tablespace
  relocation rule is passed

- Report an informative message when pg_start_backup() invocation
  fails because an exclusive backup is already running (Closes: #8)

### Bugfixes

- Fixed bug #9: "9.2 issue with pg_tablespace_location()"

## 1.0.0 (2012-07-06)

### Notable changes

- Backup of multiple PostgreSQL servers, with different versions. Versions
  from PostgreSQL 8.4+ are supported.

- Support for secure remote backup (through SSH)

- Management of a catalog of backups for every server, allowing users
  to easily create new backups, delete old ones or restore them

- Compression of WAL files that can be configured on a per server
  basis using compression/decompression filters, both predefined (gzip
  and bzip2) or custom

- Support for INI configuration file with global and per-server directives.
  Default location for configuration files are /etc/barman.conf or
  ~/.barman.conf. The '-c' option allows users to specify a different one

- Simple indexing of base backups and WAL segments that does not require
  a local database

- Maintenance mode (invoked through the 'cron' command) which performs
  ordinary operations such as WAL archival and compression, catalog
  updates, etc.

- Added the 'backup' command which takes a full physical base backup
  of the given PostgreSQL server configured in Barman

- Added the 'recover' command which performs local recovery of a given
  backup, allowing DBAs to specify a point in time. The 'recover' command
  supports relocation of both the PGDATA directory and, where applicable,
  the tablespaces

- Added the '--remote-ssh-command' option to the 'recover' command for
  remote recovery of a backup. Remote recovery does not currently support
  relocation of tablespaces

- Added the 'list-server' command that lists all the active servers
  that have been configured in barman

- Added the 'show-server' command that shows the relevant information
  for a given server, including all configuration options

- Added the 'status' command which shows information about the current
  state of a server, including Postgres version, current transaction ID,
  archive command, etc.

- Added the 'check' command which returns 0 if everything Barman needs
  is functioning correctly

- Added the 'list-backup' command that lists all the available backups
  for a given server, including size of the base backup and total size
  of the related WAL segments

- Added the 'show-backup' command that shows the relevant information
  for a given backup, including time of start, size, number of related
  WAL segments and their size, etc.

- Added the 'delete' command which removes a backup from the catalog

- Added the 'list-files' command which lists all the files for a
  single backup

- RPM Package for RHEL 5/6
