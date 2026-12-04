# -*- coding: utf-8 -*-
# © Copyright EnterpriseDB UK Limited 2013-2026
#
# Client Utilities for Barman, Backup and Recovery Manager for PostgreSQL
#
# Barman is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# Barman is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with Barman.  If not, see <http://www.gnu.org/licenses/>.

import os

import mock
import pytest

from barman.clients import cloud_backup
from barman.exceptions import ConfigurationException, PostgresConnectionError

EXAMPLE_BACKUP_DIR = "/path/to/backup"
EXAMPLE_BACKUP_ID = "20210707T132804"
EXAMPLE_BACKUP_INFO_PATH = "/path/to/backup_info"


@mock.patch("barman.clients.cloud_backup.tempfile")
@mock.patch("barman.clients.cloud_backup.rmtree")
class TestCloudBackup(object):
    """
    Test that we get the intended behaviour when called directly
    """

    @pytest.mark.parametrize(
        (
            "barman_cloud_args",
            "expected_max_archive_size",
            "expected_min_chunk_size",
            "expected_max_bandwidth",
        ),
        (
            ([], 100 << 30, None, None),
            (["--max-archive-size=10GB"], 10 << 30, None, None),
            (["--min-chunk-size=50MB"], 100 << 30, 50 << 20, None),
            (
                ["--max-archive-size=10GB", "--min-chunk-size=50MB"],
                10 << 30,
                50 << 20,
                None,
            ),
            (["--max-bandwidth=80MB"], 100 << 30, None, 80 << 20),
            (
                [
                    "--max-archive-size=10GB",
                    "--min-chunk-size=50MB",
                    "--max-bandwidth=80MB",
                ],
                10 << 30,
                50 << 20,
                80 << 20,
            ),
        ),
    )
    @mock.patch.dict(
        os.environ, {"AZURE_STORAGE_CONNECTION_STRING": "connection_string"}
    )
    @mock.patch("barman.clients.cloud_backup.PostgreSQLConnection")
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploader")
    def test_uses_postgres_backup_uploader(
        self,
        uploader_mock,
        cloud_interface_mock,
        postgres_connection,
        _rmtree_mock,
        _tempfile_mock,
        barman_cloud_args,
        expected_max_archive_size,
        expected_min_chunk_size,
        expected_max_bandwidth,
    ):
        uploader = uploader_mock.return_value
        cloud_backup.main(["cloud_storage_url", "test_server"] + barman_cloud_args)
        postgres_connection.assert_called_once()
        cloud_interface_mock.assert_called_once()
        uploader_mock.assert_called_once_with(
            server_name="test_server",
            compression=None,
            backup_name=None,
            postgres=postgres_connection.return_value,
            max_archive_size=expected_max_archive_size,
            min_chunk_size=expected_min_chunk_size,
            max_bandwidth=expected_max_bandwidth,
            cloud_interface=cloud_interface_mock.return_value,
            keepalive_interval=60,
        )
        uploader.backup.assert_called_once()

    @mock.patch("barman.clients.cloud_backup.multiprocessing")
    @mock.patch("barman.clients.cloud_backup.PostgreSQLConnection")
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploader")
    def test_multiprocessing_tempdir_created_outside_tempdir(
        self,
        _uploader_mock,
        _cloud_interface_mock,
        _postgres_connection,
        multiprocessing_mock,
        _rmtree_mock,
        tempfile_mock,
    ):
        """
        The multiprocessing temporary directory must be created before
        ``tempfile.tempdir`` points at the private directory that is removed
        on exit, otherwise multiprocessing fails to clean it up at exit.
        """
        private_tempdir = tempfile_mock.mkdtemp.return_value
        tempdir_when_called = []
        multiprocessing_mock.util.get_temp_dir.side_effect = lambda: (
            tempdir_when_called.append(tempfile_mock.tempdir)
        )

        # WHEN barman-cloud-backup is run
        cloud_backup.main(["cloud_storage_url", "test_server"])

        # THEN the multiprocessing temp dir is created exactly once
        multiprocessing_mock.util.get_temp_dir.assert_called_once_with()
        # AND tempfile was not yet redirected to the private directory
        assert tempdir_when_called[0] is not private_tempdir
        # AND tempfile is redirected afterwards
        assert tempfile_mock.tempdir is private_tempdir

    @mock.patch("barman.clients.cloud_backup.PostgreSQLConnection")
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploader")
    def test_name_option_success(
        self,
        uploader_mock,
        _cloud_interface_mock,
        _postgres_connection,
        _rmtree_mock,
        _tmpfile_mock,
        caplog,
    ):
        # WHEN barman-cloud-backup is run with the --name option
        cloud_backup.main(
            ["cloud_storage_url", "test_server", "--name", "backup name", "-vv"]
        )

        # THEN no messages or exceptions occur
        assert caplog.messages == []

    @pytest.mark.parametrize(
        ("backup_name", "expected_error"),
        (
            ("latest", "reserved word"),
            ("last", "reserved word"),
            ("oldest", "reserved word"),
            ("first", "reserved word"),
            ("last-failed", "reserved word"),
            ("20201110T120000", "backup ID"),
        ),
    )
    @mock.patch("barman.clients.cloud_backup.PostgreSQLConnection")
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploader")
    def test_name_option_validation_failure(
        self,
        uploader_mock,
        _cloud_interface_mock,
        _postgres_connection,
        _rmtree_mock,
        _tmpfile_mock,
        backup_name,
        expected_error,
        capsys,
    ):
        # WHEN barman-cloud-backup is run with the --name option
        # THEN a CLIErrorExit occurs
        with pytest.raises(SystemExit):
            cloud_backup.main(
                ["cloud_storage_url", "test_server", "--name", backup_name]
            )

        # AND the expected error message occurs
        _out, err = capsys.readouterr()
        expected_message = "Backup name '%s' is not allowed: %s" % (
            backup_name,
            expected_error,
        )
        assert expected_message in err

    @pytest.mark.parametrize(
        ("snapshot_args", "expected_error"),
        (
            [
                [
                    "--cloud-provider",
                    "google-cloud-storage",
                    "--gcp-project",
                    "test-project",
                    "--snapshot-disk",
                    "disk0",
                    "--snapshot-instance",
                    "test_instance",
                ],
                "Incomplete options for snapshot backup - missing: gcp_zone",
            ],
            [
                [
                    "--cloud-provider",
                    "google-cloud-storage",
                    "--gcp-project",
                    "test-project",
                    "--gcp-zone",
                    "test_zone",
                    "--snapshot-instance",
                    "test_instance",
                ],
                "Incomplete options for snapshot backup - missing: snapshot_disks",
            ],
            [
                [
                    "--cloud-provider",
                    "google-cloud-storage",
                    "--gcp-project",
                    "gcp_project",
                    "--snapshot-disk",
                    "disk0",
                    "--gcp-zone",
                    "test_zone",
                ],
                "Incomplete options for snapshot backup - missing: snapshot_instance",
            ],
            [
                [
                    "--cloud-provider",
                    "google-cloud-storage",
                    "--gcp-project",
                    "gcp_project",
                    "--snapshot-disk",
                    "disk0",
                    "--snapshot-instance",
                    "test_instance",
                    "--gcp-zone",
                    "test_zone",
                    "--snappy",
                ],
                "Compression options cannot be used with snapshot backups",
            ],
            [
                [
                    "--snapshot-disk",
                    "disk0",
                    "--snapshot-instance",
                    "test_instance",
                    "--gcp-zone",
                    "test_zone",
                    "--cloud-provider",
                    "google-cloud-storage",
                ],
                (
                    "--gcp-project option must be set for snapshot backups "
                    "when cloud provider is google-cloud-storage"
                ),
            ],
            [
                [
                    "--snapshot-disk",
                    "disk0",
                    "--snapshot-instance",
                    "test_instance",
                    "--cloud-provider",
                    "azure-blob-storage",
                ],
                (
                    "--azure-subscription-id option must be set for snapshot backups "
                    "when cloud provider is azure-blob-storage"
                ),
            ],
            [
                [
                    "--snapshot-disk",
                    "disk0",
                    "--snapshot-instance",
                    "test_instance",
                    "--cloud-provider",
                    "azure-blob-storage",
                    "--azure-subscription-id",
                    "azure-subscription-id",
                ],
                "Incomplete options for snapshot backup - missing: azure_resource_group",
            ],
        ),
    )
    @mock.patch("barman.clients.cloud_backup.PostgreSQLConnection")
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploader")
    @mock.patch("barman.cloud_providers.azure_blob_storage.import_azure_mgmt_compute")
    @mock.patch(
        "barman.cloud_providers.google_cloud_storage.import_google_cloud_compute"
    )
    def test_unsupported_snapshot_args(
        self,
        _mock_google_cloud_compute,
        _mock_azure_mgmgt_compute,
        uploader_mock,
        _cloud_interface_mock,
        _postgres_connection,
        _rmtree_mock,
        _tmpfile_mock,
        snapshot_args,
        expected_error,
        caplog,
    ):
        """
        Verify that an error is raised if an unsupported set of snapshot arguments is
        used.
        """
        # WHEN barman-cloud-backup is run with a subset of snapshot arguments
        # THEN a SystemExit occurs
        with pytest.raises(SystemExit):
            cloud_backup.main(["cloud_storage_url", "test_server"] + snapshot_args)

        # AND the expected error message occurs
        assert expected_error in caplog.text

    @mock.patch("barman.clients.cloud_backup.PostgreSQLConnection")
    @mock.patch("barman.clients.cloud_backup.get_snapshot_interface")
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupSnapshot")
    def test_uses_snapshot_backup_uploader(
        self,
        mock_cloud_backup_snapshot,
        mock_get_cloud_interface,
        mock_get_snapshot_interface,
        postgres_connection,
        _rmtree_mock,
        _tempfile_mock,
    ):
        # GIVEN a mock CloudBackupSnapshot instance
        mock_snapshot_backup = mock_cloud_backup_snapshot.return_value

        # WHEN barman-cloud-backup is called with arguments which cause a snapshot
        # backup to happen
        cloud_backup.main(
            [
                "cloud_storage_url",
                "test_server",
                "--snapshot-disk",
                "disk0",
                "--snapshot-instance",
                "test_instance",
            ]
        )

        # THEN the mock CloudBackupSnapshot instance was called with the expected
        # arguments
        mock_cloud_backup_snapshot.assert_called_once_with(
            "test_server",
            mock_get_cloud_interface.return_value,
            mock_get_snapshot_interface.return_value,
            postgres_connection.return_value,
            "test_instance",
            [
                "disk0",
            ],
            None,
            keepalive_interval=60,
        )
        # AND its backup function was called exactly once
        mock_snapshot_backup.backup.assert_called_once()

    @pytest.mark.parametrize(
        ("cli_args", "expected_keepalive_interval"),
        (
            # Default: 60 seconds when no flag is passed
            ([], 60),
            # Explicit value overrides the default
            (["--keepalive-interval", "30"], 30),
            # Zero disables the mechanism
            (["--keepalive-interval", "0"], 0),
        ),
    )
    @mock.patch("barman.clients.cloud_backup.PostgreSQLConnection")
    @mock.patch("barman.clients.cloud_backup.get_snapshot_interface")
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupSnapshot")
    def test_keepalive_interval_forwarded_to_snapshot_uploader(
        self,
        mock_cloud_backup_snapshot,
        _mock_get_cloud_interface,
        _mock_get_snapshot_interface,
        _postgres_connection,
        _rmtree_mock,
        _tempfile_mock,
        cli_args,
        expected_keepalive_interval,
    ):
        """Verify that --keepalive-interval is forwarded to CloudBackupSnapshot."""
        # GIVEN barman-cloud-backup is called with snapshot args and the provided CLI args
        cloud_backup.main(
            [
                "cloud_storage_url",
                "test_server",
                "--snapshot-disk",
                "disk0",
                "--snapshot-instance",
                "test_instance",
            ]
            + cli_args
        )

        # THEN CloudBackupSnapshot receives the expected keepalive_interval
        _, kwargs = mock_cloud_backup_snapshot.call_args
        assert kwargs["keepalive_interval"] == expected_keepalive_interval

    @pytest.mark.parametrize(
        ("aws_cli_args", "expected_cloud_interface_kwargs"),
        [
            # Defaults should result in None values being passed
            (
                [],
                {
                    "encryption": None,
                    "sse_kms_key_id": None,
                    "sse_customer_key": None,
                },
            ),
            # If values are provided then they should be passed to the cloud interface
            (
                ["--encryption", "aws:kms", "--sse-kms-key-id", "somekeyid"],
                {
                    "encryption": "aws:kms",
                    "sse_kms_key_id": "somekeyid",
                    "sse_customer_key": None,
                },
            ),
        ],
    )
    @mock.patch("barman.clients.cloud_backup.PostgreSQLConnection")
    @mock.patch("barman.cloud_providers.aws_s3.S3CloudInterface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploader")
    def test_aws_encryption_args(
        self,
        _uploader_mock,
        cloud_interface_mock,
        _mock_postgres_conn,
        _rmtree_mock,
        _tempfile_mock,
        aws_cli_args,
        expected_cloud_interface_kwargs,
    ):
        """Verify that AWS encryption arguments are passed to the cloud interface."""
        # WHEN barman-cloud-backup is run with the provided arguments
        cloud_backup.main(["cloud_storage_url", "test_server"] + aws_cli_args)

        # THEN they are passed to the cloud interface
        cloud_interface_mock.assert_called_once_with(
            url="cloud_storage_url",
            jobs=2,
            tags=None,
            profile_name=None,
            endpoint_url=None,
            read_timeout=None,
            addressing_style=None,
            **expected_cloud_interface_kwargs,
        )

    @mock.patch("barman.clients.cloud_backup.PostgreSQLConnection")
    @mock.patch("barman.cloud_providers.aws_s3.S3CloudInterface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploader")
    def test_aws_sse_customer_key_arg(
        self,
        _uploader_mock,
        cloud_interface_mock,
        _mock_postgres_conn,
        _rmtree_mock,
        _tempfile_mock,
        tmp_path,
    ):
        """Verify that --sse-customer-key file:// URI is passed to the cloud interface."""
        # GIVEN a key file containing a valid base64-encoded key
        key_file = tmp_path / "key.b64"
        key_file.write_text("WkMb3SePiDn8cCIt/Knb0O+B0yYZavrwqsOQdjNe57g=")
        key_uri = "file://" + str(key_file)

        # WHEN barman-cloud-backup is run with --sse-customer-key
        cloud_backup.main(
            ["cloud_storage_url", "test_server", "--sse-customer-key", key_uri]
        )

        # THEN the file:// URI is passed as sse_customer_key to the cloud interface
        cloud_interface_mock.assert_called_once_with(
            url="cloud_storage_url",
            jobs=2,
            tags=None,
            profile_name=None,
            endpoint_url=None,
            read_timeout=None,
            addressing_style=None,
            encryption=None,
            sse_kms_key_id=None,
            sse_customer_key=key_uri,
        )

    @pytest.mark.parametrize(
        ("gcp_cli_args", "expected_cloud_interface_kwargs"),
        [
            # Defaults should result in None values being passed
            (
                [],
                {
                    "kms_key_name": None,
                },
            ),
            # If values are provided then they should be passed to the cloud interface
            (
                ["--kms-key-name", "somekeyname"],
                {
                    "kms_key_name": "somekeyname",
                },
            ),
        ],
    )
    @mock.patch("barman.clients.cloud_backup.PostgreSQLConnection")
    @mock.patch("barman.cloud_providers.google_cloud_storage.GoogleCloudInterface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploader")
    def test_gcp_encryption_args(
        self,
        _uploader_mock,
        cloud_interface_mock,
        _mock_postgres_conn,
        _rmtree_mock,
        _tempfile_mock,
        gcp_cli_args,
        expected_cloud_interface_kwargs,
    ):
        """Verify that GCP encryption arguments are passed to the cloud interface."""
        # WHEN barman-cloud-backup is run with the provided arguments
        cloud_backup.main(
            [
                "cloud_storage_url",
                "test_server",
                "--cloud-provider",
                "google-cloud-storage",
            ]
            + gcp_cli_args
        )

        # THEN they are passed to the cloud interface
        cloud_interface_mock.assert_called_once_with(
            url="cloud_storage_url",
            jobs=2,
            tags=None,
            **expected_cloud_interface_kwargs,
        )

    def test__validate_config(
        self,
        _rmtree_mock,
        _tempfile_mock,
    ):
        from types import SimpleNamespace

        config_dict = {
            "snapshot_disks": "any",
            "snapshot_instance": "any",
            "compression": "any",
        }
        config = SimpleNamespace(**config_dict)
        # Test snapshot_backup + compression
        with pytest.raises(ConfigurationException) as excinfo:
            cloud_backup._validate_config(config)
        assert "Compression options cannot be used with snapshot backups" in str(
            excinfo.value
        )
        # Test aws_snapshot_lock_mode + aws_snapshot_lock_cool_off_period
        config_dict = {
            "aws_snapshot_lock_mode": "governance",
            "aws_snapshot_lock_cool_off_period": "any",
        }

        config = SimpleNamespace(**config_dict)
        with pytest.raises(ConfigurationException) as excinfo:
            cloud_backup._validate_config(config)
        assert (
            "'aws_snapshot_lock_mode' = 'governance' cannot be used with "
            "'aws_snapshot_lock_cool_off_period'" in str(excinfo.value)
        )
        # Max number of tags
        config_dict = {
            "tags": [("a", "b")] * 11,
        }
        config = SimpleNamespace(**config_dict)
        with pytest.raises(ValueError) as excinfo:
            cloud_backup._validate_config(config)
        assert (
            "Maximum number of tags per object exceeded. S3 allows no more than 10 "
            "tags per object." in str(excinfo.value)
        )
        # Duplicate tag keys
        config_dict = {
            "tags": [("a", "b")] * 2,
        }

        with pytest.raises(ValueError) as excinfo:
            cloud_backup._validate_config(config)
        assert (
            "Maximum number of tags per object exceeded. S3 allows no more than 10 "
            "tags per object." in str(excinfo.value)
        )

    def test_tag_and_tags_are_mutually_exclusive(
        self, _rmtree_mock, _tempfile_mock, capsys
    ):
        # WHEN barman-cloud-backup is run with a subset of snapshot arguments
        # THEN a SystemExit occurs
        with pytest.raises(SystemExit):
            cloud_backup.main(
                ["cloud_storage_url", "test_server"]
                + ["--tag", "k1,v1", "--tags", "k1,v1", "k2,v2"]
            )

        captured = capsys.readouterr()
        assert "argument --tags: not allowed with argument --tag" in captured.err

    @pytest.mark.parametrize(
        ("cli_args", "expected_keepalive_interval"),
        (
            # Default: 60 seconds when no flag is passed
            ([], 60),
            # Explicit value overrides the default
            (["--keepalive-interval", "30"], 30),
            # Zero disables the mechanism
            (["--keepalive-interval", "0"], 0),
        ),
    )
    @mock.patch.dict(
        os.environ, {"AZURE_STORAGE_CONNECTION_STRING": "connection_string"}
    )
    @mock.patch("barman.clients.cloud_backup.PostgreSQLConnection")
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploader")
    def test_keepalive_interval_cli_arg(
        self,
        uploader_mock,
        _cloud_interface_mock,
        _postgres_connection,
        _rmtree_mock,
        _tempfile_mock,
        cli_args,
        expected_keepalive_interval,
    ):
        """Verify that --keepalive-interval is forwarded to CloudBackupUploader."""
        # GIVEN barman-cloud-backup is called with the provided CLI args
        cloud_backup.main(["cloud_storage_url", "test_server"] + cli_args)

        # THEN CloudBackupUploader receives the expected keepalive_interval
        _, kwargs = uploader_mock.call_args
        assert kwargs["keepalive_interval"] == expected_keepalive_interval

    @mock.patch("barman.clients.cloud_backup.StandbyPostgreSQLConnection")
    @mock.patch("barman.clients.cloud_backup.PostgreSQLConnection")
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploader")
    def test_primary_conninfo_uses_standby_connection(
        self,
        uploader_mock,
        _cloud_interface_mock,
        postgres_connection,
        standby_postgres_connection,
        _rmtree_mock,
        _tempfile_mock,
        caplog,
    ):
        """
        Verify --primary-conninfo constructs StandbyPostgreSQLConnection after
        primary pre-flight checks, closes the pre-flight primary connection,
        and never logs credentials.
        """
        primary_conninfo = (
            "host=primary.example port=5432 user=barman "
            "password=supersecret dbname=postgres"
        )
        probe_conn = postgres_connection.return_value
        probe_conn.is_in_recovery = True
        standby_conn = standby_postgres_connection.return_value
        standby_conn.primary.is_in_recovery = False
        standby_conn.primary.has_backup_privileges = True
        standby_conn.get_systemid.return_value = "7000000000000000001"
        standby_conn.primary.get_systemid.return_value = "7000000000000000001"

        # WHEN barman-cloud-backup runs with --primary-conninfo against a standby
        cloud_backup.main(
            [
                "cloud_storage_url",
                "test_server",
                "--primary-conninfo",
                primary_conninfo,
                "-vv",
            ]
        )

        # THEN the probe connection is closed and StandbyPostgreSQLConnection is used
        probe_conn.close.assert_called_once_with()
        standby_postgres_connection.assert_called_once_with(
            "dbname=postgres",
            primary_conninfo,
            immediate_checkpoint=False,
            application_name="barman_cloud_backup",
        )
        standby_conn.connect.assert_called_once_with()
        # AND primary pre-flight ran and closed the temporary primary connection
        standby_conn.primary.connect.assert_called_once_with()
        standby_conn.get_systemid.assert_called_once_with()
        standby_conn.primary.get_systemid.assert_called_once_with()
        standby_conn.primary.close.assert_called_once_with()
        # AND CloudBackupUploader ran with the standby connection and closed it after
        _, kwargs = uploader_mock.call_args
        assert kwargs["postgres"] is standby_conn
        uploader_mock.return_value.backup.assert_called_once_with()
        standby_conn.close.assert_called_once_with()
        # AND credentials are never logged
        assert "supersecret" not in caplog.text
        assert "primary.example" not in caplog.text

    @mock.patch("barman.clients.cloud_backup.StandbyPostgreSQLConnection")
    @mock.patch("barman.clients.cloud_backup.PostgreSQLConnection")
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploader")
    def test_primary_conninfo_ignored_when_target_not_in_recovery(
        self,
        uploader_mock,
        _cloud_interface_mock,
        postgres_connection,
        standby_postgres_connection,
        _rmtree_mock,
        _tempfile_mock,
        caplog,
    ):
        """Verify --primary-conninfo is ignored with a warning when target is a primary."""
        primary_conninfo = (
            "host=primary.example port=5432 user=barman password=supersecret"
        )
        postgres_connection.return_value.is_in_recovery = False

        # WHEN barman-cloud-backup runs with --primary-conninfo against a primary
        cloud_backup.main(
            [
                "cloud_storage_url",
                "test_server",
                "--primary-conninfo",
                primary_conninfo,
                "-vv",
            ]
        )

        # THEN StandbyPostgreSQLConnection is never constructed and target connects once
        standby_postgres_connection.assert_not_called()
        postgres_connection.assert_called_once_with(
            "dbname=postgres",
            False,
            application_name="barman_cloud_backup",
        )
        postgres_connection.return_value.connect.assert_called_once_with()
        _, kwargs = uploader_mock.call_args
        assert kwargs["postgres"] is postgres_connection.return_value
        # AND a warning is logged without leaking --primary-conninfo
        assert "not in recovery" in caplog.text
        assert "supersecret" not in caplog.text
        assert "primary.example" not in caplog.text

    @mock.patch("barman.clients.cloud_backup.StandbyPostgreSQLConnection")
    @mock.patch("barman.clients.cloud_backup.PostgreSQLConnection")
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploader")
    def test_primary_conninfo_target_recovery_unknown_fails_closed(
        self,
        uploader_mock,
        _cloud_interface_mock,
        postgres_connection,
        standby_postgres_connection,
        _rmtree_mock,
        _tempfile_mock,
        caplog,
    ):
        """Verify unknown target recovery state fails closed and closes postgres."""
        postgres_connection.return_value.is_in_recovery = None

        # WHEN barman-cloud-backup runs with --primary-conninfo and target state is unknown
        with pytest.raises(SystemExit) as exc:
            cloud_backup.main(
                [
                    "cloud_storage_url",
                    "test_server",
                    "--primary-conninfo",
                    "host=primary.example password=supersecret dbname=postgres",
                    "-vv",
                ]
            )

        # THEN it exits with OperationErrorExit, closes postgres, and skips backup
        assert exc.value.code == 1
        postgres_connection.return_value.close.assert_called_once_with()
        standby_postgres_connection.assert_not_called()
        uploader_mock.return_value.backup.assert_not_called()
        assert (
            "Cannot connect to postgres: unable to verify server recovery state"
            in caplog.text
        )
        assert "supersecret" not in caplog.text
        assert "primary.example" not in caplog.text

    @pytest.mark.parametrize(
        "primary_conninfo",
        (
            "",
            "   ",
            "host=primary.example password=supersecret badtoken",
            "postgres://barman:supersecret@primary.example:5432/postgres",
        ),
    )
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploader")
    def test_primary_conninfo_invalid_dsn_rejected(
        self,
        uploader_mock,
        _cloud_interface_mock,
        _rmtree_mock,
        _tempfile_mock,
        primary_conninfo,
        caplog,
    ):
        """Verify empty or invalid --primary-conninfo fails closed without leaking it."""
        # WHEN barman-cloud-backup runs with invalid --primary-conninfo
        with pytest.raises(SystemExit) as exc:
            cloud_backup.main(
                [
                    "cloud_storage_url",
                    "test_server",
                    "--primary-conninfo",
                    primary_conninfo,
                    "-vv",
                ]
            )

        # THEN it exits with GeneralErrorExit and never starts a backup
        assert exc.value.code == 4
        uploader_mock.return_value.backup.assert_not_called()
        # AND neither credentials nor host appear in logs
        assert "supersecret" not in caplog.text
        assert "primary.example" not in caplog.text

    @pytest.mark.parametrize(
        (
            "primary_connect_error",
            "primary_in_recovery",
            "has_backup_privileges",
            "standby_systemid",
            "primary_systemid",
            "expected_error",
        ),
        (
            (
                PostgresConnectionError(
                    "could not connect to postgres://barman:supersecret@primary.example/postgres"
                ),
                False,
                True,
                "7000000000000000001",
                "7000000000000000001",
                "Cannot connect to primary postgres",
            ),
            (
                PostgresConnectionError("bad password = supersecret"),
                False,
                True,
                "7000000000000000001",
                "7000000000000000001",
                "Cannot connect to primary postgres",
            ),
            (
                None,
                True,
                True,
                "7000000000000000001",
                "7000000000000000001",
                "points to a standby server",
            ),
            (
                None,
                None,
                True,
                "7000000000000000001",
                "7000000000000000001",
                "unable to verify primary server recovery state",
            ),
            (
                None,
                False,
                False,
                "7000000000000000001",
                "7000000000000000001",
                "missing required backup privileges",
            ),
            (
                None,
                False,
                None,
                "7000000000000000001",
                "7000000000000000001",
                "missing required backup privileges",
            ),
            (
                None,
                False,
                True,
                "7000000000000000001",
                "7000000000000000002",
                "Primary postgres system identifier does not match standby server",
            ),
            (
                None,
                False,
                True,
                None,
                "7000000000000000001",
                "Cannot verify system identifier",
            ),
            (
                None,
                False,
                True,
                "7000000000000000001",
                None,
                "Cannot verify system identifier",
            ),
            (
                None,
                False,
                True,
                None,
                None,
                "Cannot verify system identifier",
            ),
        ),
    )
    @mock.patch("barman.clients.cloud_backup.StandbyPostgreSQLConnection")
    @mock.patch("barman.clients.cloud_backup.PostgreSQLConnection")
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploader")
    def test_primary_conninfo_preflight_failure_fails_closed(
        self,
        uploader_mock,
        _cloud_interface_mock,
        postgres_connection,
        standby_postgres_connection,
        _rmtree_mock,
        _tempfile_mock,
        primary_connect_error,
        primary_in_recovery,
        has_backup_privileges,
        standby_systemid,
        primary_systemid,
        expected_error,
        caplog,
    ):
        """
        Verify primary pre-flight failures (connect, role, privileges, system ID)
        fail closed, close the standby connection, and redact passwords in logs.
        """
        postgres_connection.return_value.is_in_recovery = True
        standby_conn = standby_postgres_connection.return_value
        standby_conn.primary.is_in_recovery = primary_in_recovery
        standby_conn.primary.has_backup_privileges = has_backup_privileges
        standby_conn.get_systemid.return_value = standby_systemid
        standby_conn.primary.get_systemid.return_value = primary_systemid
        if primary_connect_error is not None:
            standby_conn.primary.connect.side_effect = primary_connect_error

        # WHEN barman-cloud-backup runs with a failing primary pre-flight
        with pytest.raises(SystemExit) as exc:
            cloud_backup.main(
                [
                    "cloud_storage_url",
                    "test_server",
                    "--primary-conninfo",
                    "host=primary.example password=supersecret dbname=postgres",
                    "-vv",
                ]
            )

        # THEN it exits with OperationErrorExit, closes standby, and skips backup
        assert exc.value.code == 1
        standby_conn.close.assert_called_once_with()
        uploader_mock.return_value.backup.assert_not_called()
        assert expected_error in caplog.text
        # AND passwords never appear in logs
        assert "supersecret" not in caplog.text
        if primary_connect_error is None:
            assert "primary.example" not in caplog.text


@mock.patch("barman.clients.cloud_backup.tempfile")
@mock.patch("barman.clients.cloud_backup.rmtree")
class TestCloudBackupHookScript(object):
    """
    Test that we get the intended behaviour when called as a hook script
    """

    @pytest.mark.parametrize(
        (
            "barman_cloud_args",
            "expected_max_archive_size",
            "expected_min_chunk_size",
            "expected_max_bandwidth",
        ),
        (
            ([], 100 << 30, None, None),
            (["--max-archive-size=10GB"], 10 << 30, None, None),
            (["--min-chunk-size=50MB"], 100 << 30, 50 << 20, None),
            (
                ["--max-archive-size=10GB", "--min-chunk-size=50MB"],
                10 << 30,
                50 << 20,
                None,
            ),
            (["--max-bandwidth=80MB"], 100 << 30, None, 80 << 20),
            (
                [
                    "--max-archive-size=10GB",
                    "--min-chunk-size=50MB",
                    "--max-bandwidth=80MB",
                ],
                10 << 30,
                50 << 20,
                80 << 20,
            ),
        ),
    )
    @mock.patch.dict(
        os.environ,
        {
            "AZURE_STORAGE_CONNECTION_STRING": "connection_string",
            "BARMAN_HOOK": "backup_script",
            "BARMAN_PHASE": "post",
            "BARMAN_BACKUP_DIR": EXAMPLE_BACKUP_DIR,
            "BARMAN_BACKUP_ID": EXAMPLE_BACKUP_ID,
            "BARMAN_BACKUP_INFO_PATH": EXAMPLE_BACKUP_INFO_PATH,
            "BARMAN_STATUS": "DONE",
        },
    )
    @mock.patch("barman.clients.cloud_backup.BackupInfo")
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploaderBarman")
    def test_uses_barman_backup_uploader_when_running_as_hook(
        self,
        uploader_mock,
        cloud_interface_mock,
        backup_info_mock,
        rmtree_mock,
        tempfile_mock,
        barman_cloud_args,
        expected_max_archive_size,
        expected_min_chunk_size,
        expected_max_bandwidth,
    ):
        # GIVEN a backup without compression
        backup_info_instance = backup_info_mock.return_value
        backup_info_instance.compression = None

        uploader = uploader_mock.return_value
        cloud_backup.main(["cloud_storage_url", "test_server"] + barman_cloud_args)
        cloud_interface_mock.assert_called_once()
        uploader_mock.assert_called_once_with(
            server_name="test_server",
            compression=None,
            max_archive_size=expected_max_archive_size,
            min_chunk_size=expected_min_chunk_size,
            max_bandwidth=expected_max_bandwidth,
            cloud_interface=cloud_interface_mock.return_value,
            backup_dir=EXAMPLE_BACKUP_DIR,
            backup_id=EXAMPLE_BACKUP_ID,
            backup_info_path=EXAMPLE_BACKUP_INFO_PATH,
        )
        uploader.backup.assert_called_once()

    @mock.patch.dict(
        os.environ,
        {
            "AZURE_STORAGE_CONNECTION_STRING": "connection_string",
            "BARMAN_HOOK": "backup_retry_script",
            "BARMAN_PHASE": "post",
            "BARMAN_BACKUP_DIR": EXAMPLE_BACKUP_DIR,
            "BARMAN_BACKUP_ID": EXAMPLE_BACKUP_ID,
            "BARMAN_BACKUP_INFO_PATH": EXAMPLE_BACKUP_INFO_PATH,
            "BARMAN_STATUS": "DONE",
        },
    )
    @mock.patch("barman.clients.cloud_backup.BackupInfo")
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploaderBarman")
    def test_uses_barman_backup_uploader_when_running_as_retry_hook(
        self,
        uploader_mock,
        cloud_interface_mock,
        backup_info_mock,
        rmtree_mock,
        tempfile_mock,
    ):
        # GIVEN a backup without compression
        backup_info_instance = backup_info_mock.return_value
        backup_info_instance.compression = None

        uploader = uploader_mock.return_value
        cloud_backup.main(["cloud_storage_url", "test_server"])
        cloud_interface_mock.assert_called_once()
        uploader_mock.assert_called_once_with(
            server_name="test_server",
            compression=None,
            max_archive_size=107374182400,
            min_chunk_size=None,
            max_bandwidth=None,
            cloud_interface=cloud_interface_mock.return_value,
            backup_dir=EXAMPLE_BACKUP_DIR,
            backup_id=EXAMPLE_BACKUP_ID,
            backup_info_path=EXAMPLE_BACKUP_INFO_PATH,
        )
        uploader.backup.assert_called_once()

    @mock.patch.dict(
        os.environ,
        {
            "AZURE_STORAGE_CONNECTION_STRING": "connection_string",
            "BARMAN_HOOK": "backup_script",
            "BARMAN_PHASE": "post",
            "BARMAN_BACKUP_ID": EXAMPLE_BACKUP_ID,
            "BARMAN_BACKUP_INFO_PATH": EXAMPLE_BACKUP_INFO_PATH,
            "BARMAN_STATUS": "DONE",
        },
    )
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploaderBarman")
    def test_error_if_backup_dir_not_provided(
        self,
        uploader_mock,
        cloud_interface_mock,
        rmtree_mock,
        tempfile_mock,
        caplog,
    ):
        with pytest.raises(SystemExit):
            cloud_backup.main(["cloud_storage_url", "test_server"])

        assert "BARMAN_BACKUP_DIR environment variable not set" in caplog.messages[0]
        cloud_interface_mock.assert_called_once()
        uploader_mock.assert_not_called()

    @mock.patch.dict(
        os.environ,
        {
            "AZURE_STORAGE_CONNECTION_STRING": "connection_string",
            "BARMAN_HOOK": "backup_script",
            "BARMAN_PHASE": "post",
            "BARMAN_BACKUP_DIR": EXAMPLE_BACKUP_DIR,
            "BARMAN_BACKUP_INFO_PATH": EXAMPLE_BACKUP_INFO_PATH,
            "BARMAN_STATUS": "DONE",
        },
    )
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploaderBarman")
    def test_error_if_backup_id_not_provided(
        self,
        uploader_mock,
        cloud_interface_mock,
        rmtree_mock,
        tempfile_mock,
        caplog,
    ):
        with pytest.raises(SystemExit):
            cloud_backup.main(["cloud_storage_url", "test_server"])

        assert "BARMAN_BACKUP_ID environment variable not set" in caplog.messages[0]
        cloud_interface_mock.assert_called_once()
        uploader_mock.assert_not_called()

    @mock.patch.dict(
        os.environ,
        {
            "AZURE_STORAGE_CONNECTION_STRING": "connection_string",
            "BARMAN_HOOK": "backup_script",
            "BARMAN_PHASE": "pre",
            "BARMAN_BACKUP_DIR": EXAMPLE_BACKUP_DIR,
            "BARMAN_BACKUP_ID": EXAMPLE_BACKUP_ID,
            "BARMAN_BACKUP_INFO_PATH": EXAMPLE_BACKUP_INFO_PATH,
            "BARMAN_STATUS": "DONE",
        },
    )
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploaderBarman")
    def test_error_if_running_as_unsupported_phase(
        self,
        uploader_mock,
        cloud_interface_mock,
        rmtree_mock,
        tempfile_mock,
        caplog,
    ):
        with pytest.raises(SystemExit):
            cloud_backup.main(["cloud_storage_url", "test_server"])

        assert (
            "barman-cloud-backup called as unsupported hook script"
            in caplog.messages[0]
        )
        cloud_interface_mock.assert_called_once()
        uploader_mock.assert_not_called()

    @mock.patch.dict(
        os.environ,
        {
            "AZURE_STORAGE_CONNECTION_STRING": "connection_string",
            "BARMAN_HOOK": "archive_script",
            "BARMAN_PHASE": "post",
            "BARMAN_BACKUP_DIR": EXAMPLE_BACKUP_DIR,
            "BARMAN_BACKUP_ID": EXAMPLE_BACKUP_ID,
            "BARMAN_BACKUP_INFO_PATH": EXAMPLE_BACKUP_INFO_PATH,
            "BARMAN_STATUS": "DONE",
        },
    )
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploaderBarman")
    def test_error_if_running_as_unsupported_hook(
        self,
        uploader_mock,
        cloud_interface_mock,
        rmtree_mock,
        tempfile_mock,
        caplog,
    ):
        with pytest.raises(SystemExit):
            cloud_backup.main(["cloud_storage_url", "test_server"])

        assert (
            "barman-cloud-backup called as unsupported hook script"
            in caplog.messages[0]
        )
        cloud_interface_mock.assert_called_once()
        uploader_mock.assert_not_called()

    @mock.patch.dict(
        os.environ,
        {
            "AZURE_STORAGE_CONNECTION_STRING": "connection_string",
            "BARMAN_HOOK": "backup_script",
            "BARMAN_PHASE": "post",
            "BARMAN_BACKUP_DIR": EXAMPLE_BACKUP_DIR,
            "BARMAN_BACKUP_ID": EXAMPLE_BACKUP_ID,
            "BARMAN_BACKUP_INFO_PATH": EXAMPLE_BACKUP_INFO_PATH,
            "BARMAN_STATUS": "WAITING_FOR_WALS",
        },
    )
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    @mock.patch("barman.clients.cloud_backup.CloudBackupUploaderBarman")
    def test_error_if_backup_status_is_not_DONE(
        self,
        uploader_mock,
        cloud_interface_mock,
        rmtree_mock,
        tempfile_mock,
        caplog,
    ):
        with pytest.raises(SystemExit) as exc:
            cloud_backup.main(["cloud_storage_url", "test_server"])

        # Barman hook scripts should exit with status 63 if the failure is not
        # recoverable and barman should not continue.
        assert exc.value.code == 63
        expected_error = "backup in '%s' has status '%s' (status should be: DONE)" % (
            EXAMPLE_BACKUP_DIR,
            "WAITING_FOR_WALS",
        )
        assert expected_error in caplog.messages[0]
        cloud_interface_mock.assert_called_once()
        uploader_mock.assert_not_called()

    @mock.patch.dict(
        os.environ,
        {
            "BARMAN_HOOK": "backup_retry_script",
            "BARMAN_PHASE": "post",
            "BARMAN_BACKUP_DIR": EXAMPLE_BACKUP_DIR,
            "BARMAN_BACKUP_ID": EXAMPLE_BACKUP_ID,
            "BARMAN_BACKUP_INFO_PATH": EXAMPLE_BACKUP_INFO_PATH,
            "BARMAN_STATUS": "DONE",
        },
    )
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    def test_error_if_backup_name_set_when_hook_script(
        self,
        _cloud_interface_mock,
        _rmtree_mock,
        _tmpfile_mock,
        caplog,
    ):
        # WHEN barman-cloud-backup is run as a hook script with the --name option
        # THEN a SystemExit occurs
        with pytest.raises(SystemExit):
            cloud_backup.main(
                ["cloud_storage_url", "test_server", "--name", "backup name"]
            )

        # AND the expected error message occurs
        assert (
            "Barman cloud backup exception: "
            "Cannot set backup name when running as a hook script" in caplog.messages
        )

    @mock.patch.dict(
        os.environ,
        {
            "BARMAN_HOOK": "backup_script",
            "BARMAN_PHASE": "post",
            "BARMAN_BACKUP_DIR": EXAMPLE_BACKUP_DIR,
            "BARMAN_BACKUP_ID": EXAMPLE_BACKUP_ID,
            "BARMAN_BACKUP_INFO_PATH": EXAMPLE_BACKUP_INFO_PATH,
            "BARMAN_STATUS": "DONE",
        },
    )
    @mock.patch("barman.clients.cloud_backup.BackupInfo")
    @mock.patch("barman.clients.cloud_backup.get_cloud_interface")
    def test_error_if_compression_set_when_hook_script(
        self,
        _cloud_interface_mock,
        backup_info_mock,
        _rmtree_mock,
        _tmpfile_mock,
        caplog,
    ):
        # GIVEN a backup with compression enabled
        backup_info_instance = backup_info_mock.return_value
        backup_info_instance.compression = "gzip"

        # WHEN barman-cloud-backup is run as a hook script on a compressed backup
        # THEN a SystemExit occurs
        with pytest.raises(SystemExit):
            cloud_backup.main(["cloud_storage_url", "test_server"])

        # AND the BackupInfo was loaded from the backup info file
        backup_info_mock.assert_called_once_with(backup_id=EXAMPLE_BACKUP_ID)
        backup_info_instance.load.assert_called_once_with(EXAMPLE_BACKUP_INFO_PATH)

        # AND the expected error message occurs
        assert (
            "Barman cloud backup exception: "
            "Compressed backups are not supported when running as a hook script"
            in caplog.messages
        )
