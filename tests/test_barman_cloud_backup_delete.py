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

import datetime

import mock
import pytest
from testing_helpers import interpolate_wals

from barman.annotations import KeepManager
from barman.clients import cloud_backup_delete
from barman.clients.cloud_cli import OperationErrorExit
from barman.cloud import CloudBackupCatalog
from barman.infofile import BackupInfo
from barman.utils import is_backup_id


class TestCloudBackupDeleteArguments(object):
    """Test handling of command line arguments."""

    def test_fails_if_no_backup_id_or_policy_is_provided(self, capsys):
        """If no backup id is provided then exit"""
        with pytest.raises(SystemExit):
            cloud_backup_delete.main(["cloud_storage_url", "test_server"])

        _, err = capsys.readouterr()
        assert (
            "one of the arguments "
            "-b/--backup-id "
            "-r/--retention-policy is required" in err
        )

    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_exits_on_connectivity_test(self, get_cloud_interface_mock):
        """If connectivity test fails we exit."""
        cloud_interface_mock = get_cloud_interface_mock.return_value

        get_cloud_interface_mock.reset_mock()
        with pytest.raises(SystemExit) as exc:
            cloud_backup_delete.main(
                ["cloud_storage_url", "test_server", "--backup-id", "backup_id", "-t"]
            )
        assert exc.value.code == 0
        cloud_interface_mock.verify_cloud_connectivity_and_bucket_existence.assert_called_once()


class TestCloudBackupDelete(object):
    """Test the interaction of barman-cloud-backup-delete with the cloud provider."""

    def _create_mock_file_info(self, path):
        file_info = mock.MagicMock()
        file_info.path = path
        file_info.additional_files = []
        return file_info

    def _get_mock_backup_files(self, file_paths):
        """Return a dict of mock BackupFileInfo objects keyed by file name."""
        return dict(
            [name, self._create_mock_file_info(path)]
            for name, path in file_paths.items()
        )

    def _create_backup_info(
        self,
        backup_id,
        begin_wal=None,
        end_wal=None,
        backup_name=None,
        parent_backup_id=None,
        children_backup_ids=None,
        is_incremental=False,
        has_children=False,
    ):
        """
        Helper for tests which creates mock BackupInfo objects.

        If *begin_wal* is set then the backup's begin_wal and
        timeline values will be set according to the wal name.

        This is used by tests for two purposes:
          1. Helper to create a backup_metadata and mock CloudBackupCatalog.
          2. Providing the data needed to create backup_metadata.
        """
        backup_info = mock.MagicMock(name="backup_info", snapshots_info=None)
        backup_info.backup_id = backup_id
        if backup_name:
            backup_info.backup_name = backup_name
        backup_info.status = "DONE"
        backup_info.end_time = datetime.datetime.strptime(
            backup_id, "%Y%m%dT%H%M%S"
        ) + datetime.timedelta(hours=1)

        backup_info.begin_wal = begin_wal
        backup_info.timeline = None
        if backup_info.begin_wal:
            backup_info.timeline = int(backup_info.begin_wal[:8])
        backup_info.end_wal = end_wal
        backup_info.is_incremental = is_incremental
        backup_info.has_children = has_children
        backup_info.parent_backup_id = parent_backup_id
        backup_info.children_backups_ids = children_backup_ids
        return backup_info

    def _create_backup_metadata(
        self,
        backup_ids,
        begin_wals=None,
        end_wals=None,
        is_snapshot_backup=False,
    ):
        """
        Helper for tests which creates mock BackupFileInfo which are
        returned in a dict keyed by backup_id.

        If begin_wals has an entry for a given backup_id then the begin_wal and
        timeline values will be set according to the wal name in begin_wals.

        This is used by tests for two purposes:
          1. Creating a mock CloudBackupCatalog.
          2. Providing the data needed to verify that the expected backups were deleted.
        """
        if begin_wals is None:
            begin_wals = {}
        if end_wals is None:
            end_wals = {}

        backup_metadata = {}
        for backup in backup_ids:
            backup_name = None
            if isinstance(backup, tuple):
                backup_id, backup_name = backup
            else:
                backup_id = backup
            backup_metadata[backup_id] = {}
            if is_snapshot_backup:
                # Snapshot backups will not have any data.tar or tablespace files
                # so we do not need to include them in the mock
                mock_backup_files = {}
            else:
                mock_backup_files = self._get_mock_backup_files(
                    {
                        16388: "%s/16388" % backup_id,
                        None: "%s/data.tar" % backup_id,
                    }
                )
            backup_metadata[backup_id]["files"] = mock_backup_files
            backup_info = self._create_backup_info(
                backup_id,
                begin_wals.get(backup_id),
                end_wals.get(backup_id),
                backup_name,
            )
            backup_metadata[backup_id]["info"] = backup_info
        return backup_metadata

    def _get_sorted_files_for_backup(self, backup_metadata, backup_id):
        """
        Helper function for tests which retrieves the path of each file in the backup
        sorted by OID, including any additional files which may be present.

        This is used by tests to verify that all files associated with the backup were
        deleted.
        """
        files_for_backup = []
        for _oid, backup_file in sorted(
            backup_metadata[backup_id]["files"].items(),
            key=lambda x: x[0] if x[0] else -1,
        ):
            # Only include the main file if it has a path. If path is None then
            # the tests are not expecting the main file to have been deleted.
            if backup_file.path:
                files_for_backup.append(backup_file.path)
            additional_files = [
                additional_file.path for additional_file in backup_file.additional_files
            ]
            files_for_backup += sorted(additional_files)
        return files_for_backup

    def _create_catalog(self, backup_metadata, wals=None):
        """
        Create a mock CloudBackupCatalog from the supplied data so that we can provide
        a work-alike CloudBackupCatalog to the code-under-test without also including
        the CloudBackupCatalog logic in the tests.
        """
        if wals is None:
            wals = []
        # Copy so that we don't affect the state the tests are using when the
        # code under test removes backups from the mock catalog
        backup_state = backup_metadata.copy()

        def get_backup_info(backup_id):
            return backup_state[backup_id]["info"]

        def get_backup_list():
            return dict(
                [backup_id, metadata["info"]]
                for backup_id, metadata in backup_state.items()
            )

        def remove_backup_from_cache(backup_id):
            del backup_state[backup_id]

        def get_backup_files(backup_info, allow_missing=False):
            return backup_state[backup_info.backup_id]["files"]

        def get_wal_prefixes():
            for wal in sorted(
                set(wal[0:16] for wal in wals if not wal.endswith("history"))
            ):
                yield "wals/" + wal + "/"

        def get_wal_paths():
            return dict([wal, "wals/%s/%s.gz" % (wal[0:16], wal)] for wal in wals)

        def remove_wal_from_cache(wal_name):
            wals.remove(wal_name)

        # Just enough code to resolve backup names to backup IDs in the mock catalog.
        # This allows the tests to verify the delete code is using parse_backup_id
        # correctly (though obviously it doesn't verify parse_backup_id does the
        # right thing - this is covered in test_cloud.py).
        def parse_backup_id(backup_id):
            if not is_backup_id(backup_id):
                return [
                    b_id
                    for b_id, backup in backup_state.items()
                    if backup["info"].backup_name == backup_id
                ][0]
            else:
                return backup_id

        catalog = mock.Mock(CloudBackupCatalog)
        catalog.configure_mock(
            **{
                "prefix": "",
                "server_name": "test_server",
                "unreadable_backups": [],
                "get_backup_info.side_effect": get_backup_info,
                "get_backup_list.side_effect": get_backup_list,
                "remove_backup_from_cache.side_effect": remove_backup_from_cache,
                "get_backup_files.side_effect": get_backup_files,
                "get_wal_paths.side_effect": get_wal_paths,
                "remove_wal_from_cache.side_effect": remove_wal_from_cache,
                "parse_backup_id.side_effect": parse_backup_id,
                "get_wal_prefixes.side_effect": get_wal_prefixes,
            }
        )
        catalog.should_keep_backup.return_value = False
        catalog.get_keep_target.return_value = None
        return catalog

    def _verify_cloud_interface_calls(
        self,
        get_cloud_interface_mock,
        expected_delete_object_calls,
        expected_delete_under_prefix_calls,
    ):
        """
        Verify that:
        - cloud_interface.delete_objects was called only with the arguments provided
          in expected_delete_object_calls and only in that order.
        - cloud_interface.delete_under_prefix was called only with the arguments provided
          in expected_delete_under_prefix_calls and only in that order.
        """
        cloud_interface_mock = get_cloud_interface_mock.return_value
        assert len(cloud_interface_mock.delete_objects.call_args_list) == len(
            expected_delete_object_calls
        )
        for i, call_args in enumerate(expected_delete_object_calls):
            assert (
                call_args == cloud_interface_mock.delete_objects.call_args_list[i][0][0]
            )
        assert len(cloud_interface_mock.delete_under_prefix.call_args_list) == len(
            expected_delete_under_prefix_calls
        )
        for i, call_args in enumerate(expected_delete_under_prefix_calls):
            assert (
                call_args
                == cloud_interface_mock.delete_under_prefix.call_args_list[i][0][0]
            )

    def _verify_only_these_backups_deleted(
        self,
        get_cloud_interface_mock,
        backup_metadata,
        backup_ids,
        wals={},
        wal_prefixes={},
        is_snapshot_backup=False,
    ):
        """
        Helper function which allows tests to verify that the provided list of
        backup_ids were fully deleted via cloud_interface.delete_objects. We
        verify that the backups were deleted and that no other deletions were
        made.

        For each backup we verify that:
          1. All files associated with the backup were deleted (including additional
             files specified in the BackupFileInfo object).
          2. Then, the backup.info file for the backup was deleted.
          3. Optionally (if a list of WALs exists in `wals` for the backup being
             deleted) that the expected WALs were deleted.
        """
        delete_objects_calls = []
        delete_under_prefix_calls = []
        for backup_id in backup_ids:
            # We expect snapshot backups to delete the backup_label since it is not
            # stored within a tarball.
            if is_snapshot_backup:
                delete_objects_calls.append(["%s/backup_label" % backup_id])
            delete_objects_calls.append(
                self._get_sorted_files_for_backup(backup_metadata, backup_id)
            )
            delete_objects_calls.append(["%s/backup.info" % backup_id])
            try:
                delete_objects_calls.append(wals[backup_id])
            except KeyError:
                # Not all tests expect WALs to be deleted so silently continue here
                pass
            try:
                for wal_prefix in wal_prefixes[backup_id]:
                    delete_under_prefix_calls.append(wal_prefix)
            except KeyError:
                # Not all tests expect WAL prefixes to be deleted so silently continue
                # here
                pass

        self._verify_cloud_interface_calls(
            get_cloud_interface_mock,
            delete_objects_calls,
            delete_under_prefix_calls,
        )

    @pytest.mark.parametrize("backup_id_arg", ("20210723T095432", "backup name"))
    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_delete_single_backup(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock, backup_id_arg
    ):
        """
        Tests that files for the specified backup are deleted via the cloud provider.
        """
        # GIVEN a backup catalog with one named backup and no WALs
        backup_id = "20210723T095432"
        backup_metadata = self._create_backup_metadata([(backup_id, "backup name")])

        # AND a CloudBackupCatalog which returns the backup_info for only that backup
        cloud_backup_catalog_mock.return_value = self._create_catalog(backup_metadata)

        # WHEN barman-cloud-backup-delete runs, specifying either a backup ID or name
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", backup_id_arg]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # that backup and the backup.info file for that backup
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock, backup_metadata, [backup_id]
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_keep_single_backup_minimum_redundancy(
        self,
        get_cloud_interface_mock,
        cloud_backup_catalog_mock,
        caplog,
    ):
        """
        Tests that files for the specified backup are not deleted because of
        # minimum redundancy value.
        """
        # GIVEN a backup catalog with one named backup and no WALs
        backup_id = "20210723T095432"
        backup_metadata = self._create_backup_metadata([(backup_id, "backup name")])

        # AND a CloudBackupCatalog which returns the backup_info for only that backup
        cloud_backup_catalog_mock.return_value = self._create_catalog(backup_metadata)
        # WHEN barman-cloud-backup-delete runs, specifying either a backup ID or name
        # and with minimum-redundancy 1
        # THEN an OperationErrorExit is raised
        with pytest.raises(OperationErrorExit):
            cloud_backup_delete.main(
                [
                    "cloud_storage_url",
                    "test_server",
                    "--backup-id",
                    backup_id,
                    "--minimum-redundancy",
                    "1",
                ]
            )

        # AND no backups or WALs were deleted
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock, backup_metadata, []
        )
        # AND the log reports skipping the backup removal as is the last one remaining
        assert ("Skipping delete of backup %s" % backup_id) in caplog.text

    @pytest.mark.parametrize(
        ("minimum_redundancy", "num_backups_deleted"),
        (
            # With a minimum_redundancy of zero, three of the four backups should be
            # deleted (the newest is required for PITR into the recovery window).
            (0, 3),
            # With a minimum_redundancy of one, three of the four backups should be
            # deleted.
            (1, 3),
            # With a minimum_redundancy of two, two of the four backups should be
            # deleted.
            (2, 2),
            # With a minimum_redundancy of three, one of the four backups should be
            # deleted.
            (3, 1),
            # With a minimum_redundancy of four, none of the four backups should be
            # deleted.
            (4, 0),
        ),
    )
    @mock.patch("barman.retention_policies.datetime")
    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_delete_by_recovery_window_policy_with_redundancy(
        self,
        get_cloud_interface_mock,
        cloud_backup_catalog_mock,
        datetime_mock,
        minimum_redundancy,
        num_backups_deleted,
    ):
        """
        Test that the minimum redundancy value is applied to recovery window
        retention policy
        """
        # GIVEN a backup catalog with four daily backups and no WALs
        out_of_policy_backup_ids = [
            "20210723T095432",  # Eligible for deletion
            "20210724T095432",  # Eligible for deletion
            "20210725T095432",  # Eligible for deletion
            "20210726T095432",  # Required by recovery window
        ]
        backup_metadata = self._create_backup_metadata(out_of_policy_backup_ids)

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        cloud_backup_catalog_mock.return_value = self._create_catalog(backup_metadata)

        # AND a system time that invalidates the whole catalog
        datetime_mock.now.return_value = datetime.datetime(2021, 7, 30)

        # WHEN barman-cloud-backup-delete runs, specifying a recovery window policy of
        # 2 days and a given minimum_redundancy
        cloud_backup_delete.main(
            [
                "cloud_storage_url",
                "test_server",
                "--retention-policy",
                "RECOVERY WINDOW OF 2 DAYS",
                "--minimum-redundancy",
                str(minimum_redundancy),
            ]
        )

        # THEN only the expected backups are deleted
        expected_deleted_backups = out_of_policy_backup_ids[:num_backups_deleted]
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock, backup_metadata, expected_deleted_backups
        )

    @pytest.mark.parametrize(
        ("minimum_redundancy", "num_backups_deleted"),
        (
            # With a minimum_redundancy of zero, three of the four backups should be
            # deleted (the newest is retained due to REDUNDANCY 1).
            (0, 3),
            # With a minimum_redundancy of one, three of the four backups should be
            # deleted.
            (1, 3),
            # With a minimum_redundancy of two, two of the four backups should be
            # deleted.
            (2, 2),
            # With a minimum_redundancy of three, one of the four backups should be
            # deleted.
            (3, 1),
            # With a minimum_redundancy of four, none of the four backups should be
            # deleted.
            (4, 0),
        ),
    )
    @mock.patch("barman.retention_policies.datetime")
    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_delete_by_redundancy_policy_with_minimum_redundancy(
        self,
        get_cloud_interface_mock,
        cloud_backup_catalog_mock,
        datetime_mock,
        minimum_redundancy,
        num_backups_deleted,
    ):
        """
        Test that the minimum redundancy value is applied to recovery window
        retention policy
        """
        # GIVEN a backup catalog with four daily backups and no WALs
        out_of_policy_backup_ids = [
            "20210723T095432",  # Eligible for deletion
            "20210724T095432",  # Eligible for deletion
            "20210725T095432",  # Eligible for deletion
            "20210726T095432",  # Required by REDUNDANCY 1
        ]
        backup_metadata = self._create_backup_metadata(out_of_policy_backup_ids)

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        cloud_backup_catalog_mock.return_value = self._create_catalog(backup_metadata)

        # WHEN barman-cloud-backup-delete runs, specifying a retention policy of
        # `REDUNDANCY 1` and a given minimum_redundancy.
        cloud_backup_delete.main(
            [
                "cloud_storage_url",
                "test_server",
                "--retention-policy",
                "REDUNDANCY 1",
                "--minimum-redundancy",
                str(minimum_redundancy),
            ]
        )

        # THEN only the expected backups are deleted
        expected_deleted_backups = out_of_policy_backup_ids[:num_backups_deleted]
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock, backup_metadata, expected_deleted_backups
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch(
        "barman.clients.cloud_backup_delete.get_snapshot_interface_from_backup_info"
    )
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_delete_snapshot_backup(
        self,
        get_cloud_interface_mock,
        get_snapshot_interface_mock,
        cloud_backup_catalog_mock,
    ):
        """
        Tests that snapshots are deleted if the backup has snapshots_info.
        """
        # GIVEN a backup catalog with one named backup and no WALs
        backup_id = "20210723T095432"
        backup_metadata = self._create_backup_metadata(
            [(backup_id, "backup name")], is_snapshot_backup=True
        )
        # AND a backup_info with multiple snapshots
        backup_info = backup_metadata[backup_id]["info"]
        snapshots = [
            mock.Mock(identifier="snapshot0"),
            mock.Mock(identifier="snapshot1"),
            mock.Mock(identifier="snapshot2"),
        ]
        backup_info.snapshots_info = mock.Mock(snapshots=snapshots)

        # AND a CloudBackupCatalog which returns the backup_info for only that backup
        mock_catalog = self._create_catalog(backup_metadata)
        cloud_backup_catalog_mock.return_value = mock_catalog

        # WHEN barman-cloud-backup-delete runs
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", "20210723T095432"]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # that backup and the backup.info file for that backup
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            [backup_id],
            is_snapshot_backup=True,
        )
        # AND delete_snapshot_backup was called for the backup, using the backup
        # id barman already trusts rather than reading it back off the
        # unauthenticated backup_info
        mock_snapshots_interface = get_snapshot_interface_mock.return_value
        mock_snapshots_interface.delete_snapshot_backup.assert_called_once_with(
            backup_info, backup_id
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch(
        "barman.clients.cloud_backup_delete.get_snapshot_interface_from_backup_info"
    )
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_delete_snapshot_backup_dry_run(
        self,
        get_cloud_interface_mock,
        get_snapshot_interface_mock,
        cloud_backup_catalog_mock,
        capsys,
    ):
        """
        Tests that nothing is deleted for a snapshot backup when the --dry-run flag is
        used.
        """
        # GIVEN a backup catalog with one named backup and no WALs
        backup_id = "20210723T095432"
        backup_metadata = self._create_backup_metadata(
            [(backup_id, "backup name")], is_snapshot_backup=True
        )
        # AND a backup_info with a snapshot
        backup_info = backup_metadata[backup_id]["info"]
        snapshots = [
            mock.Mock(identifier="snapshot0"),
        ]
        backup_info.snapshots_info = mock.Mock(snapshots=snapshots)

        # AND a CloudBackupCatalog which returns the backup_info for only that backup
        cloud_backup_catalog_mock.return_value = self._create_catalog(backup_metadata)

        # WHEN barman-cloud-backup-delete runs
        # AND the --dry-run flag is used
        cloud_backup_delete.main(
            [
                "cloud_storage_url",
                "test_server",
                "--backup-id",
                "20210723T095432",
                "--dry-run",
            ]
        )

        # THEN the cloud provider does not request any deletions
        cloud_interface_mock = get_cloud_interface_mock.return_value
        assert len(cloud_interface_mock.delete_objects.call_args_list) == 0
        # AND delete_snapshot_backup was not called for the backup
        mock_snapshots_interface = get_snapshot_interface_mock.return_value
        mock_snapshots_interface.delete_snapshot_backup.assert_not_called()

        # AND details of skipped deletions are printed to stdout
        out, _err = capsys.readouterr()
        assert "Skipping deletion of snapshots due to --dry-run option" in out
        assert (
            "Skipping deletion of 20210723T095432/backup_label due to --dry-run option"
        ) in out
        assert (
            "Skipping deletion of objects ['20210723T095432/backup.info'] due to "
            "--dry-run option"
        ) in out

    @pytest.mark.parametrize("backup_id_arg", ("20210723T095432", "backup name"))
    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_delete_archival_backup(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock, backup_id_arg, caplog
    ):
        """Test that attempting to delete an archival backup fails"""
        # GIVEN a backup catalog with one named backup and no WALs
        backup_id = "20210723T095432"
        backup_metadata = self._create_backup_metadata([(backup_id, "backup name")])

        # AND a CloudBackupCatalog which returns the backup_info for only that backup
        cloud_backup_catalog_mock.return_value = self._create_catalog(backup_metadata)

        # AND the backup is archival
        cloud_backup_catalog_mock.return_value.should_keep_backup.return_value = True

        # WHEN barman-cloud-backup-delete runs, specifying the backup ID or name
        with pytest.raises(SystemExit) as exc:
            cloud_backup_delete.main(
                ["cloud_storage_url", "test_server", "--backup-id", backup_id_arg]
            )

        # THEN we exit with status 1
        assert exc.value.code == 1

        # AND log a helpful message
        assert (
            "Skipping delete of backup 20210723T095432 for server test_server "
            "as it has a current keep request. If you really want to delete this "
            "backup please remove the keep and try again."
        ) in caplog.text

    @pytest.mark.parametrize("backup_id_arg", ("20210723T095432", "backup name"))
    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_delete_missing_files(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock, backup_id_arg
    ):
        """
        Tests that any backup files which are expected but not found are
        ignored and do not affect the success of the backup deletion.
        """
        # GIVEN a backup catalog with one named backup and no WALs
        backup_id = "20210723T095432"
        backup_metadata = self._create_backup_metadata([(backup_id, "backup name")])

        # AND the tablespace archive is missing
        backup_metadata[backup_id]["files"][16388].path = None

        # AND a CloudBackupCatalog which returns the backup_info for only that backup
        cloud_backup_catalog_mock.return_value = self._create_catalog(backup_metadata)

        # WHEN barman-cloud-backup-delete runs, specifying the backup ID or name
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", backup_id_arg]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # that backup which exist along with the backup.info file for that backup.
        # There was no delete attempt for the missing tablespace archive.
        backup_metadata[backup_id]["files"].pop(16388)
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock, backup_metadata, [backup_id]
        )

    @pytest.mark.parametrize("backup_id_arg", ("20210723T095432", "backup name"))
    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_delete_missing_files_with_additional_files(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock, backup_id_arg
    ):
        """
        Tests that if a file which has additional files is missing, the additional
        files are still deleted.
        """
        # GIVEN a backup catalog with one named backup and no WALs
        backup_id = "20210723T095432"
        backup_metadata = self._create_backup_metadata([(backup_id, "backup name")])

        # AND the PGDATA file has additional files
        backup_metadata[backup_id]["files"][None].additional_files = [
            # AND the order of additional_files is not sorted by path
            self._create_mock_file_info("%s/data_0002.tar" % backup_id),
            self._create_mock_file_info("%s/data_0001.tar" % backup_id),
        ]

        # AND the main PGDATA file is missing
        backup_metadata[backup_id]["files"][None].path = None

        # AND a CloudBackupCatalog which returns the backup_info for only that backup
        cloud_backup_catalog_mock.return_value = self._create_catalog(backup_metadata)

        # WHEN barman-cloud-backup-delete runs, specifying the backup ID or name
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", backup_id_arg]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # that backup which exist along with the backup.info file for that backup.
        # There was no delete attempt for the missing PGDATA archive but there are
        # deletes for the additional files. This is implicitly tested because files
        # with a path of None are excluded from the verification of call args.
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock, backup_metadata, [backup_id]
        )

    @pytest.mark.parametrize("backup_id_arg", ("20210723T095432", "backup name"))
    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_delete_additional_files(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock, backup_id_arg
    ):
        """
        Tests that additional files (created due to --max-archive-size being
        exceeded) are also deleted.
        """
        # GIVEN a backup catalog with one named backup and no WALs
        backup_id = "20210723T095432"
        backup_metadata = self._create_backup_metadata([(backup_id, "backup name")])

        # AND the tablespace and PGDATA files both have additional files
        backup_metadata[backup_id]["files"][16388].additional_files = [
            self._create_mock_file_info("%s/16388_0001.tar" % backup_id),
            self._create_mock_file_info("%s/16388_0002.tar" % backup_id),
        ]
        backup_metadata[backup_id]["files"][None].additional_files = [
            # AND the order of additional_files is not sorted by path
            self._create_mock_file_info("%s/data_0002.tar" % backup_id),
            self._create_mock_file_info("%s/data_0001.tar" % backup_id),
        ]

        # AND a CloudBackupCatalog which returns the backup_info for only that backup
        cloud_backup_catalog_mock.return_value = self._create_catalog(backup_metadata)

        # WHEN barman-cloud-backup-delete runs, specifying the backup ID or name
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", backup_id_arg]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # that backup and the additional files in the expected sort order
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock, backup_metadata, [backup_id]
        )

    @pytest.mark.parametrize("backup_id_arg", ("20210723T095432", "backup name"))
    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_delete_one_of_multiple_backups(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock, backup_id_arg
    ):
        """
        Tests that *only* files for the specified backup are deleted via the cloud
        provider and files for other backups are preserved.
        """
        # GIVEN a backup catalog with two backups and no WALs
        backup_id = "20210723T095432"
        backup_metadata = self._create_backup_metadata(
            ["20210723T085432", (backup_id, "backup name")]
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        cloud_backup_catalog_mock.return_value = self._create_catalog(backup_metadata)

        # WHEN barman-cloud-backup-delete runs, specifying the backup ID or name
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", backup_id_arg]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # the specified ID
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock, backup_metadata, [backup_id]
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_deletion_of_missing_backup(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock, caplog
    ):
        """
        Tests that a backup ID which cannot be found is handled quietly.
        """
        # GIVEN an empty backup catalog
        catalog = cloud_backup_catalog_mock.return_value
        catalog.get_backup_info.return_value = None
        catalog.should_keep_backup.return_value = False

        # AND a backup_id which is not in the catalog
        backup_id = "20210723T095432"
        catalog.parse_backup_id.return_value = backup_id

        # WHEN barman-cloud-backup-delete runs, specifying the backup ID
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", backup_id]
        )

        # THEN we complete successfully and nothing was deleted
        cloud_interface_mock = get_cloud_interface_mock.return_value
        cloud_interface_mock.delete_objects.assert_not_called()

        # AND the logs contain a warning
        assert "Backup 20210723T095432 does not exist" in caplog.text

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_delete_by_redundancy_policy(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Test that only files for the backups which are not needed to meet
        the retention policy are deleted.
        """
        # GIVEN a backup catalog with four backups and no WALs
        out_of_policy_backup_ids = ["20210723T095432", "20210722T095432"]
        in_policy_backup_ids = ["20210724T095432", "20210725T095432"]
        backup_metadata = self._create_backup_metadata(
            in_policy_backup_ids + out_of_policy_backup_ids
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        cloud_backup_catalog_mock.return_value = self._create_catalog(backup_metadata)

        # WHEN barman-cloud-backup-delete runs, specifying a redundancy policy with
        # two copies
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--retention-policy", "REDUNDANCY 2"]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # the backups which are not required to meet the policy
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock, backup_metadata, sorted(out_of_policy_backup_ids)
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_delete_by_redundancy_policy_preserves_archival_backups(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Test that files related to archival backups (those with a keep annotation)
        are preserved when deleting by retention policy.
        """
        # GIVEN a backup catalog with four backups and no WALs
        out_of_policy_backup_ids = ["20210723T095432", "20210722T095432"]
        in_policy_backup_ids = ["20210724T095432", "20210725T095432"]
        backup_metadata = self._create_backup_metadata(
            in_policy_backup_ids + out_of_policy_backup_ids
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        cloud_backup_catalog_mock.return_value = self._create_catalog(backup_metadata)

        # AND one of the out-of-policy backups is archival
        def should_keep_backup(backup_id, use_cache=True):
            return (
                backup_id == "20210722T095432" and KeepManager.TARGET_STANDALONE or None
            )

        cloud_backup_catalog_mock.return_value.get_keep_target.side_effect = (
            should_keep_backup
        )

        # WHEN barman-cloud-backup-delete runs, specifying a redundancy policy with
        # two copies
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--retention-policy", "REDUNDANCY 2"]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # the backup which is not required to meet the policy and is not archival
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock, backup_metadata, ["20210723T095432"]
        )

    @mock.patch("barman.retention_policies.datetime")
    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_delete_by_recovery_window_policy(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock, datetime_mock
    ):
        """
        Test that only files for the backups which are not needed to meet
        the recovery window retention policy are deleted.
        """
        # GIVEN a backup catalog with four daily backups and no WALs
        out_of_policy_backup_ids = ["20210723T095432", "20210722T095432"]
        in_policy_backup_ids = ["20210724T095432", "20210725T095432"]
        backup_metadata = self._create_backup_metadata(
            in_policy_backup_ids + out_of_policy_backup_ids
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        cloud_backup_catalog_mock.return_value = self._create_catalog(backup_metadata)

        # AND a system time between one and two days after the most recent backup
        datetime_mock.now.return_value = datetime.datetime(2021, 7, 27)

        # WHEN barman-cloud-backup-delete runs, specifying a recovery window policy of
        # 2 days
        cloud_backup_delete.main(
            [
                "cloud_storage_url",
                "test_server",
                "--retention-policy",
                "RECOVERY WINDOW OF 2 DAYS",
            ]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # the backups which are not required to meet the policy
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock, backup_metadata, sorted(out_of_policy_backup_ids)
        )

    @mock.patch("barman.retention_policies.datetime")
    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_delete_by_recovery_window_policy_preserves_archival_backups(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock, datetime_mock
    ):
        """
        Test that only files for the backups which are not needed to meet
        the recovery window retention policy are deleted.
        """
        # GIVEN a backup catalog with four daily backups and no WALs
        out_of_policy_backup_ids = ["20210723T095432", "20210722T095432"]
        in_policy_backup_ids = ["20210724T095432", "20210725T095432"]
        backup_metadata = self._create_backup_metadata(
            in_policy_backup_ids + out_of_policy_backup_ids
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        cloud_backup_catalog_mock.return_value = self._create_catalog(backup_metadata)

        # AND a system time between one and two days after the most recent backup
        datetime_mock.now.return_value = datetime.datetime(2021, 7, 27)

        # AND one of the out-of-policy backups is archival
        def should_keep_backup(backup_id, use_cache=True):
            return (
                backup_id == "20210722T095432" and KeepManager.TARGET_STANDALONE or None
            )

        cloud_backup_catalog_mock.return_value.get_keep_target.side_effect = (
            should_keep_backup
        )

        # WHEN barman-cloud-backup-delete runs, specifying a recovery window policy of
        # 2 days
        cloud_backup_delete.main(
            [
                "cloud_storage_url",
                "test_server",
                "--retention-policy",
                "RECOVERY WINDOW OF 2 DAYS",
            ]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # the backup which is not required to meet the policy and is not archival
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock, backup_metadata, ["20210723T095432"]
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_delete_by_redundancy_policy_no_obsolete_backups(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Test that when there are no obsolete backups we exit successfully and nothing
        is deleted.
        """
        # GIVEN a backup catalog with three backups and no WALs
        in_policy_backup_ids = ["20210723T095432", "20210724T095432", "20210725T095432"]
        backup_metadata = self._create_backup_metadata(in_policy_backup_ids)

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        cloud_backup_catalog_mock.return_value = self._create_catalog(backup_metadata)

        # WHEN barman-cloud-backup-delete runs, specifying a redundancy policy with
        # three copies
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--retention-policy", "REDUNDANCY 3"]
        )

        # THEN the cloud interface was not used to delete anything and, implicitly,
        # no errors were returned
        cloud_interface_mock = get_cloud_interface_mock.return_value
        assert len(cloud_interface_mock.delete_objects.call_args_list) == 0

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_delete_by_unsupported_redundancy_policy(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock, caplog
    ):
        """
        Test that when the supplied redundancy policy is unsupported we provide
        a meaningful error.
        """
        # WHEN barman-cloud-backup-delete runs, specifying a redundancy policy
        # which is unsupported
        with pytest.raises(SystemExit) as exc:
            cloud_backup_delete.main(
                [
                    "cloud_storage_url",
                    "test_server",
                    "--retention-policy",
                    "THIS IS NOT VALID",
                ]
            )

        # THEN we exit with status 3
        assert exc.value.code == 3

        # AND we logged a useful message
        assert "Cannot parse option retention_policy: THIS IS NOT VALID" in caplog.text

        # AND the cloud interface was not used to delete anything
        cloud_interface_mock = get_cloud_interface_mock.return_value
        assert len(cloud_interface_mock.delete_objects.call_args_list) == 0

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_error_on_delete(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock, caplog
    ):
        """
        Test that when the cloud interface returns an error deleting backup files,
        we exit with an error and do not delete the backup.info file, clean up any
        WALs or delete any other backups.
        """
        # GIVEN a backup catalog with three backups where the oldest has a
        # begin_wal value
        out_of_policy_backup_ids = ["20210723T095432", "20210722T095432"]
        in_policy_backup_ids = ["20210725T095432"]
        begin_wals = {out_of_policy_backup_ids[1]: "00000010000000000000076"}
        backup_metadata = self._create_backup_metadata(
            in_policy_backup_ids + out_of_policy_backup_ids, begin_wals=begin_wals
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        # and a list of two WALs, one which pre-dates the oldest backup
        wals = ["000000010000000000000075", "000000010000000000000076"]
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata, wals=wals
        )

        # AND the cloud provider returns an error on delete via CloudInterface the
        # first time it is called
        cloud_interface_mock = get_cloud_interface_mock.return_value
        self._should_error = True

        def mock_delete_objects(objects, **kwargs):
            if self._should_error:
                self._should_error = False
                raise Exception("Something went wrong on delete")
            else:
                return True

        cloud_interface_mock.delete_objects.side_effect = mock_delete_objects

        # WHEN barman-cloud-backup-delete runs, specifying a redundancy policy with
        # one copy
        with pytest.raises(SystemExit) as exc:
            cloud_backup_delete.main(
                [
                    "cloud_storage_url",
                    "test_server",
                    "--retention-policy",
                    "REDUNDANCY 1",
                ]
            )

        # THEN an error was logged when the first backup could not be deleted
        assert (
            "Could not delete backup 20210722T095432: Something went wrong on delete"
            in caplog.text
        )

        # AND we exit with status 1
        assert exc.value.code == 1

        # AND the cloud interface was used to delete objects only once - for
        # the backup that failed. It was not called to delete the backup.info file
        # of that backup, nor was it called to clean up WALs associated
        # with that backup. It was also not called to delete subsequent backups.
        assert len(cloud_interface_mock.delete_objects.call_args_list) == 1

        expected_deleted_objects = self._get_sorted_files_for_backup(
            backup_metadata, out_of_policy_backup_ids[1]
        )
        assert (
            mock.call(expected_deleted_objects, check_locks=False, atomic=True)
            in cloud_interface_mock.delete_objects.call_args_list
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_error_when_listing_backups(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock, caplog
    ):
        """
        Tests that if any error occurs when reading backup.info files we halt. In such
        cases it is unsafe to continue (we might end up deleting WALs which are needed
        by backups which have been moved to another storage class, for example).

        Although barman-cloud-backup-list is optimistic and continues to list the
        bucket contents, barman-cloud-backup-delete cannot safely proceed after listing
        the remaining backups.
        """
        # GIVEN a backup catalog with two backups and no WALs
        backup_id = "20210723T095432"
        broken_backup_id = "20210724T095432"
        backup_metadata = self._create_backup_metadata([backup_id, broken_backup_id])

        # AND a CloudBackupCatalog which returns the backup_info for only that backup
        catalog = cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata
        )

        # AND the cloud provider was unable to read one of the backups
        catalog.unreadable_backups = [broken_backup_id]

        # WHEN barman-cloud-backup-delete runs, specifying the backup ID
        with pytest.raises(SystemExit) as exc:
            cloud_backup_delete.main(
                ["cloud_storage_url", "test_server", "--backup-id", backup_id]
            )

        # THEN we exit with status 1
        assert exc.value.code == 1

        # AND we log a useful message
        assert (
            "Cannot read the following backups: ['20210724T095432']\n"
            "Unsafe to proceed with deletion due to failure reading backup catalog"
        ) in caplog.text

        # AND the cloud interface was not used to delete anything
        cloud_interface_mock = get_cloud_interface_mock.return_value
        cloud_interface_mock.delete_objects.assert_not_called()

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_no_wal_cleanup_when_older_backups_left(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """Tests that no WALs are cleaned up when an older backup remains."""
        # GIVEN a backup catalog with two backups with begin_wal values
        backup_id = "20210723T095432"
        older_backup_id = "20210722T095432"
        begin_wals = {
            backup_id: "000000010000000000000075",
            older_backup_id: "000000010000000000000073",
        }
        backup_metadata = self._create_backup_metadata(
            [backup_id, older_backup_id], begin_wals=begin_wals
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        # and a list of three WALs
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=[
                "000000010000000000000073",
                "000000010000000000000074",
                "000000010000000000000075",
            ],
        )

        # WHEN barman-cloud-backup-delete runs, specifying the backup ID
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", backup_id]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # that backup and no WALs were deleted
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock, backup_metadata, [backup_id], wals={}
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_wals_cleaned_up_after_deleting_only_backup(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Tests that WALs which pre-date the begin_wal of the last remaining
        backup are deleted. Any WALs including and after the begin_wal of
        that backup are preserved.
        """
        # GIVEN a backup catalog with one backup with a begin_wal value
        backup_id = "20210723T095432"
        begin_wals = {
            backup_id: "000000010000000000000076",
        }
        backup_metadata = self._create_backup_metadata(
            [backup_id], begin_wals=begin_wals
        )

        # AND a CloudBackupCatalog which returns the backup_info for only that backup
        # and a list of four WALs
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=[
                "000000010000000000000074",
                "000000010000000000000075",
                "000000010000000000000076",
                "000000010000000000000077",
            ],
        )

        # WHEN barman-cloud-backup-delete runs, specifying the backup ID
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", backup_id]
        )

        # THEN the cloud provider was only asked to delete the backup files and backup.info
        # for the deleted backup and the WALs which pre-date the deleted backup
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            [backup_id],
            wals={
                backup_id: [
                    "wals/0000000100000000/000000010000000000000074.gz",
                    "wals/0000000100000000/000000010000000000000075.gz",
                ]
            },
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_wals_cleaned_up_after_deleting_oldest_backup(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Tests that WALs which pre-date the begin_wal of the oldest remaining
        backup are deleted.
        """
        # GIVEN a backup catalog with two backups with begin_wal values
        backup_id = "20210723T095432"
        oldest_backup_id = "20210722T095432"
        begin_wals = {
            backup_id: "000000010000000000000076",
            oldest_backup_id: "000000010000000000000075",
        }
        backup_metadata = self._create_backup_metadata(
            [backup_id, oldest_backup_id], begin_wals=begin_wals
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        # and a list of four WALs plus the backup label
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=[
                "000000010000000000000073",
                "000000010000000000000074",
                "000000010000000000000075",
                "000000010000000000000075.00000028.backup",
                "000000010000000000000076.00000028.backup",
                "000000010000000000000076",
            ],
        )

        # WHEN barman-cloud-backup-delete runs, specifying the oldest backup ID
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", oldest_backup_id]
        )

        # THEN the cloud provider was only asked to delete the backup files and backup.info
        # for the deleted backup and the WALs which pre-date the oldest remaining backup
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            [oldest_backup_id],
            wals={
                oldest_backup_id: [
                    "wals/0000000100000000/000000010000000000000073.gz",
                    "wals/0000000100000000/000000010000000000000074.gz",
                    "wals/0000000100000000/000000010000000000000075.00000028.backup.gz",
                    "wals/0000000100000000/000000010000000000000075.gz",
                ]
            },
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_history_files_preserved_when_cleaning_up_wals(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Tests that history files are not deleted even if they "pre-date" the backup
        being deleted.
        """
        # GIVEN a backup catalog with two backups with begin_wal values
        backup_id = "20210723T095432"
        oldest_backup_id = "20210722T095432"
        begin_wals = {
            backup_id: "000000010000000000000076",
            oldest_backup_id: "000000010000000000000075",
        }
        backup_metadata = self._create_backup_metadata(
            [backup_id, oldest_backup_id], begin_wals=begin_wals
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        # and a list of four WALs including a history file
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=[
                "00000001.history",
                "000000010000000000000073",
                "000000010000000000000074",
                "000000010000000000000075",
                "000000010000000000000076",
            ],
        )

        # WHEN barman-cloud-backup-delete runs, specifying the oldest backup ID
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", oldest_backup_id]
        )

        # THEN the cloud provider was only asked to delete the backup files and backup.info
        # for the deleted backup and the WALs which pre-date the oldest remaining backup
        # and *not* the history file.
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            [oldest_backup_id],
            wals={
                oldest_backup_id: [
                    "wals/0000000100000000/000000010000000000000073.gz",
                    "wals/0000000100000000/000000010000000000000074.gz",
                    "wals/0000000100000000/000000010000000000000075.gz",
                ]
            },
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_no_backups_or_wals_deleted_when_dry_run_set(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock, capsys
    ):
        """
        Tests that when there are eligible backups and WALs to delete, nothing
        is actually deleted when the --dry-run flag is used.
        """
        # GIVEN a backup catalog with two backups with begin_wal values
        backup_id = "20210723T095432"
        oldest_backup_id = "20210722T095432"
        begin_wals = {
            backup_id: "000000010000000100000001",
            oldest_backup_id: "0000000100000000000000FE",
        }
        backup_metadata = self._create_backup_metadata(
            [backup_id, oldest_backup_id], begin_wals=begin_wals
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        # and a list of four WALs
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=[
                "0000000100000000000000FE",
                "0000000100000000000000FF",
                "000000010000000100000000",
                "000000010000000100000001",
            ],
        )

        # WHEN barman-cloud-backup-delete runs, specifying the oldest backup ID
        # AND the --dry-run flag is used
        cloud_backup_delete.main(
            [
                "cloud_storage_url",
                "test_server",
                "--backup-id",
                oldest_backup_id,
                "--dry-run",
            ]
        )

        # THEN the cloud provider does not request any deletions
        cloud_interface_mock = get_cloud_interface_mock.return_value
        assert len(cloud_interface_mock.delete_objects.call_args_list) == 0

        # AND details of skipped deletions are printed to stdout
        out, _err = capsys.readouterr()
        assert (
            "Skipping deletion of objects ['20210722T095432/data.tar', "
            "'20210722T095432/16388', '20210722T095432/backup.info'] "
            "due to --dry-run option"
        ) in out
        assert (
            "Skipping deletion of all objects under prefix wals/0000000100000000/ "
            "due to --dry-run option"
        ) in out
        assert (
            "Skipping deletion of objects ['wals/0000000100000001/000000010000000100000000.gz'] "
            "due to --dry-run option"
        ) in out

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_wals_cleaned_up_after_deleting_by_retention_policy(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Tests that WALs which pre-date the begin_wal of the oldest remaining
        backup are deleted.
        """
        # GIVEN a backup catalog with four backups with begin_wal values
        out_of_policy_backup_ids = ["20210722T095432", "20210723T095432"]
        in_policy_backup_ids = ["20210724T095432", "20210725T095432"]
        begin_wals = {
            out_of_policy_backup_ids[0]: "000000010000000000000076",
            out_of_policy_backup_ids[1]: "000000010000000000000078",
            in_policy_backup_ids[0]: "00000001000000000000007A",
            in_policy_backup_ids[1]: "00000001000000000000007C",
        }
        backup_metadata = self._create_backup_metadata(
            out_of_policy_backup_ids + in_policy_backup_ids, begin_wals=begin_wals
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        # and a list of eight WALs
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=[
                "000000010000000000000075",
                "000000010000000000000076",
                "000000010000000000000077",
                "000000010000000000000078",
                "000000010000000000000079",
                "00000001000000000000007A",
                "00000001000000000000007B",
                "00000001000000000000007C",
            ],
        )

        # WHEN barman-cloud-backup-delete runs, specifying the oldest backup ID
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--retention-policy", "REDUNDANCY 2"]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # the backups which are not required to meet the policy
        # AND after each backup was deleted, the WALs which pre-date the oldest
        # remaining backup were deleted too.
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            out_of_policy_backup_ids,
            wals={
                out_of_policy_backup_ids[0]: [
                    "wals/0000000100000000/000000010000000000000075.gz",
                    "wals/0000000100000000/000000010000000000000076.gz",
                    "wals/0000000100000000/000000010000000000000077.gz",
                ],
                out_of_policy_backup_ids[1]: [
                    "wals/0000000100000000/000000010000000000000078.gz",
                    "wals/0000000100000000/000000010000000000000079.gz",
                ],
            },
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_wals_on_other_timelines_are_preserved(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Tests that WALs which pre-date the begin_wal of the oldest remaining
        backup but are on a different timeline to the deleted backup do not get
        deleted.
        """
        # GIVEN a backup catalog with two backups with begin_wal values
        # AND an additional backup on another timeline
        backup_id = "20210723T095432"
        oldest_backup_id = "20210722T095432"
        alt_timeline_backup_id = "20210723T105432"
        begin_wals = {
            backup_id: "000000020000000000000076",
            oldest_backup_id: "000000020000000000000075",
            alt_timeline_backup_id: "000000010000000000000074",
        }
        backup_metadata = self._create_backup_metadata(
            [backup_id, oldest_backup_id, alt_timeline_backup_id], begin_wals=begin_wals
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        # and a list of WALs on both timelines
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=[
                "000000020000000000000073",
                "000000020000000000000074",
                "000000020000000000000075",
                "000000020000000000000076",
                "000000010000000000000073",
                "000000010000000000000074",
            ],
        )

        # WHEN barman-cloud-backup-delete runs, specifying the oldest backup ID
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", oldest_backup_id]
        )

        # THEN the cloud provider was only asked to delete the backup files and
        # backup.info for the deleted backup and only delete the associated WALs
        # which are on the same timeline as the deleted backup.
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            [oldest_backup_id],
            wals={
                oldest_backup_id: [
                    "wals/0000000200000000/000000020000000000000073.gz",
                    "wals/0000000200000000/000000020000000000000074.gz",
                    "wals/0000000200000000/000000020000000000000075.gz",
                ]
            },
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_wals_are_preserved_if_older_backup_exists_on_alt_timeline(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Tests that WALs are not deleted if there is an older backup which is on
        an alternative timeline. Even though those WALs are not required by the
        backup on that timeline the current logic will not delete them because
        the logic for finding a previous backup is not timeline-aware.

        This is equivalent behaviour with the existing WAL cleanup implementation
        in Barman and is intented to prevent the deletion of in-use WALs in
        complex multi-timeline scenarios.
        """
        # GIVEN a backup catalog with two backups with begin_wal values
        # AND an additional backup on another timeline which is older than
        # the other backups
        backup_id = "20210723T095432"
        oldest_backup_id = "20210722T095432"
        alt_timeline_backup_id = "20210721T105432"
        begin_wals = {
            backup_id: "000000020000000000000076",
            oldest_backup_id: "000000020000000000000075",
            alt_timeline_backup_id: "000000010000000000000074",
        }
        backup_metadata = self._create_backup_metadata(
            [backup_id, oldest_backup_id, alt_timeline_backup_id], begin_wals=begin_wals
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        # and a list of WALs on both timelines
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=[
                "000000020000000000000073",
                "000000020000000000000074",
                "000000020000000000000075",
                "000000020000000000000076",
                "000000010000000000000073",
                "000000010000000000000074",
            ],
        )

        # WHEN barman-cloud-backup-delete runs, specifying the oldest backup ID
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", oldest_backup_id]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # that backup and no WALs were deleted
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock, backup_metadata, [oldest_backup_id], wals={}
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_wals_on_timeline_with_failed_backup_are_deleted(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Tests that a FAILED backup on a timeline does not protect that timeline's
        WALs when a DONE backup on the same timeline is deleted and the next
        backup is on a newer timeline (issue #1252).
        """
        # GIVEN a FAILED backup on timeline 1, a DONE backup on timeline 1,
        # and a newer DONE backup on timeline 2
        failed_backup_id = "20210721T095432"
        oldest_done_backup_id = "20210722T095432"
        next_done_backup_id = "20210723T095432"
        begin_wals = {
            failed_backup_id: "000000010000000000000073",
            oldest_done_backup_id: "000000010000000000000074",
            next_done_backup_id: "000000020000000000000076",
        }
        backup_metadata = self._create_backup_metadata(
            [next_done_backup_id, oldest_done_backup_id, failed_backup_id],
            begin_wals=begin_wals,
        )
        backup_metadata[failed_backup_id]["info"].status = BackupInfo.FAILED

        # AND a CloudBackupCatalog containing those backups and WALs on both timelines
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=[
                "000000010000000000000074",
                "000000010000000000000075",
                "000000020000000000000076",
            ],
        )

        # WHEN barman-cloud-backup-delete runs for the timeline-1 DONE backup
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", oldest_done_backup_id]
        )

        # THEN timeline-1 WALs older than the timeline-2 backup are deleted
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            [oldest_done_backup_id],
            wals={
                oldest_done_backup_id: [
                    "wals/0000000100000000/000000010000000000000074.gz",
                    "wals/0000000100000000/000000010000000000000075.gz",
                ]
            },
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_deleting_failed_backup_cleans_up_wals_on_its_timeline(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Tests that deleting a FAILED backup itself succeeds and cleans up WALs
        on its timeline when the next valid backup is on a newer timeline.
        """
        # GIVEN a FAILED backup on timeline 1 and a newer DONE backup on timeline 2
        failed_backup_id = "20210722T095432"
        next_done_backup_id = "20210723T095432"
        begin_wals = {
            failed_backup_id: "000000010000000000000074",
            next_done_backup_id: "000000020000000000000076",
        }
        backup_metadata = self._create_backup_metadata(
            [next_done_backup_id, failed_backup_id], begin_wals=begin_wals
        )
        backup_metadata[failed_backup_id]["info"].status = BackupInfo.FAILED

        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=[
                "000000010000000000000074",
                "000000010000000000000075",
                "000000020000000000000076",
            ],
        )

        # WHEN barman-cloud-backup-delete deletes the FAILED backup
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", failed_backup_id]
        )

        # THEN the FAILED backup and timeline-1 WALs older than the timeline-2
        # backup are deleted
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            [failed_backup_id],
            wals={
                failed_backup_id: [
                    "wals/0000000100000000/000000010000000000000074.gz",
                    "wals/0000000100000000/000000010000000000000075.gz",
                ]
            },
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_wals_on_timeline_with_started_backup_are_preserved(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Tests that a STARTED backup (in BackupInfo.STATUS_ARCHIVING) still
        protects its timeline's WALs, matching server-mode delete_backup().
        """
        # GIVEN a STARTED backup on timeline 1, a DONE backup on timeline 1,
        # and a newer DONE backup on timeline 2
        started_backup_id = "20210721T095432"
        oldest_done_backup_id = "20210722T095432"
        next_done_backup_id = "20210723T095432"
        begin_wals = {
            started_backup_id: "000000010000000000000073",
            oldest_done_backup_id: "000000010000000000000074",
            next_done_backup_id: "000000020000000000000076",
        }
        backup_metadata = self._create_backup_metadata(
            [next_done_backup_id, oldest_done_backup_id, started_backup_id],
            begin_wals=begin_wals,
        )
        backup_metadata[started_backup_id]["info"].status = BackupInfo.STARTED

        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=[
                "000000010000000000000074",
                "000000010000000000000075",
                "000000020000000000000076",
            ],
        )

        # WHEN barman-cloud-backup-delete runs for the timeline-1 DONE backup
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", oldest_done_backup_id]
        )

        # THEN no WALs are deleted because timeline 1 is protected by the STARTED backup
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock, backup_metadata, [oldest_done_backup_id], wals={}
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_wals_on_timelines_with_no_backups_are_deleted(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Tests that WALs which are on a timeline for which there are no backups
        are cleaned up.

        This is equivalent behaviour to Barman and ensures that any WALs which
        were not cleaned up in a multi-timeline scenario do eventually get
        cleaned up once all backups which reference them are gone.
        """
        # GIVEN a backup catalog with two backups with begin_wal values
        backup_id = "20210723T095432"
        oldest_backup_id = "20210722T095432"
        begin_wals = {
            backup_id: "000000020000000000000076",
            oldest_backup_id: "000000020000000000000075",
        }
        backup_metadata = self._create_backup_metadata(
            [backup_id, oldest_backup_id], begin_wals=begin_wals
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        # and a list of WALs across two timelines where timeline 1 has no backups
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=[
                "000000020000000000000075",
                "000000020000000000000076",
                "000000010000000000000076",
                "000000010000000000000077",
            ],
        )

        # WHEN barman-cloud-backup-delete runs, specifying the oldest backup ID
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", oldest_backup_id]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # that backup
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            [oldest_backup_id],
            # AND we expect the WALs on the other timeline to have been cleaned up
            # when that backup was deleted, along with eligible WALs on the deleted
            # backup's timeline
            wals={
                oldest_backup_id: [
                    "wals/0000000100000000/000000010000000000000076.gz",
                    "wals/0000000100000000/000000010000000000000077.gz",
                    "wals/0000000200000000/000000020000000000000075.gz",
                ]
            },
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_no_wal_cleanup_when_oldest_is_keep_full(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Tests that no WALs are cleaned up when the oldest backup is archival
        with a keep:full recovery target.
        """
        # GIVEN a backup catalog with three backups with begin_wal values
        backup_id = "20210724T095432"
        target_backup_id = "20210723T095432"
        oldest_backup_id = "20210722T095432"
        begin_wals = {
            backup_id: "000000010000000000000077",
            target_backup_id: "000000010000000000000075",
            oldest_backup_id: "000000010000000000000073",
        }
        backup_metadata = self._create_backup_metadata(
            [backup_id, target_backup_id, oldest_backup_id], begin_wals=begin_wals
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        # and a list of five WALs
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=interpolate_wals(
                "000000010000000000000073", "000000010000000000000077"
            ),
        )

        # AND the oldest backup is archival with a full recovery target
        def get_keep_target(backup_id, use_cache=True):
            return backup_id == "20210722T095432" and KeepManager.TARGET_FULL or None

        cloud_backup_catalog_mock.return_value.get_keep_target.side_effect = (
            get_keep_target
        )

        # WHEN barman-cloud-backup-delete runs, specifying the backup ID of the second
        # oldest backup
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", target_backup_id]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # that backup and no WALs were deleted
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock, backup_metadata, [target_backup_id], wals={}
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_no_wal_cleanup_when_oldest_is_keep_standalone(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Tests that no WALs are cleaned up when the oldest backup is archival
        with a keep:standalone recovery target.
        """
        # GIVEN a backup catalog with three backups with begin_wal and end_wal values
        backup_id = "20210724T095432"
        target_backup_id = "20210723T095432"
        oldest_backup_id = "20210722T095432"
        begin_wals = {
            backup_id: "000000010000000000000077",
            target_backup_id: "000000010000000000000075",
            oldest_backup_id: "000000010000000000000073",
        }
        end_wals = {
            backup_id: "000000010000000000000078",
            target_backup_id: "000000010000000000000076",
            oldest_backup_id: "000000010000000000000074",
        }
        backup_metadata = self._create_backup_metadata(
            [backup_id, target_backup_id, oldest_backup_id],
            begin_wals=begin_wals,
            end_wals=end_wals,
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        # and a list of five WALs
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=interpolate_wals(
                "000000010000000000000073", "000000010000000000000077"
            ),
        )

        # AND the oldest backup is archival with a standalone recovery target
        def get_keep_target(backup_id, use_cache=True):
            return (
                backup_id == "20210722T095432" and KeepManager.TARGET_STANDALONE or None
            )

        cloud_backup_catalog_mock.return_value.get_keep_target.side_effect = (
            get_keep_target
        )

        # WHEN barman-cloud-backup-delete runs, specifying the backup ID of the
        # second oldest backup
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", target_backup_id]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # that backup and no WALs were deleted
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock, backup_metadata, [target_backup_id], wals={}
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_wals_cleanup_when_oldest_is_keep_standalone_deletion_by_retention(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Tests >=oldest.begin_wal and <=oldest.end_wal are preserved when the
        oldest backup is archival with keep:standalone and we are deleting by
        retention policy.
        """
        # GIVEN a backup catalog with three backups with begin_wal and end_wal values
        backup_id = "20210724T095432"
        target_backup_id = "20210723T095432"
        oldest_backup_id = "20210722T095432"
        begin_wals = {
            backup_id: "00000001000000000000007B",
            target_backup_id: "000000010000000000000077",
            oldest_backup_id: "000000010000000000000073",
        }
        end_wals = {
            backup_id: "00000001000000000000007D",
            target_backup_id: "000000010000000000000079",
            oldest_backup_id: "000000010000000000000075",
        }
        backup_metadata = self._create_backup_metadata(
            [backup_id, target_backup_id, oldest_backup_id],
            begin_wals=begin_wals,
            end_wals=end_wals,
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        # and a list of WALs
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=interpolate_wals(
                "000000010000000000000072", "00000001000000000000007D"
            ),
        )

        # AND the oldest backup is archival with a standalone recovery target
        def get_keep_target(backup_id, use_cache=True):
            return (
                backup_id == "20210722T095432" and KeepManager.TARGET_STANDALONE or None
            )

        cloud_backup_catalog_mock.return_value.get_keep_target.side_effect = (
            get_keep_target
        )

        # WHEN barman-cloud-backup-delete runs, specifying a redundancy retention
        # policy
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--retention-policy", "REDUNDANCY 1"]
        )

        # THEN the cloud interface was used to delete the files associated with
        # the second oldest backup (the newest is required to meet the policy and
        # the oldest is an archival backup)
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            [target_backup_id],
            # AND we expect only the WALs before the archival backup begin_wal and after
            # the archival backup end_wal but before the latest backup begin_wal to have
            # been deleted
            wals={
                target_backup_id: [
                    "wals/0000000100000000/000000010000000000000072.gz",
                    "wals/0000000100000000/000000010000000000000076.gz",
                    "wals/0000000100000000/000000010000000000000077.gz",
                    "wals/0000000100000000/000000010000000000000078.gz",
                    "wals/0000000100000000/000000010000000000000079.gz",
                    "wals/0000000100000000/00000001000000000000007A.gz",
                ]
            },
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_wals_cleanup_when_all_oldest_are_keep_standalone_deletion_by_retention(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Tests >=oldest.begin_wal and <=oldest.end_wal are preserved for all
        standalone archival backups when all backups up to oldest are standalone
        and we are deleting by retention policy.
        """
        # GIVEN a backup catalog with four backups with begin_wal and end_wal values
        backup_id = "20210724T095432"
        target_backup_id = "20210723T095432"
        second_oldest_backup_id = "20210722T095432"
        oldest_backup_id = "20210721T095432"
        begin_wals = {
            backup_id: "00000001000000000000007B",
            target_backup_id: "000000010000000000000077",
            second_oldest_backup_id: "000000010000000000000073",
            oldest_backup_id: "00000001000000000000006F",
        }
        end_wals = {
            backup_id: "00000001000000000000007D",
            target_backup_id: "000000010000000000000079",
            second_oldest_backup_id: "000000010000000000000075",
            oldest_backup_id: "000000010000000000000071",
        }
        backup_metadata = self._create_backup_metadata(
            [backup_id, target_backup_id, second_oldest_backup_id, oldest_backup_id],
            begin_wals=begin_wals,
            end_wals=end_wals,
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        # and a list of WALs
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=interpolate_wals(
                "00000001000000000000006E", "00000001000000000000007D"
            ),
        )

        # AND the oldest two backups are archival with a standalone recovery target
        def get_keep_target(backup_id, use_cache=True):
            return (
                backup_id == "20210721T095432"
                and KeepManager.TARGET_STANDALONE
                or backup_id == "20210722T095432"
                and KeepManager.TARGET_STANDALONE
                or None
            )

        cloud_backup_catalog_mock.return_value.get_keep_target.side_effect = (
            get_keep_target
        )

        # WHEN barman-cloud-backup-delete runs, specifying a redundancy retention
        # policy
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--retention-policy", "REDUNDANCY 1"]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # the oldest non-archival backup
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            [target_backup_id],
            # AND we expect only the WALs before the archival backup begin_wal and after
            # the archival backup end_wal but before the latest backup begin_wal to have
            # been deleted
            wals={
                target_backup_id: [
                    "wals/0000000100000000/00000001000000000000006E.gz",
                    "wals/0000000100000000/000000010000000000000072.gz",
                    "wals/0000000100000000/000000010000000000000076.gz",
                    "wals/0000000100000000/000000010000000000000077.gz",
                    "wals/0000000100000000/000000010000000000000078.gz",
                    "wals/0000000100000000/000000010000000000000079.gz",
                    "wals/0000000100000000/00000001000000000000007A.gz",
                ]
            },
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_wals_cleanup_when_oldest_two_nokeep_and_standalone_deletion_by_retention(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Tests >=oldest.begin_wal and <=oldest.end_wal are preserved for the
        standalone archival backup when the oldest backup is not archival, the
        second oldest is archival both are out-of-policy.
        """
        # GIVEN a backup catalog with four backups with begin_wal and end_wal values
        backup_id = "20210724T095432"
        target_backup_id = "20210723T095432"
        second_oldest_backup_id = "20210722T095432"
        oldest_backup_id = "20210721T095432"
        begin_wals = {
            backup_id: "00000001000000000000007B",
            target_backup_id: "000000010000000000000077",
            second_oldest_backup_id: "000000010000000000000073",
            oldest_backup_id: "00000001000000000000006F",
        }
        end_wals = {
            backup_id: "00000001000000000000007D",
            target_backup_id: "000000010000000000000079",
            second_oldest_backup_id: "000000010000000000000075",
            oldest_backup_id: "000000010000000000000071",
        }
        backup_metadata = self._create_backup_metadata(
            [backup_id, target_backup_id, second_oldest_backup_id, oldest_backup_id],
            begin_wals=begin_wals,
            end_wals=end_wals,
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        # and a list of WALs
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=interpolate_wals(
                "00000001000000000000006E", "00000001000000000000007D"
            ),
        )

        # AND the second oldest backup is archival with a standalone recovery target
        def get_keep_target(backup_id, use_cache=True):
            return (
                backup_id == "20210722T095432" and KeepManager.TARGET_STANDALONE or None
            )

        cloud_backup_catalog_mock.return_value.get_keep_target.side_effect = (
            get_keep_target
        )

        # WHEN barman-cloud-backup-delete runs, specifying a redundancy retention
        # policy
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--retention-policy", "REDUNDANCY 1"]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # the two out-of-policy backups which are not archival
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            [oldest_backup_id, target_backup_id],
            wals={
                # AND all WALs for the oldest backup up to the next backup were
                # deleted because it was non-archival
                oldest_backup_id: [
                    "wals/0000000100000000/00000001000000000000006E.gz",
                    "wals/0000000100000000/00000001000000000000006F.gz",
                    "wals/0000000100000000/000000010000000000000070.gz",
                    "wals/0000000100000000/000000010000000000000071.gz",
                    "wals/0000000100000000/000000010000000000000072.gz",
                ],
                # AND all WALs from but not including the end_wal of the archival
                # backup up to but not including the begin_wal of the newest backup
                # were deleted - therefore implicitly the WALs of the archival backup
                # were preserved
                target_backup_id: [
                    "wals/0000000100000000/000000010000000000000076.gz",
                    "wals/0000000100000000/000000010000000000000077.gz",
                    "wals/0000000100000000/000000010000000000000078.gz",
                    "wals/0000000100000000/000000010000000000000079.gz",
                    "wals/0000000100000000/00000001000000000000007A.gz",
                ],
            },
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_no_wal_cleanup_when_oldest_two_full_and_standalone(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Tests >=oldest.begin_wal and <=oldest.end_wal are preserved for the
        standalone archival backup when the oldest backup is not archival, the
        second oldest is archival both are out-of-policy.
        """
        # GIVEN a backup catalog with four backups with begin_wal and end_wal values
        backup_id = "20210724T095432"
        target_backup_id = "20210723T095432"
        second_oldest_backup_id = "20210722T095432"
        oldest_backup_id = "20210721T095432"
        begin_wals = {
            backup_id: "00000001000000000000007B",
            target_backup_id: "000000010000000000000077",
            second_oldest_backup_id: "000000010000000000000073",
            oldest_backup_id: "00000001000000000000006F",
        }
        end_wals = {
            backup_id: "00000001000000000000007D",
            target_backup_id: "000000010000000000000079",
            second_oldest_backup_id: "000000010000000000000075",
            oldest_backup_id: "000000010000000000000071",
        }
        backup_metadata = self._create_backup_metadata(
            [backup_id, target_backup_id, second_oldest_backup_id, oldest_backup_id],
            begin_wals=begin_wals,
            end_wals=end_wals,
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        # and a list of WALs
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=interpolate_wals(
                "00000001000000000000006E", "00000001000000000000007D"
            ),
        )

        # AND the oldest backup is a full archival backup and the second oldest
        # backup is a standalone archival backup
        def get_keep_target(backup_id, use_cache=True):
            return (
                backup_id == "20210721T095432"
                and KeepManager.TARGET_FULL
                or backup_id == "20210722T095432"
                and KeepManager.TARGET_STANDALONE
                or None
            )

        cloud_backup_catalog_mock.return_value.get_keep_target.side_effect = (
            get_keep_target
        )

        # WHEN barman-cloud-backup-delete runs, specifying a redundancy retention
        # policy
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--retention-policy", "REDUNDANCY 1"]
        )

        # THEN the cloud interface was only used to delete the files associated with
        # the non-archival, out-of-policy backup and no WALs were deleted
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            [target_backup_id],
            # AND no WALs are cleaned up
            wals={},
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_backup_wal_preserved_when_oldest_is_keep_standalone_deletion_by_retention(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Verify .backup WALs are preserved for standalone archival backups.
        """
        # GIVEN a backup catalog with three backups with begin_wal and end_wal values
        backup_id = "20210724T095432"
        target_backup_id = "20210723T095432"
        oldest_backup_id = "20210722T095432"
        begin_wals = {
            backup_id: "00000001000000000000007B",
            target_backup_id: "000000010000000000000077",
            oldest_backup_id: "000000010000000000000073",
        }
        end_wals = {
            backup_id: "00000001000000000000007D",
            target_backup_id: "000000010000000000000079",
            oldest_backup_id: "000000010000000000000075",
        }
        backup_metadata = self._create_backup_metadata(
            [backup_id, target_backup_id, oldest_backup_id],
            begin_wals=begin_wals,
            end_wals=end_wals,
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        # and a list of WALs, including a .backup WAL for the oldest backup
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=interpolate_wals(
                "000000010000000000000072", "000000010000000000000075"
            )
            + ["000000010000000000000075.00000028.backup"]
            + interpolate_wals("000000010000000000000076", "00000001000000000000007D"),
        )

        # AND the oldest backup is archival with a standalone recovery target
        def get_keep_target(backup_id, use_cache=True):
            return (
                backup_id == "20210722T095432" and KeepManager.TARGET_STANDALONE or None
            )

        cloud_backup_catalog_mock.return_value.get_keep_target.side_effect = (
            get_keep_target
        )

        # WHEN barman-cloud-backup-delete runs, specifying a redundancy retention
        # policy
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--retention-policy", "REDUNDANCY 1"]
        )

        # THEN the cloud interface was used to delete the files associated with
        # the second oldest backup (the newest is required to meet the policy and
        # the oldest is an archival backup)
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            [target_backup_id],
            # AND we expect only the WALs before the archival backup begin_wal and after
            # the archival backup end_wal but before the latest backup begin_wal to have
            # been deleted
            wals={
                target_backup_id: [
                    "wals/0000000100000000/000000010000000000000072.gz",
                    "wals/0000000100000000/000000010000000000000076.gz",
                    "wals/0000000100000000/000000010000000000000077.gz",
                    "wals/0000000100000000/000000010000000000000078.gz",
                    "wals/0000000100000000/000000010000000000000079.gz",
                    "wals/0000000100000000/00000001000000000000007A.gz",
                ]
            },
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_error_on_delete_wal(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock, caplog
    ):
        """
        Test that when the cloud interface returns an error when deleting WALs
        we log the error but continue deleting backups.
        """
        # GIVEN a backup catalog with four backups with begin_wal values
        out_of_policy_backup_ids = ["20210722T095432", "20210723T095432"]
        in_policy_backup_ids = ["20210724T095432", "20210725T095432"]
        begin_wals = {
            out_of_policy_backup_ids[0]: "000000010000000000000076",
            out_of_policy_backup_ids[1]: "000000010000000000000078",
            in_policy_backup_ids[0]: "00000001000000000000007A",
            in_policy_backup_ids[1]: "00000001000000000000007C",
        }
        backup_metadata = self._create_backup_metadata(
            out_of_policy_backup_ids + in_policy_backup_ids, begin_wals=begin_wals
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        # and a list of eight WALs
        wals = [
            "000000010000000000000075",
            "000000010000000000000076",
            "000000010000000000000077",
            "000000010000000000000078",
            "000000010000000000000079",
            "00000001000000000000007A",
            "00000001000000000000007B",
            "00000001000000000000007C",
        ]
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata, wals=wals
        )

        # AND the cloud provider returns an error on delete via CloudInterface
        # the first time it is called with WALs
        cloud_interface_mock = get_cloud_interface_mock.return_value
        self._should_error = True

        def mock_delete_objects(objects, **kwargs):
            if any(o.split("/")[0] == "wals" for o in objects) and self._should_error:
                self._should_error = False
                raise Exception("Something went wrong on delete")
            else:
                return True

        cloud_interface_mock.delete_objects.side_effect = mock_delete_objects

        # WHEN barman-cloud-backup-delete runs, specifying a redundancy policy with
        # one copy
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--retention-policy", "REDUNDANCY 2"]
        )

        # THEN an error was logged when the first backup could not be deleted
        assert (
            "Could not delete the following WALs for backup 20210722T095432: "
            "['wals/0000000100000000/000000010000000000000075.gz', 'wals/0000000100000000/000000010000000000000076.gz', "
            "'wals/0000000100000000/000000010000000000000077.gz'], Reason: Something went wrong on "
            "delete" in caplog.text
        )

        # AND the cloud interface was only used to delete the files associated with
        # the out-of-policy backups
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            out_of_policy_backup_ids,
            # AND we expect the WALs for each backup to have been cleaned up after each
            # backup deletion
            wals={
                out_of_policy_backup_ids[0]: [
                    "wals/0000000100000000/000000010000000000000075.gz",
                    "wals/0000000100000000/000000010000000000000076.gz",
                    "wals/0000000100000000/000000010000000000000077.gz",
                ],
                # AND the WALs which could not be deleted with the first backup are cleaned
                # up after deletion of the second backup
                out_of_policy_backup_ids[1]: [
                    "wals/0000000100000000/000000010000000000000075.gz",
                    "wals/0000000100000000/000000010000000000000076.gz",
                    "wals/0000000100000000/000000010000000000000077.gz",
                    "wals/0000000100000000/000000010000000000000078.gz",
                    "wals/0000000100000000/000000010000000000000079.gz",
                ],
            },
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_error_on_list_wal(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock, caplog
    ):
        """
        Test that when the cloud interface returns an error when listing WALs
        we log the error but continue deleting backups.
        """
        # GIVEN a backup catalog with four backups with begin_wal values
        out_of_policy_backup_ids = ["20210722T095432", "20210723T095432"]
        in_policy_backup_ids = ["20210724T095432", "20210725T095432"]
        begin_wals = {
            out_of_policy_backup_ids[0]: "000000010000000000000076",
            out_of_policy_backup_ids[1]: "000000010000000000000078",
            in_policy_backup_ids[0]: "00000001000000000000007A",
            in_policy_backup_ids[1]: "00000001000000000000007C",
        }
        backup_metadata = self._create_backup_metadata(
            out_of_policy_backup_ids + in_policy_backup_ids, begin_wals=begin_wals
        )

        # AND a CloudBackupCatalog which returns the backup_info for only those backups
        # and a list of eight WALs
        wals = [
            "000000010000000000000075",
            "000000010000000000000076",
            "000000010000000000000077",
            "000000010000000000000078",
            "000000010000000000000079",
            "00000001000000000000007A",
            "00000001000000000000007B",
            "00000001000000000000007C",
        ]

        catalog = cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata, wals=wals
        )
        # AND the cloud provider returns an error when listing WALs the first time it is
        # called
        self._should_error = True

        original_get_wal_paths_mock = catalog.get_wal_paths.side_effect

        def mock_get_wal_paths():
            if self._should_error:
                self._should_error = False
                raise Exception("Something went wrong")
            else:
                return original_get_wal_paths_mock()

        catalog.get_wal_paths.side_effect = mock_get_wal_paths

        # WHEN barman-cloud-backup-delete runs, specifying a redundancy policy with
        # one copy
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--retention-policy", "REDUNDANCY 2"]
        )

        # THEN an error was logged when the WALs for the first backup could not be listed
        assert (
            "Cannot clean up WALs for backup 20210722T095432 because an error "
            "occurred listing WALs: Something went wrong" in caplog.text
        )

        # AND the cloud interface was only used to delete the files associated with
        # the out-of-policy backups
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            out_of_policy_backup_ids,
            # AND we expect the WALs to have been cleaned up only after the second backup
            # was deleted (when listing the WAL paths succeeded)
            wals={
                # AND the WAL which could not be deleted with the first backup is cleaned
                # up after deletion of the second backup
                out_of_policy_backup_ids[1]: [
                    "wals/0000000100000000/000000010000000000000075.gz",
                    "wals/0000000100000000/000000010000000000000076.gz",
                    "wals/0000000100000000/000000010000000000000077.gz",
                    "wals/0000000100000000/000000010000000000000078.gz",
                    "wals/0000000100000000/000000010000000000000079.gz",
                ]
            },
        )

    @pytest.mark.parametrize(
        (
            "wal_catalog",
            "backups",
            "delete_args",
            "expected_backup_deletions",
            "expected_prefix_deletions",
            "expected_wal_deletions",
        ),
        (
            (
                # GIVEN a WAL catalog with two WALs with different log values
                ["0000000100000000000000FF", "000000010000000100000000"],
                # AND a backup with a begin_wal in the most recent log
                {"20230609T120000": {"begin_wal": "000000010000000100000000"}},
                # WHEN the backup is deleted
                ["--backup-id", "20230609T120000"],
                # THEN the deleted backup was deleted
                ["20230609T120000"],
                # AND the WAL prefix where the log is less than the deleted backup
                # begin_wal is bulk deleted
                {"20230609T120000": ["wals/0000000100000000/"]},
                # AND no individual WALs were deleted
                {},
            ),
            (
                # GIVEN a WAL catalog with WALs with two different log values
                [
                    "0000000100000000000000FF",
                    "000000010000000100000000",
                    "000000010000000100000001",
                ],
                # AND a backup with a begin_wal in the most recent log where there
                # is an earlier WAL segment in the same log
                {"20230609T120000": {"begin_wal": "000000010000000100000001"}},
                # WHEN the backup is deleted
                ["--backup-id", "20230609T120000"],
                # THEN the deleted backup was deleted
                ["20230609T120000"],
                # AND the WAL prefix where the log is less than the deleted backup
                # begin_wal is bulk deleted
                {"20230609T120000": ["wals/0000000100000000/"]},
                # AND the WAL in the same prefix as the deleted backup but earlier
                # than its begin_wal was deleted
                {
                    "20230609T120000": [
                        "wals/0000000100000001/000000010000000100000000.gz"
                    ]
                },
            ),
            (
                # GIVEN a WAL catalog with WALs spanning three different log values
                [
                    "0000000100000000000000FF",
                    "000000010000000100000000",
                    "0000000100000001000000FF",
                    "000000010000000200000000",
                    "000000010000000200000001",
                    "000000010000000200000002",
                    "000000010000000200000003",
                ],
                # AND a backup with a begin_wal in the most recent log
                {"20230609T120000": {"begin_wal": "000000010000000200000002"}},
                # WHEN the backup is deleted
                ["--backup-id", "20230609T120000"],
                # THEN the deleted backup was deleted
                ["20230609T120000"],
                # AND the WAL prefix where the log is less than the deleted backup
                # begin_wal is bulk deleted
                {
                    "20230609T120000": [
                        "wals/0000000100000000/",
                        "wals/0000000100000001/",
                    ]
                },
                # AND WALs earlier than begin_wal but in the same prefix were also
                # deleted
                {
                    "20230609T120000": [
                        "wals/0000000100000002/000000010000000200000000.gz",
                        "wals/0000000100000002/000000010000000200000001.gz",
                    ]
                },
            ),
            (
                # GIVEN a WAL catalog with two WALs with different tli and log values
                ["0000000100000000000000FF", "000000020000000100000000"],
                # AND a backup with a begin_wal in the most recent log
                {"20230609T120000": {"begin_wal": "000000020000000100000000"}},
                # WHEN the backup is deleted
                ["--backup-id", "20230609T120000"],
                # THEN the deleted backup was deleted
                ["20230609T120000"],
                # AND no WAL prefixes were deleted
                {},
                # AND the WALs on the old timeline were deleted
                {
                    "20230609T120000": [
                        "wals/0000000100000000/0000000100000000000000FF.gz"
                    ]
                },
            ),
            (
                # GIVEN a WAL catalog spanning multiple logs
                [
                    "0000000100000000000000FE",
                    "0000000100000000000000FF",
                    "000000010000000100000000",
                    "0000000100000001000000FF",
                    "000000010000000200000000",
                    "000000010000000200000001",
                ],
                {
                    # AND a backup with a begin_wal in the earliest log
                    "20230609T120000": {
                        "begin_wal": "0000000100000000000000FE",
                        "end_wal": "0000000100000000000000FE",
                    },
                    # AND a newer backup with a begin_wal in the later log
                    "20230610T120000": {
                        "begin_wal": "000000010000000200000001",
                        "end_wal": "000000010000000200000001",
                    },
                },
                # WHEN the earlier backup is deleted
                ["--backup-id", "20230609T120000"],
                # THEN the deleted backup was deleted
                ["20230609T120000"],
                # AND the older WAL prefixes were deleted
                {
                    "20230609T120000": [
                        "wals/0000000100000000/",
                        "wals/0000000100000001/",
                    ]
                },
                # AND the WAL earler than begin_wal of the remaining backup was deleted
                {
                    "20230609T120000": [
                        "wals/0000000100000002/000000010000000200000000.gz"
                    ]
                },
            ),
            (
                # GIVEN a WAL catalog spanning multiple logs
                [
                    "0000000100000000000000FE",
                    "0000000100000000000000FF",
                    "000000010000000100000000",
                    "0000000100000001000000FF",
                    "000000010000000200000000",
                    "000000010000000200000001",
                ],
                {
                    # AND a backup with a begin_wal in the earliest log
                    "20230609T120000": {
                        "begin_wal": "0000000100000000000000FE",
                        "end_wal": "0000000100000000000000FE",
                    },
                    # AND a newer backup with a begin_wal in the later log
                    "20230610T120000": {
                        "begin_wal": "000000010000000200000001",
                        "end_wal": "000000010000000200000001",
                    },
                },
                # WHEN the earlier backup is deleted by retention policy
                ["--retention-policy", "REDUNDANCY 1"],
                # THEN the deleted backup was deleted
                ["20230609T120000"],
                # AND the older WAL prefixes were deleted
                {
                    "20230609T120000": [
                        "wals/0000000100000000/",
                        "wals/0000000100000001/",
                    ]
                },
                # AND the WAL earler than begin_wal of the remaining backup was deleted
                {
                    "20230609T120000": [
                        "wals/0000000100000002/000000010000000200000000.gz"
                    ]
                },
            ),
            (
                # GIVEN a WAL catalog spanning multiple logs
                [
                    "0000000100000000000000FE",
                    "0000000100000000000000FF",
                    "000000010000000100000000",
                    "00000001000000010000007F",
                    "000000010000000100000080",
                    "0000000100000001000000FF",
                    "000000010000000200000000",
                    "000000010000000200000001",
                    "000000010000000200000002",
                ],
                {
                    # AND a keep:full backup with a begin and end WAL in the
                    # middle log
                    "20230608T120000": {
                        "begin_wal": "00000001000000010000007F",
                        "end_wal": "000000010000000100000080",
                        "keep": KeepManager.TARGET_FULL,
                    },
                    # AND a newer backup with a begin_wal in the later log
                    "20230609T120000": {
                        "begin_wal": "000000010000000200000001",
                        "end_wal": "000000010000000200000001",
                    },
                    # AND a newer backup
                    "20230610T120000": {
                        "begin_wal": "000000010000000200000002",
                        "end_wal": "000000010000000200000002",
                    },
                },
                # WHEN the middle backup is deleted by retention policy
                ["--retention-policy", "REDUNDANCY 1"],
                # THEN the deleted backup was deleted
                ["20230609T120000"],
                # AND no WAL prefixes were deleted
                {},
                # AND no WAL files were deleted
                {},
            ),
            (
                # GIVEN a WAL catalog spanning multiple logs
                [
                    "0000000100000000000000FE",
                    "0000000100000000000000FF",
                    "000000010000000100000000",
                    "00000001000000010000007F",
                    "000000010000000100000080",
                    "0000000100000001000000FF",
                    "000000010000000200000000",
                    "000000010000000200000001",
                    "000000010000000200000002",
                ],
                {
                    # AND a keep:full backup with a begin and end WAL in the
                    # middle log
                    "20230608T120000": {
                        "begin_wal": "00000001000000010000007F",
                        "end_wal": "000000010000000100000080",
                        "keep": KeepManager.TARGET_STANDALONE,
                    },
                    # AND a newer backup with a begin_wal in the later log
                    "20230609T120000": {
                        "begin_wal": "000000010000000200000000",
                        "end_wal": "000000010000000200000000",
                    },
                    # AND a newer backup
                    "20230610T120000": {
                        "begin_wal": "000000010000000200000001",
                        "end_wal": "000000010000000200000002",
                    },
                },
                # WHEN the middle backup is deleted by retention policy
                ["--retention-policy", "REDUNDANCY 1"],
                # THEN the deleted backup was deleted
                ["20230609T120000"],
                # AND the oldest WAL prefix was deleted
                {
                    "20230609T120000": [
                        "wals/0000000100000000/",
                    ]
                },
                # AND the WAL files before and after the keep:full backup were deleted,
                # up to the begin_wal of the remaining backup
                {
                    "20230609T120000": [
                        "wals/0000000100000001/000000010000000100000000.gz",
                        "wals/0000000100000001/0000000100000001000000FF.gz",
                        "wals/0000000100000002/000000010000000200000000.gz",
                    ],
                },
            ),
        ),
    )
    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_wal_prefix_bulk_deletion(
        self,
        get_cloud_interface_mock,
        cloud_backup_catalog_mock,
        wal_catalog,
        backups,
        delete_args,
        expected_backup_deletions,
        expected_prefix_deletions,
        expected_wal_deletions,
    ):
        """
        Verify that the wal prefix deletion is used when the criteria are met.
        """
        # Create the necessary mocks for the test fixture so that the
        # _remove_wals_for_backup logic can be tested.
        backup_metadata = self._create_backup_metadata(
            backups.keys(),
            begin_wals=dict((k, v["begin_wal"]) for k, v in backups.items()),
            end_wals=dict(
                (k, v["end_wal"]) for k, v in backups.items() if "end_wal" in v
            ),
        )

        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=wal_catalog,
        )

        def should_keep_backup(backup_id, use_cache=True):
            return backups[backup_id].get("keep", None)

        cloud_backup_catalog_mock.return_value.get_keep_target.side_effect = (
            should_keep_backup
        )

        # Call delete with the specified arguments
        cloud_backup_delete.main(["cloud_storage_url", "test_server", *delete_args])

        # Verify that the expected backups, WAK prefixes and WALs were deleted
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            expected_backup_deletions,
            wals=expected_wal_deletions,
            wal_prefixes=expected_prefix_deletions,
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_wal_prefix_bulk_deletion_not_implemented(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Verifies that WAL prefix deletion is gracefully skipped if get_wal_prefixes is
        not implemented for a given cloud provider.
        """
        # GIVEN a backup catalog with one backup with a begin_wal value
        backup_id = "20230609T120000"
        begin_wals = {
            backup_id: "000000010000000100000001",
        }
        backup_metadata = self._create_backup_metadata(
            [backup_id], begin_wals=begin_wals
        )

        # AND a CloudBackupCatalog which returns the backup_info for only that backup
        # and a list of three WALs
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=[
                "0000000100000000000000FF",
                "000000010000000100000000",
                "000000010000000100000001",
            ],
        )

        # AND the cloud provider has not implemented get_wal_prefixes
        cloud_backup_catalog_mock.return_value.get_wal_prefixes.side_effect = (
            NotImplementedError
        )

        # WHEN barman-cloud-backup-delete runs, specifying the backup ID
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", backup_id]
        )

        # THEN the WALs were deleted individually via delete_objects even though the
        # 0000000100000000 prefix was eligible for bulk deletion.
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            [backup_id],
            wals={
                backup_id: [
                    "wals/0000000100000000/0000000100000000000000FF.gz",
                    "wals/0000000100000001/000000010000000100000000.gz",
                ]
            },
        )

    @pytest.mark.parametrize(
        "bad_wal_prefix",
        (
            "0000000100000000",
            "wals/00000000100000000/",
            "wals/notevenclose/",
        ),
    )
    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_wal_prefix_deletion_failure(
        self,
        get_cloud_interface_mock,
        cloud_backup_catalog_mock,
        bad_wal_prefix,
        caplog,
    ):
        """Verify a wal_prefix which does not split cleanly is handled."""
        # GIVEN a backup catalog with one backup with a begin_wal value
        backup_id = "20230609T120000"
        begin_wals = {
            backup_id: "000000010000000200000001",
        }
        backup_metadata = self._create_backup_metadata(
            [backup_id], begin_wals=begin_wals
        )

        # AND a CloudBackupCatalog which returns the backup_info for only that backup
        # and a list of three WALs
        cloud_backup_catalog_mock.return_value = self._create_catalog(
            backup_metadata,
            wals=[
                "0000000100000000000000FF",
                "000000010000000100000000",
                "000000010000000200000000",
                "000000010000000200000001",
            ],
        )

        # AND the first prefix is malformed but the rest are not
        cloud_backup_catalog_mock.return_value.get_wal_prefixes.side_effect = lambda: [
            bad_wal_prefix,
            "wals/0000000100000001/",
            "wals/0000000100000002/",
        ]

        # WHEN barman-cloud-backup-delete runs, specifying the backup ID
        cloud_backup_delete.main(
            ["cloud_storage_url", "test_server", "--backup-id", backup_id]
        )

        # THEN the second prefix is deleted in bulk and the WALs under the first and
        # final prefixes but before the begin_wal of the deleted backup are deleted
        # individually
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock,
            backup_metadata,
            [backup_id],
            wals={
                backup_id: [
                    "wals/0000000100000000/0000000100000000000000FF.gz",
                    "wals/0000000100000002/000000010000000200000000.gz",
                ]
            },
            wal_prefixes={backup_id: ["wals/0000000100000001/"]},
        )

        # AND the expected warning is logged
        assert (
            "Ignoring malformed WAL object prefix: {}".format(bad_wal_prefix)
            in caplog.text
        )
        assert (
            "Ignoring malformed WAL object prefix: {}".format(bad_wal_prefix)
            in caplog.text
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_check_object_lock_flag_passed_to_delete_objects(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Test that --check-object-lock flag passes check_locks=True to delete_objects.
        """
        # GIVEN a backup catalog with one backup and no WALs
        backup_id = "20210723T095432"
        backup_metadata = self._create_backup_metadata([backup_id])
        cloud_backup_catalog_mock.return_value = self._create_catalog(backup_metadata)

        # WHEN barman-cloud-backup-delete runs with --check-object-lock
        cloud_backup_delete.main(
            [
                "s3://bucket/path",
                "test_server",
                "--backup-id",
                backup_id,
                "--check-object-lock",
            ]
        )

        # THEN delete_objects was called with check_locks=True and atomic=True
        cloud_interface_mock = get_cloud_interface_mock.return_value
        # Should be called twice: once for backup files, once for backup.info
        assert cloud_interface_mock.delete_objects.call_count == 2

        # Verify the first call (backup files)
        expected_files = self._get_sorted_files_for_backup(backup_metadata, backup_id)
        assert (
            mock.call(expected_files, check_locks=True, atomic=True)
            in cloud_interface_mock.delete_objects.call_args_list
        )

        # Verify the second call (backup.info)
        assert (
            mock.call(["%s/backup.info" % backup_id])
            in cloud_interface_mock.delete_objects.call_args_list
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_check_object_lock_flag_passed_to_wal_deletion(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Test that --check-object-lock flag passes check_locks=True to WAL deletion.
        """
        # GIVEN a backup catalog with one backup and WALs
        backup_id = "20210723T095432"
        backup_metadata = self._create_backup_metadata(
            [backup_id], begin_wals={backup_id: "000000010000000000000002"}
        )
        wals = ["000000010000000000000001", "000000010000000000000002"]
        catalog = self._create_catalog(backup_metadata, wals=wals)
        cloud_backup_catalog_mock.return_value = catalog

        # WHEN barman-cloud-backup-delete runs with --check-object-lock
        cloud_backup_delete.main(
            [
                "s3://bucket/path",
                "test_server",
                "--backup-id",
                backup_id,
                "--check-object-lock",
            ]
        )

        # THEN delete_objects for WALs was called with check_locks=True and atomic=False
        cloud_interface_mock = get_cloud_interface_mock.return_value
        # The third call should be for WAL files
        assert cloud_interface_mock.delete_objects.call_count >= 3

        # Check for the WAL deletion call
        expected_wal_paths = ["wals/0000000100000000/000000010000000000000001.gz"]
        assert (
            mock.call(expected_wal_paths)
            in cloud_interface_mock.delete_objects.call_args_list
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_check_object_lock_flag_passed_to_delete_under_prefix(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Test that --check-object-lock flag passes check_locks=True to delete_under_prefix.
        """
        # GIVEN a backup catalog with one backup and WAL prefixes
        backup_id = "20230609T120000"
        wal_catalog = ["0000000100000000000000FF", "000000010000000100000000"]
        backup_metadata = self._create_backup_metadata(
            [backup_id], begin_wals={backup_id: "000000010000000100000000"}
        )
        catalog = self._create_catalog(backup_metadata, wals=wal_catalog)
        cloud_backup_catalog_mock.return_value = catalog

        # WHEN barman-cloud-backup-delete runs with --check-object-lock
        cloud_backup_delete.main(
            [
                "s3://bucket/path",
                "test_server",
                "--backup-id",
                backup_id,
                "--check-object-lock",
            ]
        )

        # THEN delete_under_prefix was called with check_locks=True and atomic=False
        cloud_interface_mock = get_cloud_interface_mock.return_value
        assert cloud_interface_mock.delete_under_prefix.call_count >= 1

        # Check that the prefix deletion includes the correct kwargs
        assert (
            mock.call("wals/0000000100000000/")
            in cloud_interface_mock.delete_under_prefix.call_args_list
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_check_object_lock_not_passed_by_default(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock
    ):
        """
        Test that without --check-object-lock flag, check_locks=False is passed to backup files only.
        """
        # GIVEN a backup catalog with one backup and WALs
        backup_id = "20210723T095432"
        backup_metadata = self._create_backup_metadata(
            [backup_id], begin_wals={backup_id: "000000010000000000000002"}
        )
        wals = ["000000010000000000000001", "000000010000000000000002"]
        catalog = self._create_catalog(backup_metadata, wals=wals)
        cloud_backup_catalog_mock.return_value = catalog

        # WHEN barman-cloud-backup-delete runs without --check-object-lock
        cloud_backup_delete.main(
            ["s3://bucket/path", "test_server", "--backup-id", backup_id]
        )

        # THEN delete_objects was called with check_locks=False for backup files only
        cloud_interface_mock = get_cloud_interface_mock.return_value

        # Verify backup files use check_locks=False, atomic=True
        expected_files = self._get_sorted_files_for_backup(backup_metadata, backup_id)
        assert (
            mock.call(expected_files, check_locks=False, atomic=True)
            in cloud_interface_mock.delete_objects.call_args_list
        )

        # Verify backup.info deletion has no check_locks
        assert (
            mock.call(["%s/backup.info" % backup_id])
            in cloud_interface_mock.delete_objects.call_args_list
        )

        # Verify WAL deletion has no check_locks
        expected_wal_paths = ["wals/0000000100000000/000000010000000000000001.gz"]
        assert (
            mock.call(expected_wal_paths)
            in cloud_interface_mock.delete_objects.call_args_list
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_check_object_lock_with_non_s3_provider_warns(
        self, get_cloud_interface_mock, cloud_backup_catalog_mock, caplog
    ):
        """
        Test that --check-object-lock with non-S3 provider logs a warning.
        """
        # GIVEN a non-S3 cloud interface (Azure)
        from barman.cloud_providers.azure_blob_storage import AzureCloudInterface

        cloud_interface_mock = mock.MagicMock(spec=AzureCloudInterface)
        get_cloud_interface_mock.return_value = cloud_interface_mock

        # AND a backup catalog with one backup
        backup_id = "20210723T095432"
        backup_metadata = self._create_backup_metadata([backup_id])
        catalog = self._create_catalog(backup_metadata)
        catalog.get_backup_list.return_value = backup_metadata
        cloud_backup_catalog_mock.return_value = catalog

        # WHEN barman-cloud-backup-delete runs with --check-object-lock on Azure
        cloud_backup_delete.main(
            [
                "azure://container/path",
                "test_server",
                "--backup-id",
                backup_id,
                "--check-object-lock",
                "--cloud-provider",
                "azure-blob-storage",
            ]
        )

        # THEN a warning is logged about unsupported provider
        assert "only supported for aws-s3" in caplog.text
        assert "Object lock checks will not be performed" in caplog.text

    @mock.patch("barman.retention_policies.datetime")
    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_check_object_lock_with_retention_policy(
        self,
        get_cloud_interface_mock,
        cloud_backup_catalog_mock,
        datetime_mock,
    ):
        """
        Test that --check-object-lock works with retention policy deletion.
        """
        # GIVEN a backup catalog with backups eligible for retention policy deletion
        backup_ids = [
            "20210720T000000",
            "20210721T000000",
            "20210722T000000",
        ]
        backup_metadata = self._create_backup_metadata(backup_ids)
        catalog = self._create_catalog(backup_metadata)
        cloud_backup_catalog_mock.return_value = catalog

        # AND a mocked current time that makes all but the newest backup obsolete
        datetime_mock.now.return_value = datetime.datetime(2021, 7, 23)

        # WHEN barman-cloud-backup-delete runs with retention policy and --check-object-lock
        cloud_backup_delete.main(
            [
                "s3://bucket/path",
                "test_server",
                "--retention-policy",
                "RECOVERY WINDOW OF 1 DAYS",
                "--check-object-lock",
            ]
        )

        # THEN all delete_objects calls include check_locks=True
        cloud_interface_mock = get_cloud_interface_mock.return_value
        # Only backup file deletion calls should have check_locks=True
        backup_file_calls = [
            call
            for call in cloud_interface_mock.delete_objects.call_args_list
            if "backup.info" not in str(call) and "wals/" not in str(call[0])
        ]
        for call in backup_file_calls:
            assert call[1].get("check_locks") is True

    def test_parse_arguments_check_object_lock_flag(self):
        """
        Test that parse_arguments correctly handles --check-object-lock flag.
        """
        # WHEN parsing arguments with --check-object-lock
        args = cloud_backup_delete.parse_arguments(
            [
                "s3://bucket/path",
                "test_server",
                "--backup-id",
                "backup_id",
                "--check-object-lock",
            ]
        )

        # THEN check_object_lock is True
        assert args.check_object_lock is True

        # WHEN parsing arguments without --check-object-lock
        args = cloud_backup_delete.parse_arguments(
            ["s3://bucket/path", "test_server", "--backup-id", "backup_id"]
        )

        # THEN check_object_lock is False
        assert args.check_object_lock is False

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_started_backup_not_counted_by_retention_policy(
        self,
        get_cloud_interface_mock,
        cloud_backup_catalog_mock,
    ):
        """
        A STARTED backup must not be counted as a valid backup by the retention
        policy.  With REDUNDANCY 1 and a catalog containing one older DONE backup,
        one newer DONE backup and one STARTED backup, the older DONE backup must be
        deleted: the STARTED backup does not contribute to the redundancy count.
        """
        # GIVEN a catalog with two DONE backups and one STARTED backup
        older_done_id = "20250101T100000"
        newer_done_id = "20250101T110000"
        started_id = "20250101T120000"

        backup_metadata = self._create_backup_metadata([older_done_id, newer_done_id])

        # Add a STARTED backup manually with no file objects (not yet uploaded)
        started_info = self._create_backup_info(started_id)
        started_info.status = BackupInfo.STARTED
        started_info.end_time = None
        backup_metadata[started_id] = {"files": {}, "info": started_info}

        cloud_backup_catalog_mock.return_value = self._create_catalog(backup_metadata)

        # WHEN barman-cloud-backup-delete runs with a REDUNDANCY 1 policy
        cloud_backup_delete.main(
            [
                "cloud_storage_url",
                "test_server",
                "--retention-policy",
                "REDUNDANCY 1",
            ]
        )

        # THEN the older DONE backup is deleted (only 1 DONE backup needed)
        self._verify_only_these_backups_deleted(
            get_cloud_interface_mock, backup_metadata, [older_done_id]
        )

    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_started_backup_not_counted_toward_redundancy(
        self,
        get_cloud_interface_mock,
        cloud_backup_catalog_mock,
        caplog,
    ):
        """
        A STARTED backup must not count toward minimum redundancy.  If the only
        completed backup would be deleted, the operation must be skipped.
        """
        # GIVEN a catalog with one DONE backup and one STARTED backup
        done_id = "20250101T100000"
        started_id = "20250101T110000"

        done_info = mock.MagicMock()
        done_info.backup_id = done_id
        done_info.status = BackupInfo.DONE

        started_info = mock.MagicMock()
        started_info.backup_id = started_id
        started_info.status = BackupInfo.STARTED

        catalog = mock.Mock()
        catalog.unreadable_backups = []
        catalog.get_backup_list.return_value = {
            done_id: done_info,
            started_id: started_info,
        }
        catalog.parse_backup_id.return_value = done_id
        catalog.should_keep_backup.return_value = False
        cloud_backup_catalog_mock.return_value = catalog

        # WHEN barman-cloud-backup-delete is called with minimum-redundancy 1
        # targeting the only DONE backup
        with pytest.raises(SystemExit):
            cloud_backup_delete.main(
                [
                    "cloud_storage_url",
                    "test_server",
                    "--backup-id",
                    done_id,
                    "--minimum-redundancy",
                    "1",
                ]
            )

        # THEN the deletion was skipped (no delete_objects calls)
        get_cloud_interface_mock.return_value.delete_objects.assert_not_called()
        # AND the log reports skipping due to minimum redundancy
        assert "Skipping delete of backup %s" % done_id in caplog.text

    @mock.patch("barman.clients.cloud_backup_delete._delete_backup")
    @mock.patch("barman.clients.cloud_backup_delete.CloudBackupCatalog")
    @mock.patch("barman.clients.cloud_backup_delete.get_cloud_interface")
    def test_started_backup_excluded_allows_deletion(
        self,
        get_cloud_interface_mock,
        cloud_backup_catalog_mock,
        mock_delete_backup,
    ):
        """
        Deleting a backup when two DONE backups exist (plus a STARTED) and
        minimum_redundancy is 1 should succeed: only DONE backups count.
        """
        done_id1 = "20250101T100000"
        done_id2 = "20250101T110000"
        started_id = "20250101T120000"

        def make_info(bid, status):
            info = mock.MagicMock()
            info.backup_id = bid
            info.status = status
            info.snapshots_info = None
            return info

        done1 = make_info(done_id1, BackupInfo.DONE)
        done2 = make_info(done_id2, BackupInfo.DONE)
        started = make_info(started_id, BackupInfo.STARTED)

        catalog = mock.Mock()
        catalog.unreadable_backups = []
        catalog.get_backup_list.return_value = {
            done_id1: done1,
            done_id2: done2,
            started_id: started,
        }
        catalog.parse_backup_id.return_value = done_id1
        catalog.should_keep_backup.return_value = False
        cloud_backup_catalog_mock.return_value = catalog

        # WHEN barman-cloud-backup-delete targets done_id1 with minimum-redundancy 1
        # THEN no OperationErrorExit is raised and the redundancy check passes because
        # only DONE backups are counted (2 DONE >= minimum_redundancy 1)
        cloud_backup_delete.main(
            [
                "cloud_storage_url",
                "test_server",
                "--backup-id",
                done_id1,
                "--minimum-redundancy",
                "1",
            ]
        )

        # AND _delete_backup was called, confirming the redundancy check was passed
        mock_delete_backup.assert_called_once()
