# -*- coding: utf-8 -*-
# © Copyright EnterpriseDB UK Limited 2013-2026
#
# This file is part of Barman.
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
import hashlib
import json
import os
import re
import tarfile
import time
from collections import namedtuple
from io import BytesIO

import dateutil.tz
import mock
import pytest
from mock import MagicMock, Mock, PropertyMock, patch
from psycopg2.tz import FixedOffsetTimezone
from testing_helpers import (
    build_config_from_dicts,
    build_real_server,
    build_test_backup_info,
)

from barman import output, xlog
from barman.config import BackupOptions
from barman.exceptions import (
    CommandFailedException,
    LockFileBusy,
    LockFileException,
    LockFilePermissionDenied,
    PostgresDuplicateReplicationSlot,
    PostgresInvalidReplicationSlot,
    PostgresReplicationSlotsFull,
    PostgresSuperuserRequired,
    PostgresUnsupportedFeature,
    WalRangeCheckError,
)
from barman.infofile import BackupInfo, WalFileInfo
from barman.lockfile import (
    ServerBackupLock,
    ServerCronLock,
    ServerWalArchiveLock,
    ServerWalReceiveLock,
)
from barman.postgres import PostgreSQLConnection, StandbyPostgreSQLConnection
from barman.process import ProcessInfo
from barman.server import CheckOutputStrategy, CheckStrategy, Server
from barman.wal_archiver import CloudWalStorageStrategy, LocalWalStorageStrategy


class ExceptionTest(Exception):
    """
    Exception for test purposes
    """

    pass


def create_fake_info_file(name, size, time, compression=None):
    info = WalFileInfo()
    info.name = name
    info.size = size
    info.time = time
    info.compression = compression
    return info


def get_wal_lines_from_wal_list(wal_list):
    """
    converts each wal_info to an xlogdb line and concats into one string
    """
    walstring = ""
    for wal_info in wal_list:
        walstring += wal_info.to_xlogdb_line()
    return walstring


def get_wal_names_from_indices_selection(wal_info_files, indices):
    # Prepare expected list
    expected_wals = []
    for index in indices:
        expected_wals.append(wal_info_files[index].name)
    return expected_wals


def get_BytesIO_with_hash(hash_algorithm=None):
    class HashableBytesIO(BytesIO):
        def __init__(self, hash_algorithm=hash_algorithm, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.hash_algorithm = hash_algorithm

    return HashableBytesIO()


# noinspection PyMethodMayBeStatic
class TestServer(object):
    def test_init(self):
        """
        Basic initialization test with minimal parameters
        """
        server = Server(
            build_config_from_dicts(global_conf={"archiver": "on"}).get_server("main")
        )
        assert not server.config.disabled

    def test_rerun_init(self):
        """
        Check initializing with the same config again
        """
        cfg = build_config_from_dicts(global_conf={"archiver": "on"}).get_server("main")
        cfg.minimum_redundancy = "2"
        cfg.retention_policy = "RECOVERY WINDOW OF 4 WEEKS"

        Server(cfg)
        assert cfg.minimum_redundancy == 2
        assert cfg.retention_policy
        assert cfg.retention_policy.mode == "window"
        assert cfg.retention_policy.value == 4
        assert cfg.retention_policy.unit == "w"

        Server(cfg)
        assert cfg.minimum_redundancy == 2
        assert cfg.retention_policy
        assert cfg.retention_policy.mode == "window"
        assert cfg.retention_policy.value == 4
        assert cfg.retention_policy.unit == "w"

    def test_bad_init(self):
        """
        Check the server is buildable with an empty configuration
        """
        server = Server(
            build_config_from_dicts(
                main_conf={
                    "conninfo": "",
                    "ssh_command": "",
                }
            ).get_server("main")
        )
        assert server.config.disabled
        # ARCHIVER_OFF_BACKCOMPATIBILITY - START OF CODE
        # # Check that either archiver or streaming_archiver are set
        # server = Server(build_config_from_dicts(
        #     main_conf={
        #         'archiver': 'off',
        #         'streaming_archiver': 'off'
        #     }
        # ).get_server('main'))
        # assert server.config.disabled
        # assert "No archiver enabled for server 'main'. " \
        #        "Please turn on 'archiver', 'streaming_archiver' or " \
        #        "both" in server.config.msg_list
        # ARCHIVER_OFF_BACKCOMPATIBILITY - START OF CODE
        server = Server(
            build_config_from_dicts(
                main_conf={
                    "archiver": "off",
                    "streaming_archiver": "on",
                    "slot_name": "",
                }
            ).get_server("main")
        )
        assert server.config.disabled
        assert (
            "Streaming-only archiver requires 'streaming_conninfo' and "
            "'slot_name' options to be properly configured" in server.config.msg_list
        )

    def test_primary_init(self):
        """Verify standby properties do not exist when no primary_conninfo is set"""
        # GIVEN a server with a default config
        cfg = build_config_from_dicts().get_server("main")
        # WHEN the server is instantiated
        server = Server(cfg)
        # THEN the postgres connection has no primary connection
        assert not hasattr(server.postgres, "primary")

    def test_standby_init(self):
        """Verify standby properties exist when the server is in recovery"""
        # GIVEN a server with primary_conninfo set
        cfg = build_config_from_dicts(
            main_conf={"primary_conninfo": "db=primary"},
        ).get_server("main")

        # When the server is not in recovery, uses a standard connection and primary does no exist
        with patch(
            "barman.server.PostgreSQLConnection.is_in_recovery"
        ) as is_in_recovery:
            is_in_recovery.__get__ = Mock(return_value=False)
            server = Server(cfg)
            assert isinstance(server.postgres, PostgreSQLConnection)
            assert hasattr(server.postgres, "primary") is False

        # When the server is in recovery, uses a standby connection and the primary attribute exists
        with patch(
            "barman.server.PostgreSQLConnection.is_in_recovery"
        ) as is_in_recovery:
            is_in_recovery.__get__ = Mock(return_value=True)
            server = Server(cfg)
            assert isinstance(server.postgres, StandbyPostgreSQLConnection)
            assert server.postgres.primary is not None

    @pytest.mark.parametrize("use_wal_cloud_storage", [True, False])
    @patch("barman.server.Server.use_wal_cloud_storage", new_callable=PropertyMock)
    def test_init_wal_storages(self, mock_use_wal_storage, use_wal_cloud_storage):
        """
        Verify that the ``wal_storage`` attribute is set correctly based on
        ``use_wal_cloud_storage`` property.
        """
        mock_use_wal_storage.return_value = use_wal_cloud_storage
        server = build_real_server()
        if use_wal_cloud_storage:
            assert isinstance(server.wal_storage, CloudWalStorageStrategy)
        else:
            assert isinstance(server.wal_storage, LocalWalStorageStrategy)

    def test_check_config_missing(self, tmpdir):
        """
        Verify the check method can be called on an empty configuration
        """
        server = Server(
            build_config_from_dicts(
                global_conf={
                    # Required by server.check_archive method
                    "barman_lock_directory": tmpdir.mkdir("lock").strpath
                },
                main_conf={
                    "conninfo": "",
                    "ssh_command": "",
                    # Required by server.check_archive method
                    "wals_directory": tmpdir.mkdir("wals").strpath,
                },
            ).get_server("main")
        )
        check_strategy = CheckOutputStrategy()
        server.check(check_strategy)
        assert check_strategy.has_error

    @patch("barman.server.os.makedirs", wraps=os.makedirs)
    def test_make_directories(self, mock_makedirs, tmpdir):
        # GIVEN a server with wals_directory, basebackups_directory, and
        # incoming_wals_directory config options, plus a real backup_directory
        # so that meta_directory resolves to a concrete path
        server = build_real_server()
        wals_dir = tmpdir.mkdir("wals").strpath  # existing dir
        incoming_dir = tmpdir.join("incoming").strpath  # non-existing dir
        basebackups_dir = "s3://mybucket/basebackups"  # URL, should be ignored
        backup_dir = tmpdir.strpath
        server.config = mock.MagicMock(
            KEYS=["wals_directory", "basebackups_directory", "incoming_wals_directory"],
            wals_directory=wals_dir,
            incoming_wals_directory=incoming_dir,
            basebackups_directory=basebackups_dir,
            backup_directory=backup_dir,
        )
        # Reset the mock to ignore any makedirs calls made during server initialization
        mock_makedirs.reset_mock()
        # WHEN _make_directories is called
        server._make_directories()
        # THEN the non-existing config dir and the meta directory are created;
        # the existing dir and the URL are skipped
        meta_dir = os.path.join(backup_dir, "meta")
        assert os.path.exists(incoming_dir)
        assert os.path.exists(meta_dir)
        mock_makedirs.assert_any_call(incoming_dir, exist_ok=True)
        mock_makedirs.assert_any_call(meta_dir, exist_ok=True)
        assert mock_makedirs.call_count == 2

    @patch("barman.server.os")
    def test_xlogdb_with_exception(self, os_mock, tmpdir):
        """
        Testing the execution of xlog-db operations with an Exception

        :param os_mock: mock for os module
        :param tmpdir: temporary directory unique to the test invocation
        """
        # unpatch os.path
        os_mock.path = os.path
        # Setup temp dir and server
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={"wals_directory": tmpdir.mkdir("wals").strpath},
        )
        # Test the execution of the fsync on xlogdb file forcing an exception
        with pytest.raises(ExceptionTest):
            with server.xlogdb("w") as fxlogdb:
                fxlogdb.write("00000000000000000000")
                raise ExceptionTest()
        # Check call on fsync method. If the call have been issued,
        # the "exit" section of the contextmanager have been executed
        assert os_mock.fsync.called

    @patch("barman.server.os")
    @patch("barman.server.ServerXLOGDBLock")
    def test_xlogdb(self, lock_file_mock, os_mock, tmpdir):
        """
        Testing the normal execution of xlog-db operations.

        :param lock_file_mock: mock for LockFile object
        :param os_mock: mock for os module
        :param tmpdir: temporary directory unique to the test invocation
        """
        # unpatch os.path
        os_mock.path = os.path
        # Setup temp dir and server
        wal_dir = tmpdir.mkdir("wals")
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={"wals_directory": wal_dir.strpath},
        )
        # create xlog.db file
        wal_dir.join(server.xlogdb_file_name).open(mode="a")
        # Test the execution of the fsync on xlogdb file
        with server.xlogdb("w") as fxlogdb:
            fxlogdb.write("00000000000000000000")
        # Check for calls on fsync method. If the call have been issued
        # the "exit" method of the contextmanager have been executed
        assert os_mock.fsync.called
        # Check for enter and exit calls on mocked LockFile
        lock_file_mock.return_value.__enter__.assert_called_once_with()
        lock_file_mock.return_value.__exit__.assert_called_once_with(None, None, None)

        os_mock.fsync.reset_mock()
        with server.xlogdb():
            # nothing to do here.
            pass
        # Check for calls on fsync method.
        # If the file is readonly exit method of the context manager must
        # skip calls on fsync method
        assert not os_mock.fsync.called

    @patch("barman.server.os")
    @patch("barman.server.ServerXLOGDBLock")
    def test_xlogdb_is_rebuilt_if_not_present(self, lock_file_mock, os_mock, tmpdir):
        """
        Test that xlogdb file is rebuilt if it does not exist yet when accessed
        """
        # unpatch os.path
        os_mock.path = os.path
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={"wals_directory": tmpdir.mkdir("wals")},
        )
        server.rebuild_xlogdb = Mock(wraps=server.rebuild_xlogdb)
        with server.xlogdb("r"):
            pass
        server.rebuild_xlogdb.assert_called_once_with(silent=True)

    def test_rebuild_xlogdb(self, tmpdir):
        """Test rebuilding the xlogdb guessing it from the wals directory structure"""
        # set up the wal and xlogdb temp directories
        xlogdb_dir = tmpdir.mkdir("xlogdb_directory")
        wals_dir = tmpdir.mkdir("wals")
        # set up a server
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "xlogdb_directory": xlogdb_dir.strpath,
                "wals_directory": wals_dir.strpath,
            },
        )
        # create some WAL files in the wals directory
        w1 = wals_dir.join("0000000100000000").join("000000010000000000000001").ensure()
        w2 = wals_dir.join("0000000100000000").join("000000010000000000000002").ensure()
        w3 = wals_dir.join("0000000100000000").join("000000010000000000000003").ensure()
        w4 = (
            wals_dir.join("0000000100000000")
            .join("000000010000000000000004.00000001.backup")
            .ensure()
        )
        w5 = wals_dir.join("0000000100000000").join("000000010000000000000005").ensure()
        w6 = wals_dir.join("00000001.history").ensure()
        w7 = wals_dir.join("0000000200000000").join("000000010000000000000001").ensure()
        # the history file is the first to be read so the list ordering reflects it
        wals_created = [w6, w1, w2, w3, w4, w5, w7]
        # rebuild the xlogdb based on the wals present in the wals directory
        server.rebuild_xlogdb()
        # assert that every wal has been registered in the xlogdb file
        with open(server.xlogdb_file_path, mode="r") as xlogdb_file:
            for wal in wals_created:
                # {walname} + tab + {size} + tab + {timecreated} + tab + {compression}
                expected_line = rf"^{wal.basename}\t0\t[0-9]+\.[0-9]+\tNone\tNone$"
                assert re.match(expected_line, xlogdb_file.readline()) is not None
            assert xlogdb_file.readline() == ""

    def test_rebuild_xlogdb_unkown_files_present(self, tmpdir):
        """Test rebuilding the xlogdb is ignoring unkown files present"""
        # set up the wal and xlogdb temp directories
        xlogdb_dir = tmpdir.mkdir("xlogdb_directory")
        wals_dir = tmpdir.mkdir("wals")
        # set up a server
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "xlogdb_directory": xlogdb_dir.strpath,
                "wals_directory": wals_dir.strpath,
            },
        )
        # create some WAL files together with random files inside the wals directory
        w1 = wals_dir.join("0000000100000000").join("000000010000000000000001").ensure()
        wals_dir.join("0000000100000000").join("random-file").ensure()
        w3 = wals_dir.join("0000000100000000").join("000000010000000000000002").ensure()
        wals_dir.join("random-file").ensure()
        # only the legitimate wal files should be considered, so this list reflects it
        wals_created = [w1, w3]
        # rebuild the xlogdb based on the wals present in the wals directory
        server.rebuild_xlogdb()
        # assert that only legimitate wal files have been registered in the xlogdb file
        with open(server.xlogdb_file_path, mode="r") as xlogdb_file:
            for wal in wals_created:
                # {walname} + tab + {size} + tab + {timecreated} + tab + {compression}
                expected_line = rf"^{wal.basename}\t0\t[0-9]+\.[0-9]+\tNone\tNone$"
                assert re.match(expected_line, xlogdb_file.readline()) is not None
            assert xlogdb_file.readline() == ""

    def test_rebuild_xlogdb_with_compression(self, tmpdir):
        """Test rebuilding the xlogdb when compression is enabled"""
        # set up the wal and xlogdb temp directories
        xlogdb_dir = tmpdir.mkdir("xlogdb_directory")
        wals_dir = tmpdir.mkdir("wals")
        # set up a server
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "xlogdb_directory": xlogdb_dir.strpath,
                "wals_directory": wals_dir.strpath,
            },
        )
        # create a WAL file
        wals_dir.join("0000000100000000").join("000000010000000000000001").ensure()
        # mock the backup manager

        server.backup_manager = Mock()

        # mock the wal_file object returned by the compression manager
        mock_wal_info = Mock()
        expected_line = (
            "000000010000000000000001\t16777216\t1733775204.2337587\tgzip\tNone\n"
        )
        server.backup_manager.get_wal_file_info.return_value = mock_wal_info
        mock_wal_info.to_xlogdb_line.return_value = expected_line
        # rebuild the xlogdb based on the wals present in the wals directory
        server.rebuild_xlogdb()
        # assert that the correct line was written to the file
        with open(server.xlogdb_file_path, mode="r") as xlogdb_file:
            assert xlogdb_file.readline() == expected_line
            assert xlogdb_file.readline() == ""

    @patch("barman.server.os.path.exists", return_value=True)
    @patch("barman.server.output")
    @patch("barman.server.Server.use_wal_cloud_storage", new_callable=lambda: True)
    def test_rebuild_xlogdb_not_supported_using_cloud(
        self, _mock_wal_cloud, mock_output, mock_exists
    ):
        """Test rebuilding the xlogdb when using cloud storage"""
        server = build_real_server()
        server.rebuild_xlogdb()
        mock_output.error.assert_called_once_with(
            "Rebuilding xlogdb is not supported for servers using cloud storage"
        )

    @patch("barman.server.os.path.exists", return_value=True)
    @patch("barman.server.output")
    @patch("barman.server.Server.use_wal_cloud_storage", new_callable=lambda: True)
    def test_rebuild_xlogdb_cloud_silent_no_error(
        self, _mock_wal_cloud, mock_output, mock_exists
    ):
        """
        Test that rebuild_xlogdb with silent=True on a cloud storage server
        returns without emitting an error.

        When xlogdb() calls rebuild_xlogdb(silent=True) to bootstrap an empty
        xlog.db, the unsupported-cloud error must be suppressed — otherwise
        any command (e.g. list-backups) on a new cloud server would confuse
        users with an error about rebuild-xlogdb.
        """
        # GIVEN a server using cloud WAL storage
        server = build_real_server()
        # WHEN rebuild_xlogdb is called silently
        server.rebuild_xlogdb(silent=True)
        # THEN no error is emitted
        mock_output.error.assert_not_called()

    @patch("barman.server.output")
    @patch("barman.server.Server.use_wal_cloud_storage", new_callable=lambda: True)
    def test_xlogdb_cloud_no_error_when_xlogdb_missing(
        self, _mock_wal_cloud, mock_output, tmpdir
    ):
        """
        Test that opening xlogdb() on a cloud storage server when xlog.db does
        not exist yet does not emit the rebuild-xlogdb error.

        This is the actual user-facing scenario: running any barman command
        (e.g. list-backups) on a newly configured cloud server triggers
        xlogdb(), which calls rebuild_xlogdb(silent=True) to create the file.
        """
        # GIVEN a cloud server whose xlog.db does not exist yet
        xlogdb_dir = tmpdir.mkdir("xlogdb_directory")
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={"xlogdb_directory": xlogdb_dir.strpath},
        )
        assert not os.path.exists(server.xlogdb_file_path)
        # WHEN xlogdb() is opened
        with server.xlogdb() as f:
            content = f.read()
        # THEN the xlog.db file was created (empty)
        assert os.path.exists(server.xlogdb_file_path)
        assert content == ""
        # AND no error was emitted
        mock_output.error.assert_not_called()

    @patch("barman.backup.BackupManager.get_latest_archived_wals_info")
    def test_get_latest_timeline(self, mock_get_latest_archived_wals_info):
        """Test that _get_latest_timeline returns the maximum timeline ID from the archived WALs"""
        # GIVEN a server with mocked get_latest_archived_wals_info method
        server = build_real_server()
        mock_get_latest_archived_wals_info.return_value = {
            "00000001": [],
            "00000009": [],
            "0000000B": [],
        }
        # WHEN _get_latest_timeline is called
        latest_timeline = server._get_latest_timeline()
        # THEN the maximum timeline ID is returned
        assert latest_timeline == 11

    @pytest.mark.parametrize(
        [
            "wal_info_files",
            "target_tlis",
            "target_time",
            "target_xid",
            "target_lsn",
            "target_immediate",
            "expected_indices",
        ],
        [
            (
                # GIVEN The following WALs
                [
                    create_fake_info_file("000000010000000000000002", 42, 43),
                    create_fake_info_file("00000001.history", 42, 43),
                    create_fake_info_file("000000020000000000000003", 42, 43),
                    create_fake_info_file("00000002.history", 42, 43),
                    create_fake_info_file("0000000A0000000000000005", 42, 43),
                    create_fake_info_file("0000000A.history", 42, 43),
                ],
                # AND target_tli values None, 2 and current
                (None, 2, "current"),
                # AND no target_time
                None,
                # AND no target_xid
                None,
                # AND no target_lsn
                None,
                # AND target_immediate is False
                False,
                # WHEN get_required_xlog_files runs for a backup on tli 2
                # the WAL on tli 2 is returned along with all history files
                [1, 2, 3, 5],
            ),
            (
                # GIVEN The following WALs
                [
                    create_fake_info_file("000000010000000000000002", 42, 43),
                    create_fake_info_file("00000001.history", 42, 43),
                    create_fake_info_file("000000020000000000000003", 42, 43),
                    create_fake_info_file("000000020000000000000010", 42, 43),
                    create_fake_info_file("00000002.history", 42, 43),
                    create_fake_info_file("0000000A0000000000000005", 42, 43),
                    create_fake_info_file("0000000A.history", 42, 43),
                ],
                # AND target_tli values None, 2 and current
                (None, 2, "current"),
                # AND no target_time
                None,
                # AND no target_xid
                None,
                # AND no target_lsn
                None,
                # AND target_immediate is False
                False,
                # WHEN get_required_xlog_files runs for a backup on tli 2
                # all WALs on tli 2 are returned along with all history files
                [1, 2, 3, 4, 6],
            ),
            (
                # GIVEN The following WALs
                [
                    create_fake_info_file("000000010000000000000002", 42, 43),
                    create_fake_info_file("00000001.history", 42, 43),
                    create_fake_info_file("000000020000000000000003", 42, 44),
                    create_fake_info_file("000000020000000000000005", 42, 45),
                    create_fake_info_file("000000020000000000000010", 42, 46),
                    create_fake_info_file("00000002.history", 42, 44),
                    create_fake_info_file("0000000A0000000000000005", 42, 47),
                    create_fake_info_file("0000000A.history", 42, 47),
                ],
                # AND target_tli values None, 2 and current
                (None, 2, "current"),
                # AND a target_time of 44
                44,
                # AND no target_xid
                None,
                # AND no target_lsn
                None,
                # AND target_immediate is False
                False,
                # WHEN get_required_xlog_files runs for a backup on tli 2
                # all WALs on tli 2 are returned along with all history files.
                # All WALs on tli 2 are returned because there is no reliable
                # way of determining the required WAL files based on target_time
                # other than inspecting pg_waldump, which would put a lot of
                # overhead
                [1, 2, 3, 4, 5, 7],
            ),
            (
                # Verify both WALs on timeline 2 are returned plus all history files
                # when we specify the "latest" timeline
                [
                    create_fake_info_file("000000010000000000000002", 42, 43),
                    create_fake_info_file("00000001.history", 42, 43),
                    create_fake_info_file("000000020000000000000003", 42, 43),
                    create_fake_info_file("000000020000000000000010", 42, 43),
                    create_fake_info_file("00000002.history", 42, 43),
                    create_fake_info_file("0000000A0000000000000005", 42, 43),
                    create_fake_info_file("0000000A.history", 42, 43),
                ],
                # AND target_tli values of 10 and latest
                (10, "latest"),
                # AND no target_time
                None,
                # AND no target_xid
                None,
                # AND no target_lsn
                None,
                # AND target_immediate is False
                False,
                # WHEN get_required_xlog_files runs for a backup on tli 2
                # all WALs on timelines 2 and 10 are returned along with all history
                # files.
                [1, 2, 3, 4, 5, 6],
            ),
            (
                # GIVEN The following WALs
                [
                    create_fake_info_file("000000010000000000000002", 42, 43),
                    create_fake_info_file("00000001.history", 42, 43),
                    create_fake_info_file("000000020000000000000003", 42, 44),
                    create_fake_info_file("000000020000000000000005", 42, 45),
                    create_fake_info_file("000000020000000000000007", 42, 45),
                    create_fake_info_file("000000020000000000000009", 42, 45),
                    create_fake_info_file("000000020000000000000010", 42, 46),
                    create_fake_info_file("00000002.history", 42, 44),
                    create_fake_info_file("0000000A0000000000000005", 42, 47),
                    create_fake_info_file("0000000A.history", 42, 47),
                ],
                # AND target_tli values None, 2 and current
                (None, 2, "current"),
                # AND no target_time
                None,
                # AND target_xid of 100
                "100",
                # AND no target_lsn
                None,
                # AND target_immediate is False
                False,
                # WHEN get_required_xlog_files runs for a backup on tli 2
                # all WALs on tli 2 are returned along with all history files.
                # All WALs on tli 2 are returned because there is no reliable
                # way of determining the required WAL files based on target_xid
                # other than inspecting pg_waldump, which would put a lot of
                # overhead
                [1, 2, 3, 4, 5, 6, 7, 9],
            ),
            (
                # GIVEN The following WALs
                [
                    create_fake_info_file("000000010000000000000002", 42, 43),
                    create_fake_info_file("00000001.history", 42, 43),
                    create_fake_info_file("000000020000000000000003", 42, 44),
                    create_fake_info_file("000000020000000000000005", 42, 45),
                    create_fake_info_file("000000020000000000000007", 42, 45),
                    create_fake_info_file("000000020000000000000009", 42, 45),
                    create_fake_info_file("000000020000000000000010", 42, 46),
                    create_fake_info_file("00000002.history", 42, 44),
                    create_fake_info_file("0000000A0000000000000005", 42, 47),
                    create_fake_info_file("0000000A.history", 42, 47),
                ],
                # AND target_tli values None, 2 and current
                (None, 2, "current"),
                # AND no target_time
                None,
                # AND no target_xid
                None,
                # AND a target_lsn of '0/07000000'
                "0/07000000",
                # AND target_immediate is False
                False,
                # WHEN get_required_xlog_files runs for a backup on tli 2
                # all WALs on tli 2 up to the requested LSN are returned along
                # with all history files.
                [1, 2, 3, 4, 7, 9],
            ),
            (
                # GIVEN The following WALs
                [
                    create_fake_info_file("000000010000000000000002", 42, 43),
                    create_fake_info_file("00000001.history", 42, 43),
                    create_fake_info_file("000000020000000000000003", 42, 44),
                    create_fake_info_file("000000020000000000000005", 42, 45),
                    create_fake_info_file("000000020000000000000007", 42, 45),
                    create_fake_info_file("000000020000000000000009", 42, 45),
                    create_fake_info_file("000000020000000000000010", 42, 46),
                    create_fake_info_file("00000002.history", 42, 44),
                    create_fake_info_file("0000000A0000000000000005", 42, 47),
                    create_fake_info_file("0000000A.history", 42, 47),
                ],
                # AND target_tli values None, 2 and current
                (None, 2, "current"),
                # AND no target_time
                None,
                # AND no target_xid
                None,
                # AND no target_lsn
                None,
                # AND target_immediate is True
                True,
                # WHEN get_required_xlog_files runs for a backup on tli 2
                # all WALs on tli 2 up to the end_xlog from the backup are
                # returned along with all history files.
                [1, 2, 7, 9],
            ),
        ],
    )
    def test_get_required_xlog_files(
        self,
        wal_info_files,
        target_tlis,
        target_time,
        target_xid,
        target_lsn,
        target_immediate,
        expected_indices,
        tmpdir,
    ):
        """
        Tests get_required_xlog_files function.
        Validates that exact expected walfile list matches result file list
        :param wal_info_files: List of fake WalFileInfo
        :param expected_indices: expected WalFileInfo.name indices (values refers to wal_info_files)
        :param tmpdir: _pytest.tmpdir
        """
        wals_dir = tmpdir.mkdir("wals")

        # fake backup
        backup = build_test_backup_info(
            begin_wal="000000020000000000000001",
            end_wal="000000020000000000000004",
            timeline=2,
        )

        # mock a server object and mock a return call to get_next_backup method
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={"wals_directory": wals_dir.strpath},
        )
        server.postgres = mock.Mock(server_version=90000)

        # Prepare input string
        walstring = get_wal_lines_from_wal_list(wal_info_files)

        # create a xlog.db and add those entries
        xlog = wals_dir.join(server.xlogdb_file_name)
        xlog.write(walstring)

        # Prepare expected list
        expected_wals = get_wal_names_from_indices_selection(
            wal_info_files, expected_indices
        )

        # Populate wals_dir with fake WALs
        for wal in wal_info_files:
            if wal.name.endswith("history"):
                wals_dir.join(wal.name).ensure()
            else:
                subdir = wal.name[0:16]
                wals_dir.join(subdir).join(wal.name).ensure()

        for target_tli in target_tlis:
            wals = []
            for wal_file in server.get_required_xlog_files(
                backup,
                target_tli,
                target_time,
                target_xid,
                target_lsn,
                target_immediate=target_immediate,
            ):
                # get the result of the xlogdb read
                wals.append(wal_file.name)
            # Check for the presence of expected files
            assert expected_wals == wals

    @pytest.mark.parametrize(
        "partial_files,expected_partial",
        [
            (
                # GIVEN a .partial file for the next expected segment (5),
                # with end_wal=4 so next expected is 5
                ["000000020000000000000005.partial"],
                # THEN the .partial file is returned
                "000000020000000000000005.partial",
            ),
            (
                # GIVEN a .partial file for the next expected segment name but
                # on a different timeline (tli=1 vs backup/target tli=2)
                ["000000010000000000000005.partial"],
                # THEN no .partial file is returned because the next expected
                # name includes the timeline (000000020000000000000005), and
                # the file on tli=1 does not match
                None,
            ),
            (
                # GIVEN multiple .partial files in the streaming directory
                [
                    "000000020000000000000005.partial",
                    "000000020000000000000007.partial",
                ],
                # THEN only the next expected .partial file (segment 5) is
                # returned — the more recent segment 7 is irrelevant because
                # we check only for the segment immediately following end_wal
                "000000020000000000000005.partial",
            ),
            (
                # GIVEN a .partial file for a segment that is NOT the next
                # expected one (segment 0, while next expected is segment 5)
                ["000000020000000000000000.partial"],
                # THEN no .partial file is returned because only the next
                # expected segment (5) is checked
                None,
            ),
        ],
    )
    def test_get_required_xlog_files_partial(
        self,
        partial_files,
        expected_partial,
        tmpdir,
    ):
        """
        Test that get_required_xlog_files correctly handles .partial WAL files
        in the streaming directory.

        The implementation computes the name of the segment immediately
        following the last yielded WAL (``end``) and checks whether that
        exact .partial file exists.  Only that one file can ever be returned;
        any other .partial files in the streaming directory are ignored.
        """
        wals_dir = tmpdir.mkdir("wals")
        streaming_dir = tmpdir.mkdir("streaming")

        # GIVEN a backup on timeline 2
        backup = build_test_backup_info(
            begin_wal="000000020000000000000001",
            end_wal="000000020000000000000004",
            timeline=2,
        )
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "wals_directory": wals_dir.strpath,
                "streaming_wals_directory": streaming_dir.strpath,
            },
        )
        server.postgres = mock.Mock(server_version=90000)
        # AND an empty xlogdb (so end stays at backup.end_wal = segment 4,
        # making the next expected segment 5)
        wals_dir.join(server.xlogdb_file_name).write("")
        # AND .partial files in the streaming directory
        for partial_file in partial_files:
            streaming_dir.join(partial_file).write("dummy")

        # WHEN get_required_xlog_files runs targeting timeline 2 (same as backup)
        wals = list(
            server.get_required_xlog_files(backup, target_tli=2, include_partial=True)
        )
        partial_wals = [w.name for w in wals if w.name.endswith(".partial")]

        # THEN verify expected .partial file
        if expected_partial:
            assert partial_wals == [expected_partial]
        else:
            assert partial_wals == []

    def test_get_required_xlog_files_partial_included_for_target_time(
        self,
        tmpdir,
    ):
        """
        Test that .partial WAL files ARE returned when target_time is specified.

        Barman copies all available WALs for --target-time restores.
        Partial files follow the same rule: they are included as long as they fall
        within the WAL range and match the target timeline, regardless of any
        archive WAL timestamps.
        """
        wals_dir = tmpdir.mkdir("wals")
        streaming_dir = tmpdir.mkdir("streaming")

        # GIVEN a backup on timeline 2
        backup = build_test_backup_info(
            begin_wal="000000020000000000000001",
            end_wal="000000020000000000000004",
            timeline=2,
        )
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "wals_directory": wals_dir.strpath,
                "streaming_wals_directory": streaming_dir.strpath,
            },
        )
        server.postgres = mock.Mock(server_version=90000)
        # AND a WAL in the archive after end_wal with a timestamp beyond target_time
        wal_after_target = create_fake_info_file("000000020000000000000005", 42, 50)
        walstring = get_wal_lines_from_wal_list([wal_after_target])
        xlogdb = wals_dir.join(server.xlogdb_file_name)
        xlogdb.write(walstring)
        wals_dir.mkdir("0000000200000000").join("000000020000000000000005").write(
            "dummy"
        )
        # AND a .partial file in the streaming directory
        streaming_dir.join("000000020000000000000006.partial").write("dummy")

        # WHEN get_required_xlog_files runs with target_time=44
        wals = list(
            server.get_required_xlog_files(
                backup, 2, target_time=44, include_partial=True
            )
        )
        partial_wals = [w.name for w in wals if w.name.endswith(".partial")]

        # THEN the .partial file IS returned because filesystem timestamps are not
        # used to gate partial file inclusion for --target-time restores
        assert partial_wals == ["000000020000000000000006.partial"]

    @pytest.mark.parametrize(
        "xlogdb_wal,partial_file,target_lsn,expected_partial",
        [
            (
                # GIVEN the last archived WAL is segment 6 (so next expected
                # is segment 7, which is beyond target_wal 6)
                "000000020000000000000006",
                # AND the next expected .partial file exists in streaming dir
                "000000020000000000000007.partial",
                # AND a target_lsn that maps to segment 000000020000000000000006
                "0/6000000",
                # THEN the .partial file is NOT returned because the next
                # expected segment (7) is beyond the target WAL (6)
                None,
            ),
            (
                # GIVEN the last archived WAL is segment 5 (so next expected
                # is segment 6, which equals target_wal 6)
                "000000020000000000000005",
                # AND the next expected .partial file exists in streaming dir
                "000000020000000000000006.partial",
                # AND a target_lsn that maps to segment 000000020000000000000006
                "0/6000000",
                # THEN the .partial file IS returned because segment 6 ==
                # target_wal (boundary is inclusive)
                "000000020000000000000006.partial",
            ),
            (
                # GIVEN no additional archived WALs beyond backup.end_wal=4
                # (so next expected is segment 5, which is before target_wal 6)
                None,
                # AND the next expected .partial file exists in streaming dir
                "000000020000000000000005.partial",
                # AND a target_lsn that maps to segment 000000020000000000000006
                "0/6000000",
                # THEN the .partial file IS returned because segment 5 <
                # target_wal
                "000000020000000000000005.partial",
            ),
        ],
    )
    def test_get_required_xlog_files_partial_target_lsn_boundary(
        self,
        xlogdb_wal,
        partial_file,
        target_lsn,
        expected_partial,
        tmpdir,
    ):
        """
        Test that .partial WAL file inclusion respects the --target-lsn boundary.

        For --target-lsn restores, barman stops copying WALs at the segment that
        contains the target LSN. The next expected .partial file is excluded if
        its segment is beyond the target WAL, and included if it is at or before
        it.
        """
        wals_dir = tmpdir.mkdir("wals")
        streaming_dir = tmpdir.mkdir("streaming")

        # GIVEN a backup on timeline 2
        backup = build_test_backup_info(
            begin_wal="000000020000000000000001",
            end_wal="000000020000000000000004",
            timeline=2,
        )
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "wals_directory": wals_dir.strpath,
                "streaming_wals_directory": streaming_dir.strpath,
            },
        )
        server.postgres = mock.Mock(server_version=90000)
        # AND an xlogdb with an optional WAL entry to advance ``end``
        xlogdb = wals_dir.join(server.xlogdb_file_name)
        if xlogdb_wal:
            wal_entry = create_fake_info_file(xlogdb_wal, 42, 50)
            xlogdb.write(get_wal_lines_from_wal_list([wal_entry]))
            wals_dir.mkdir("0000000200000000").join(xlogdb_wal).write("dummy")
        else:
            xlogdb.write("")
        # AND a .partial file in the streaming directory
        streaming_dir.join(partial_file).write("dummy")

        # WHEN get_required_xlog_files runs with the given target_lsn
        wals = list(
            server.get_required_xlog_files(
                backup, 2, target_lsn=target_lsn, include_partial=True
            )
        )
        partial_wals = [w.name for w in wals if w.name.endswith(".partial")]

        # THEN verify whether the .partial file is included
        if expected_partial:
            assert partial_wals == [expected_partial]
        else:
            assert partial_wals == []

    def test_get_required_xlog_files_partial_not_included_for_target_immediate(
        self,
        tmpdir,
    ):
        """
        Test that .partial WAL files are NOT returned when target_immediate is
        set, regardless of any other parameters.

        With --target-immediate, recovery stops as soon as the first consistent
        state is reached, so partial files in the streaming directory are never
        needed.
        """
        wals_dir = tmpdir.mkdir("wals")
        streaming_dir = tmpdir.mkdir("streaming")

        # GIVEN a backup on timeline 2
        backup = build_test_backup_info(
            begin_wal="000000020000000000000001",
            end_wal="000000020000000000000004",
            timeline=2,
        )
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "wals_directory": wals_dir.strpath,
                "streaming_wals_directory": streaming_dir.strpath,
            },
        )
        server.postgres = mock.Mock(server_version=90000)
        # AND an empty xlogdb
        wals_dir.join(server.xlogdb_file_name).write("")
        # AND a .partial file in the streaming directory on the correct timeline
        streaming_dir.join("000000020000000000000005.partial").write("dummy")

        # WHEN get_required_xlog_files runs with target_immediate=True
        wals = list(
            server.get_required_xlog_files(
                backup, 2, target_immediate=True, include_partial=True
            )
        )
        partial_wals = [w.name for w in wals if w.name.endswith(".partial")]

        # THEN the .partial file is NOT returned
        assert partial_wals == []

    def test_get_required_xlog_files_partial_not_included_for_wrong_timeline(
        self,
        tmpdir,
    ):
        """
        Test that a .partial file is NOT returned when ``end`` (the last
        yielded WAL) is on a different timeline than the recovery target.

        This can happen after a timeline switch when no WALs from the new
        timeline have been archived yet, so ``end`` stays at
        ``backup.end_wal`` which is on the old timeline.  In that case we
        cannot determine the correct next expected segment on the new
        timeline, so we conservatively skip the partial check entirely.
        """
        wals_dir = tmpdir.mkdir("wals")
        streaming_dir = tmpdir.mkdir("streaming")

        # GIVEN a backup on timeline 1
        backup = build_test_backup_info(
            begin_wal="000000010000000000000001",
            end_wal="000000010000000000000004",
            timeline=1,
        )
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "wals_directory": wals_dir.strpath,
                "streaming_wals_directory": streaming_dir.strpath,
            },
        )
        server.postgres = mock.Mock(server_version=90000)
        # AND an empty xlogdb (so end stays at backup.end_wal = tli=1 segment 4)
        wals_dir.join(server.xlogdb_file_name).write("")
        # AND a .partial file on the OLD timeline (tli=1) in the streaming dir
        streaming_dir.join("000000010000000000000005.partial").write("dummy")

        # WHEN get_required_xlog_files runs targeting timeline 2
        wals = list(
            server.get_required_xlog_files(backup, target_tli=2, include_partial=True)
        )
        partial_wals = [w.name for w in wals if w.name.endswith(".partial")]

        # THEN the .partial file is NOT returned because end is on tli=1
        # while calculated_target_tli=2, so next_expected is also on tli=1
        # and the timeline guard rejects it
        assert partial_wals == []

    def test_get_required_xlog_files_skips_archive_partial_by_default(
        self,
        tmpdir,
    ):
        """
        Test that .partial WAL files present in the main WAL archive (xlogdb)
        are NOT yielded when include_partial is False (the default).

        Before this fix, .partial files from the archive were always yielded
        unconditionally, meaning _xlog_copy had to silently discard them.
        Now the filtering happens at the source.
        """
        wals_dir = tmpdir.mkdir("wals")
        streaming_dir = tmpdir.mkdir("streaming")

        # GIVEN a backup on timeline 2
        backup = build_test_backup_info(
            begin_wal="000000020000000000000001",
            end_wal="000000020000000000000004",
            timeline=2,
        )
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "wals_directory": wals_dir.strpath,
                "streaming_wals_directory": streaming_dir.strpath,
            },
        )
        # AND xlogdb contains both a regular WAL and a .partial WAL
        regular_wal = create_fake_info_file("000000020000000000000005", 42, 50)
        partial_wal = create_fake_info_file("000000020000000000000006.partial", 42, 51)
        walstring = get_wal_lines_from_wal_list([regular_wal, partial_wal])
        wals_dir.join(server.xlogdb_file_name).write(walstring)
        wals_dir.mkdir("0000000200000000").join("000000020000000000000005").write(
            "dummy"
        )
        wals_dir.join("0000000200000000").join(
            "000000020000000000000006.partial"
        ).write("dummy")

        # WHEN get_required_xlog_files runs WITHOUT include_partial (default)
        wals = list(server.get_required_xlog_files(backup, target_tli=2))
        wal_names = [w.name for w in wals]

        # THEN the regular WAL is returned
        assert "000000020000000000000005" in wal_names
        # AND the .partial WAL from the archive is NOT returned
        assert "000000020000000000000006.partial" not in wal_names

    def test_get_required_xlog_files_includes_archive_partial_when_requested(
        self,
        tmpdir,
    ):
        """
        Test that .partial WAL files present in the main WAL archive (xlogdb)
        ARE yielded when include_partial is True.
        """
        wals_dir = tmpdir.mkdir("wals")
        streaming_dir = tmpdir.mkdir("streaming")

        # GIVEN a backup on timeline 2
        backup = build_test_backup_info(
            begin_wal="000000020000000000000001",
            end_wal="000000020000000000000004",
            timeline=2,
        )
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "wals_directory": wals_dir.strpath,
                "streaming_wals_directory": streaming_dir.strpath,
            },
        )
        server.postgres = mock.Mock(server_version=90000)
        # AND xlogdb contains both a regular WAL and a .partial WAL
        regular_wal = create_fake_info_file("000000020000000000000005", 42, 50)
        partial_wal = create_fake_info_file("000000020000000000000006.partial", 42, 51)
        walstring = get_wal_lines_from_wal_list([regular_wal, partial_wal])
        wals_dir.join(server.xlogdb_file_name).write(walstring)
        wals_dir.mkdir("0000000200000000").join("000000020000000000000005").write(
            "dummy"
        )
        wals_dir.join("0000000200000000").join(
            "000000020000000000000006.partial"
        ).write("dummy")

        # WHEN get_required_xlog_files runs WITH include_partial=True
        wals = list(
            server.get_required_xlog_files(backup, target_tli=2, include_partial=True)
        )
        wal_names = [w.name for w in wals]

        # THEN both the regular WAL and the .partial WAL are returned
        assert "000000020000000000000005" in wal_names
        assert "000000020000000000000006.partial" in wal_names

    @patch("barman.server.Server._get_latest_timeline")
    def test_get_required_xlog_files_timeline_is_latest_if_postgres_at_least_12(
        self,
        mock_get_latest_timeline,
        tmpdir,
    ):
        """
        Test that when restoring without specifying target_tli on Postgres >= 12,
        get_required_xlog_files defaults to the latest timeline from xlogdb.

        PostgreSQL 12+ changed the default for recovery_target_timeline from
        'current' to 'latest'. PITR options (target_time, target_xid) don't
        change the timeline selection — they only affect which WAL content is
        needed for recovery.
        """
        wals_dir = tmpdir.mkdir("wals")
        streaming_dir = tmpdir.mkdir("streaming")

        # GIVEN a backup on timeline 1 taken on Postgres 12
        backup = build_test_backup_info(
            begin_wal="000000010000000000000001",
            end_wal="000000010000000000000003",
            timeline=1,
            version=120000,
        )
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "wals_directory": wals_dir.strpath,
                "streaming_wals_directory": streaming_dir.strpath,
            },
        )
        # AND xlogdb contains WAL files on timeline 1 and timeline 2 (latest)
        wal_tli1_1 = create_fake_info_file("000000010000000000000001", 42, 50)
        wal_tli1_2 = create_fake_info_file("000000010000000000000002", 42, 51)
        wal_tli1_3 = create_fake_info_file("000000010000000000000003", 42, 52)
        history_tli2 = create_fake_info_file("00000002.history", 10, 53)
        wal_tli2_1 = create_fake_info_file("000000020000000000000003", 42, 54)
        wal_tli2_2 = create_fake_info_file("000000020000000000000004", 42, 55)
        walstring = get_wal_lines_from_wal_list(
            [wal_tli1_1, wal_tli1_2, wal_tli1_3, history_tli2, wal_tli2_1, wal_tli2_2]
        )
        wals_dir.join(server.xlogdb_file_name).write(walstring)
        mock_get_latest_timeline.return_value = 2

        # WHEN get_required_xlog_files runs with no target_tli
        wals = list(server.get_required_xlog_files(backup))
        wal_names = [w.name for w in wals]

        # THEN WAL files from both timeline 1 and timeline 2 are returned
        # (because latest timeline is 2)
        assert "000000010000000000000001" in wal_names
        assert "000000010000000000000002" in wal_names
        assert "000000010000000000000003" in wal_names
        assert "00000002.history" in wal_names
        assert "000000020000000000000003" in wal_names
        assert "000000020000000000000004" in wal_names

    def test_get_required_xlog_files_timeline_is_current_if_postgres_less_than_12(
        self,
        tmpdir,
    ):
        """
        Test that when target_tli is not specified and Postgres < 12, the
        get_required_xlog_files method defaults to the backup's timeline.

        PostgreSQL versions before 12 defaulted recovery_target_timeline to
        'current', meaning the timeline of the backup being restored.
        """
        wals_dir = tmpdir.mkdir("wals")
        streaming_dir = tmpdir.mkdir("streaming")

        # GIVEN a backup on timeline 1
        backup = build_test_backup_info(
            begin_wal="000000010000000000000001",
            end_wal="000000010000000000000003",
            timeline=1,
        )
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "wals_directory": wals_dir.strpath,
                "streaming_wals_directory": streaming_dir.strpath,
            },
        )
        # AND Postgres version is older than 12
        server.postgres = mock.Mock(server_version=110000)
        # AND xlogdb contains WAL files on timeline 1 and timeline 2
        wal_tli1_1 = create_fake_info_file("000000010000000000000001", 42, 50)
        wal_tli1_2 = create_fake_info_file("000000010000000000000002", 42, 51)
        wal_tli1_3 = create_fake_info_file("000000010000000000000003", 42, 52)
        history_tli2 = create_fake_info_file("00000002.history", 10, 53)
        wal_tli2_1 = create_fake_info_file("000000020000000000000003", 42, 54)
        wal_tli2_2 = create_fake_info_file("000000020000000000000004", 42, 55)
        walstring = get_wal_lines_from_wal_list(
            [wal_tli1_1, wal_tli1_2, wal_tli1_3, history_tli2, wal_tli2_1, wal_tli2_2]
        )
        wals_dir.join(server.xlogdb_file_name).write(walstring)

        # WHEN get_required_xlog_files runs WITHOUT specifying target_tli
        wals = list(server.get_required_xlog_files(backup))
        wal_names = [w.name for w in wals]

        # THEN only WAL files from timeline 1 (backup's timeline) are returned
        assert "000000010000000000000001" in wal_names
        assert "000000010000000000000002" in wal_names
        assert "000000010000000000000003" in wal_names
        # AND history files are always included
        assert "00000002.history" in wal_names
        # AND WAL files from timeline 2 are NOT returned
        assert "000000020000000000000003" not in wal_names
        assert "000000020000000000000004" not in wal_names

    @pytest.mark.parametrize(
        "wal_info_files,expected_indices",
        [
            (
                [
                    create_fake_info_file("000000010000000000000003", 42, 43),
                    create_fake_info_file("00000001.history", 42, 43),
                    create_fake_info_file("000000020000000000000003", 42, 43),
                    create_fake_info_file("00000002.history", 42, 43),
                    create_fake_info_file("000000030000000000000005", 42, 43),
                    create_fake_info_file("00000003.history", 42, 43),
                ],
                [1, 2, 3, 5],
            ),
            (
                [
                    create_fake_info_file("000000010000000000000003", 42, 43),
                    create_fake_info_file("00000001.history", 42, 43),
                    create_fake_info_file("000000020000000000000003", 42, 43),
                    create_fake_info_file("000000020000000000000010", 42, 43),
                    create_fake_info_file("00000002.history", 42, 43),
                    create_fake_info_file("000000030000000000000005", 42, 43),
                    create_fake_info_file("00000003.history", 42, 43),
                ],
                [1, 2],
            ),
        ],
    )
    @patch("barman.server.Server.get_next_backup")
    def test_get_wal_until_next_backup(
        self, get_backup_mock, wal_info_files, expected_indices, tmpdir
    ):
        """
        Test for the management of .history files and wal files
        Validates that exact expected walfile list matches result file list
        :param get_backup_mock: Mocks Server.get_next_backup function
        :param wal_info_files: List of fake WalFileInfo
        :param expected_indices: expected WalFileInfo.name indices (values refers to wal_info_files)
        :param tmpdir: _pytest.tmpdir
        """
        wals_dir = tmpdir.mkdir("wals")
        # fake backup
        backup = build_test_backup_info(
            begin_wal="000000020000000000000001", end_wal="000000020000000000000004"
        )

        # mock a server object and mock a return call to get_next_backup method
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={"wals_directory": wals_dir.strpath},
        )

        # create a xlog.db and add entries
        walstring = get_wal_lines_from_wal_list(wal_info_files)
        xlog = wals_dir.join(server.xlogdb_file_name)
        xlog.write(walstring)

        # Prepare expected list
        expected_wals = get_wal_names_from_indices_selection(
            wal_info_files, expected_indices
        )

        get_backup_mock.return_value = build_test_backup_info(
            backup_id="1234567899",
            begin_wal="000000020000000000000006",
            end_wal="000000020000000000000009",
        )

        wals = []
        for wal_file in server.get_wal_until_next_backup(backup, include_history=True):
            # get the result of the xlogdb read
            wals.append(wal_file.name)
        # Check for the presence of expected files
        assert expected_wals == wals

    @patch("barman.server.Server.get_remote_status")
    def test_pg_stat_archiver_show(self, remote_mock, capsys):
        """
        Test management of pg_stat_archiver view output in show command

        :param MagicMock remote_mock: mock the Server.get_remote_status method
        :param capsys: retrieve output from console

        """
        stats = {
            "failed_count": "2",
            "last_archived_wal": "000000010000000000000006",
            "last_archived_time": datetime.datetime.now(),
            "last_failed_wal": "000000010000000000000005",
            "last_failed_time": datetime.datetime.now(),
            "current_archived_wals_per_second": 1.0002,
        }
        remote_mock.return_value = dict(stats)

        server = build_real_server(
            global_conf={
                "archiver": "on",
                "last_backup_maximum_age": "1 day",
                # Silence the warning for default backup strategy
                "backup_options": "exclusive_backup",
            }
        )

        # Testing for show-servers command.
        # Expecting in the output the same values present into the stats dict
        server.show()

        # Parse the output
        out, err = capsys.readouterr()
        result = dict(
            item.strip("\t\n\r").split(": ") for item in out.split("\n") if item != ""
        )
        assert err == ""

        assert result["failed_count"] == stats["failed_count"]
        assert result["last_archived_wal"] == stats["last_archived_wal"]
        assert result["last_archived_time"] == str(stats["last_archived_time"])
        assert result["last_failed_wal"] == stats["last_failed_wal"]
        assert result["last_failed_time"] == str(stats["last_failed_time"])
        assert result["current_archived_wals_per_second"] == str(
            stats["current_archived_wals_per_second"]
        )

    @patch("barman.server.Server.status_postgres")
    @patch("barman.wal_archiver.FileWalArchiver.get_remote_status")
    def test_pg_stat_archiver_status(self, remote_mock, status_postgres_mock, capsys):
        """
        Test management of pg_stat_archiver view output in status command

        :param MagicMock remote_mock: mock the
            FileWalArchiver.get_remote_status method
        :param capsys: retrieve output from console
        """

        archiver_remote_status = {
            "archive_mode": "on",
            "archive_command": "send_to_barman.sh %p %f",
            "failed_count": "2",
            "last_archived_wal": "000000010000000000000006",
            "last_archived_time": datetime.datetime.now(),
            "last_failed_wal": "000000010000000000000005",
            "last_failed_time": datetime.datetime.now(),
            "current_archived_wals_per_second": 1.0002,
        }
        remote_mock.return_value = dict(archiver_remote_status)

        status_postgres_mock.return_value = dict()

        server = build_real_server(
            global_conf={
                "archiver": "on",
                # Silence the warning for default backup strategy
                "backup_options": "exclusive_backup",
            }
        )

        # Test output for status invocation
        # Expecting:
        # Last archived WAL:
        #   <last_archived_wal>, at <last_archived_time>
        # Failures of WAL archiver:
        #   <failed_count> (<last_failed wal>, at <last_failed_time>)
        server.status()
        out, err = capsys.readouterr()

        # Parse the output
        result = dict(
            item.strip("\t\n\r").split(": ") for item in out.split("\n") if item != ""
        )
        assert err == ""

        # Check the result
        assert result["Last archived WAL"] == "%s, at %s" % (
            archiver_remote_status["last_archived_wal"],
            archiver_remote_status["last_archived_time"].ctime(),
        )
        assert result["Failures of WAL archiver"] == "%s (%s at %s)" % (
            archiver_remote_status["failed_count"],
            archiver_remote_status["last_failed_wal"],
            archiver_remote_status["last_failed_time"].ctime(),
        )

    @patch("barman.output.result")
    def test_status_active_model(self, mock_output_result, capsys):
        """
        Test the output of the status command for active configuration model

        :param mock_output_result: mock the output.result method
        :param capsys: retrieve output from console
        """

        # Create a mock config without an active model
        mock_config_no_model = MagicMock()
        mock_config_no_model.configure_mock(active_model=None)
        mock_config_no_model.name = "TestConfigNoActive"

        # Create a Server instance with the mock config
        server_no_active = build_real_server(
            global_conf={
                "archiver": "on",
                "backup_options": "exclusive_backup",
            }
        )
        server_no_active.config = mock_config_no_model

        # Call the status method
        server_no_active.status()
        out, err = capsys.readouterr()

        # Verify output.result is called with the correct parameters
        mock_output_result.assert_any_call(
            "status",
            "TestConfigNoActive",
            "active_model",
            "Active configuration model",
            None,
        )

        # Reset the mock
        mock_output_result.reset_mock()

        # Create a mock config with an active model
        mock_config = MagicMock()
        mock_config.active_model = MagicMock()
        mock_config.active_model.name = "TestModel"
        mock_config.name = "TestConfig"

        # Create a Server instance with the mock config
        server = build_real_server(
            global_conf={
                "archiver": "on",
                "backup_options": "exclusive_backup",
            }
        )
        server.config = mock_config

        # Call the status method
        server.status()
        out, err = capsys.readouterr()

        # Verify output.result is called with the correct parameters
        mock_output_result.assert_any_call(
            "status",
            "TestConfig",
            "active_model",
            "Active configuration model",
            "TestModel",
        )

    @patch("barman.output.result")
    def test_show_active_model(self, mock_output_result, capsys):
        """
        Test the output of the show server command for active configuration model

        :param mock_output_result: mock the output.result method
        :param capsys: retrieve output from console
        """

        # Create a mock config without an active model
        mock_config_no_model = MagicMock()
        mock_config_no_model.configure_mock(active_model=None)
        mock_config_no_model.name = "TestConfigNoActive"
        mock_config_no_model.last_backup_maximum_age = None
        mock_config_no_model.to_json.return_value = {}

        # Create a Server instance with the mock config
        server_no_active = build_real_server(
            global_conf={
                "archiver": "on",
                "backup_options": "exclusive_backup",
            }
        )
        server_no_active.config = mock_config_no_model
        server_no_active.passive_node = False

        # Call the show method
        server_no_active.show()
        out, err = capsys.readouterr()

        # Verify output.result is called with the correct parameters
        result_call_args = mock_output_result.call_args[0]
        result_data = result_call_args[2]
        assert result_data["active_model"] is None

        # Reset the mock
        mock_output_result.reset_mock()

        # Create a mock config with an active model
        mock_config = MagicMock()
        mock_config.active_model = MagicMock()
        mock_config.active_model.name = "TestModel"
        mock_config.name = "TestConfig"
        mock_config.last_backup_maximum_age = None
        mock_config.to_json.return_value = {}

        # Create a Server instance with the mock config
        server = build_real_server(
            global_conf={
                "archiver": "on",
                "backup_options": "exclusive_backup",
            }
        )
        server.config = mock_config
        server.passive_node = False

        # Call the show method
        server.show()
        out, err = capsys.readouterr()

        # Verify output.result is called with the correct parameters
        result_call_args = mock_output_result.call_args[0]
        result_data = result_call_args[2]
        assert result_data["active_model"] == "TestModel"

    @patch("barman.server.Server.get_remote_status")
    def test_check_postgres_too_old(self, postgres_mock, capsys):
        postgres_mock.return_value = {
            "server_txt_version": "x.y.z",
            "version_supported": False,
        }

        # Create server
        server = build_real_server()
        strategy = CheckOutputStrategy()
        server.check_postgres(strategy)
        out, err = capsys.readouterr()
        assert (
            out
            == "	PostgreSQL: FAILED (unsupported version: PostgreSQL server is too old (x.y.z < 9.6.0))\n"
        )

    @patch("barman.server.Server.get_remote_status")
    def test_check_postgres(self, postgres_mock, capsys):
        """
        Test management of check_postgres view output

        :param postgres_mock: mock get_remote_status function
        :param capsys: retrieve output from console
        """
        postgres_mock.return_value = {"server_txt_version": None}
        # Create server
        server = build_real_server()
        # Case: no reply by PostgreSQL
        # Expect out: PostgreSQL: FAILED
        strategy = CheckOutputStrategy()
        server.check_postgres(strategy)
        out, err = capsys.readouterr()
        assert out == "	PostgreSQL: FAILED\n"
        # Case: correct configuration
        postgres_mock.return_value = {
            "current_xlog": None,
            "archive_command": "wal to archive",
            "server_txt_version": "PostgresSQL 9_4",
            "data_directory": "/usr/local/postgres",
            "archive_mode": "on",
            "wal_level": "replica",
        }

        # Expect out: all parameters: OK

        # Postgres version >= 9.0 - check wal_level
        server = build_real_server()
        server.check_postgres(strategy)
        out, err = capsys.readouterr()
        assert out == "\tPostgreSQL: OK\n\twal_level: OK\n"

        # Postgres version < 9.0 - avoid wal_level check
        del postgres_mock.return_value["wal_level"]

        server = build_real_server()
        server.check_postgres(strategy)
        out, err = capsys.readouterr()
        assert out == "\tPostgreSQL: OK\n"

        # Case: wal_level and archive_command values are not acceptable
        postgres_mock.return_value = {
            "current_xlog": None,
            "archive_command": None,
            "server_txt_version": "PostgresSQL 9_4",
            "data_directory": "/usr/local/postgres",
            "archive_mode": "on",
            "wal_level": "minimal",
        }
        # Expect out: some parameters: FAILED
        strategy = CheckOutputStrategy()
        server.check_postgres(strategy)
        out, err = capsys.readouterr()
        assert (
            out == "\tPostgreSQL: OK\n"
            "\twal_level: FAILED (please set it to a higher level "
            "than 'minimal')\n"
        )

    @patch("barman.server.Server._check_replication_slot")
    @patch("barman.server.Server.get_remote_status")
    def test_check_wal_streaming(self, mock_remote_status, mock_get_replication_slot):
        """
        Verify that check_wal_streaming calls _check_replication_slot using the
        remote_status information for the server.
        """
        # GIVEN a server which is configured for WALs to be streamed using the same
        # connections as for backups
        server = build_real_server(
            main_conf={
                "streaming_archiver": "on",
                "conninfo": "backup_conninfo",
                "streaming_conninfo": "backup_streaming_conninfo",
            }
        )
        # AND a check output strategy
        strategy = CheckOutputStrategy()

        # WHEN check_wal_streaming is called
        server.check_wal_streaming(strategy)

        # THEN the replication slot check was carried out with the server remote_status
        mock_get_replication_slot.assert_called_once_with(
            strategy, mock_remote_status.return_value
        )

    @pytest.mark.parametrize(
        ("pg_remote_status", "streaming_remote_status", "expected_failure"),
        (
            # If all required status is present then there should be no failure
            ({}, {}, None),
            # Monitoring privileges failure
            (
                {"has_monitoring_privileges": False},
                {},
                (
                    "no access to monitoring functions: FAILED (privileges for "
                    "PostgreSQL monitoring functions are required (see documentation))"
                ),
            ),
            # Streaming supported failures
            (
                {},
                {"streaming": False},
                "PostgreSQL streaming (WAL streaming): FAILED",
            ),
            (
                {},
                {
                    "connection_error": "test error",
                    "streaming": False,
                    "streaming_supported": None,
                },
                "PostgreSQL streaming (WAL streaming): FAILED (test error)",
            ),
            # WAL level failure
            (
                {"wal_level": "minimal"},
                {},
                (
                    "wal_level (WAL streaming): FAILED (please set it to a higher level"
                    " than 'minimal')"
                ),
            ),
            # Identity failures
            (
                {"postgres_systemid": "12345678"},
                {},
                (
                    "systemid coherence (WAL streaming): FAILED (is the streaming DSN "
                    "targeting the same server of the PostgreSQL connection string?)"
                ),
            ),
            (
                {},
                {"streaming_systemid": "12345678"},
                (
                    "systemid coherence (WAL streaming): FAILED (is the streaming DSN "
                    "targeting the same server of the PostgreSQL connection string?)"
                ),
            ),
            # Replication slot failures
            (
                {"replication_slot": Mock(restart_lsn=None, active=True)},
                {},
                (
                    "replication slot (WAL streaming): FAILED (slot 'test_slot' not "
                    "initialised: is 'receive-wal' running?)"
                ),
            ),
            (
                {"replication_slot": Mock(restart_lsn="mock_lsn", active=False)},
                {},
                (
                    "replication slot (WAL streaming): FAILED (slot 'test_slot' not "
                    "active: is 'receive-wal' running?)"
                ),
            ),
        ),
    )
    @patch("barman.server.PostgreSQLConnection")
    @patch("barman.server.StreamingConnection")
    @patch("barman.server.Server.get_remote_status")
    def test_check_wal_streaming_with_different_connections(
        self,
        mock_get_remote_status,
        mock_conn,
        mock_streaming_conn,
        pg_remote_status,
        streaming_remote_status,
        expected_failure,
        capsys,
    ):
        # GIVEN a server with a remote status which does not meet any of the
        # requirements for passing WAL streaming checks
        server = build_real_server(
            main_conf={
                "slot_name": "test_slot",
                "streaming_archiver": "on",
                "conninfo": "backup_conninfo",
                "streaming_conninfo": "backup_streaming_conninfo",
                "wal_conninfo": "wal_conninfo",
                "wal_streaming_conninfo": "wal_streaming_conninfo",
            }
        )
        mock_get_remote_status.return_value = {}
        # AND a remote status for the WAL connections which does meet the requirements
        # for passing WAL streaming checks
        mock_conn.return_value.get_remote_status.return_value = {
            "has_monitoring_privileges": True,
            "postgres_systemid": "01234567",
            "replication_slot": Mock(restart_lsn="mock_lsn", active=True),
            "wal_level": "replica",
        }
        mock_streaming_conn.return_value.get_remote_status.return_value = {
            "streaming": True,
            "streaming_supported": True,
            "streaming_systemid": "01234567",
        }

        # AND the specified remote status fields are overridden
        mock_conn.return_value.get_remote_status.return_value.update(pg_remote_status)
        mock_streaming_conn.return_value.get_remote_status.return_value.update(
            streaming_remote_status
        )

        # WHEN check_wal_streaming is called
        server.check_wal_streaming(CheckOutputStrategy())

        # THEN only the expected failure occurs
        out, _err = capsys.readouterr()
        if expected_failure is not None:
            assert out.count("FAILED") == 1
            assert expected_failure in out
        else:
            # OR if no failure was expected, no failures occurred
            assert "FAILED" not in out

    @pytest.mark.parametrize(
        (
            "primary_conninfo",
            "primary_in_recovery",
            "standby_in_recovery",
            "primary_systemid",
            "standby_systemid",
            "expected_msg",
        ),
        (
            # No primary_conninfo so check should always pass
            (None, None, None, None, None, None),
            # primary_conninfo set, primary is primary, standby is standby and
            # both primary and standby have same systemid - should pass
            ("db=primary", False, True, "fake_id", "fake_id", None),
            # Primary is a standby so check should fail
            (
                "db=primary",
                True,
                True,
                "fake_id",
                "fake_id",
                "primary_conninfo should point to a primary server, not a standby",
            ),
            # Standby is a primary so check should fail
            (
                "db=primary",
                False,
                False,
                "fake_id",
                "fake_id",
                "conninfo should point to a standby server if primary_conninfo is set",
            ),
            # systemid values do not match so check should fail
            (
                "db=primary",
                False,
                True,
                "fake_id_primary",
                "fake_id_standby",
                (
                    "primary_conninfo and conninfo should point to primary and "
                    "standby servers which share the same system identifier"
                ),
            ),
        ),
    )
    @patch("barman.server.StandbyPostgreSQLConnection")
    @patch("barman.server.PostgreSQLConnection")
    @patch("barman.server.Server.get_remote_status")
    @patch("barman.server.isinstance", return_value=True)
    def test_check_standby(
        self,
        _mock_is_instance,
        _mock_remote_status,
        _pgconn_mock,
        _standby_pgconn_mock,
        primary_conninfo,
        primary_in_recovery,
        standby_in_recovery,
        primary_systemid,
        standby_systemid,
        expected_msg,
        capsys,
    ):
        """Verify standby-specific postgres checks."""
        # GIVEN a PostgreSQL server with the specified primary_conninfo
        server = build_real_server(main_conf={"primary_conninfo": primary_conninfo})
        strategy = CheckOutputStrategy()
        # AND if there is a primary server it has the specified in_recovery state
        # and systemid
        if primary_conninfo is not None:
            server.postgres.primary.is_in_recovery = primary_in_recovery
            server.postgres.primary.get_systemid.return_value = primary_systemid
        # AND the standby server has the specified in_recovery state and systemid
        server.postgres.is_in_recovery = standby_in_recovery
        server.postgres.get_systemid.return_value = standby_systemid

        # WHEN check_postgres runs
        server.check_postgres(strategy)
        out, _err = capsys.readouterr()

        if expected_msg is not None:
            # THEN if we expected an error we see the expected error
            assert expected_msg in out
            # AND the has_error status of the strategy is True
            assert strategy.has_error is True
        else:
            # OR if we didn't expect an error the has_error status is False
            assert strategy.has_error is False

    def test_check_replication_slot(self, capsys):
        """
        Extension of the check_postgres test.
        Tests the replication_slot check

        :param postgres_mock: mock get_remote_status function
        :param capsys: retrieve output from console
        """
        mock_remote_status = {
            "current_xlog": None,
            "archive_command": "wal to archive",
            "server_txt_version": "9.3.1",
            "data_directory": "/usr/local/postgres",
            "archive_mode": "on",
            "wal_level": "replica",
            "replication_slot_support": False,
            "replication_slot": None,
        }

        # Create server
        server = build_real_server()

        # Case: Postgres version < 9.4
        strategy = CheckOutputStrategy()
        server._check_replication_slot(strategy, mock_remote_status)
        out, err = capsys.readouterr()
        assert "\treplication slot:" not in out

        # Case: correct configuration
        # use a mock as a quick disposable obj
        rep_slot = MagicMock()
        rep_slot.slot_name = "test"
        rep_slot.active = True
        rep_slot.restart_lsn = "aaaBB"
        mock_remote_status = {
            "server_txt_version": "9.4.1",
            "replication_slot_support": True,
            "replication_slot": rep_slot,
        }
        server = build_real_server()
        server.config.streaming_archiver = True
        server.config.slot_name = "test"
        server._check_replication_slot(strategy, mock_remote_status)
        out, err = capsys.readouterr()

        # Everything is ok
        assert "\treplication slot: OK\n" in out

        rep_slot.active = False
        rep_slot.restart_lsn = None
        mock_remote_status = {
            "server_txt_version": "9.4.1",
            "replication_slot_support": True,
            "replication_slot": rep_slot,
        }

        # Replication slot not initialised.
        server = build_real_server()
        server.config.slot_name = "test"
        server.config.streaming_archiver = True
        server._check_replication_slot(strategy, mock_remote_status)
        out, err = capsys.readouterr()
        # Everything is ok
        assert (
            "\treplication slot: FAILED (slot '%s' not initialised: "
            "is 'receive-wal' running?)\n" % server.config.slot_name in out
        )

        rep_slot.reset_mock()
        rep_slot.active = False
        rep_slot.restart_lsn = "Test"
        mock_remote_status = {
            "server_txt_version": "9.4.1",
            "replication_slot_support": True,
            "replication_slot": rep_slot,
        }

        # Replication slot not active.
        server = build_real_server()
        server.config.slot_name = "test"
        server.config.streaming_archiver = True
        server._check_replication_slot(strategy, mock_remote_status)
        out, err = capsys.readouterr()
        # Everything is ok
        assert (
            "\treplication slot: FAILED (slot '%s' not active: "
            "is 'receive-wal' running?)\n" % server.config.slot_name in out
        )

        rep_slot.reset_mock()
        rep_slot.active = False
        rep_slot.restart_lsn = "Test"
        mock_remote_status = {
            "server_txt_version": "PostgreSQL 9.4.1",
            "replication_slot_support": True,
            "replication_slot": rep_slot,
        }

        # Replication slot not active with streaming_archiver off.
        server = build_real_server()
        server.config.slot_name = "test"
        server.config.streaming_archiver = False
        server._check_replication_slot(strategy, mock_remote_status)
        out, err = capsys.readouterr()
        # Everything is ok
        assert (
            "\treplication slot: OK (WARNING: slot '%s' is initialised "
            "but not required by the current config)\n" % server.config.slot_name in out
        )

        rep_slot.reset_mock()
        rep_slot.active = True
        rep_slot.restart_lsn = "Test"
        mock_remote_status = {
            "server_txt_version": "PostgreSQL 9.4.1",
            "replication_slot_support": True,
            "replication_slot": rep_slot,
        }

        # Replication slot not active with streaming_archiver off.
        server = build_real_server()
        server.config.slot_name = "test"
        server.config.streaming_archiver = False
        server._check_replication_slot(strategy, mock_remote_status)
        out, err = capsys.readouterr()
        # Everything is ok
        assert (
            "\treplication slot: OK (WARNING: slot '%s' is active "
            "but not required by the current config)\n" % server.config.slot_name in out
        )

    @patch("barman.server.Server.get_wal_until_next_backup")
    def test_get_wal_info(self, get_wal_mock, tmpdir):
        """
        Basic test for get_wal_info method
        Test the wals per second and total time in seconds values.
        :return:
        """
        # Build a test server with a test path
        server = build_real_server(global_conf={"barman_home": tmpdir.strpath})
        # Mock method get_wal_until_next_backup for returning a list of
        # 3 fake WAL. the first one is the start and stop WAL of the backup
        wal_list = [
            WalFileInfo.from_xlogdb_line(
                "000000010000000000000002\t16777216\t1434450086.53\tNone\n"
            ),
            WalFileInfo.from_xlogdb_line(
                "000000010000000000000003\t16777216\t1434450087.54\tNone\n"
            ),
            WalFileInfo.from_xlogdb_line(
                "000000010000000000000004\t16777216\t1434450088.55\tNone\n"
            ),
        ]
        get_wal_mock.return_value = wal_list
        backup_info = build_test_backup_info(
            server=server, begin_wal=wal_list[0].name, end_wal=wal_list[0].name
        )
        backup_info.save()
        # Evaluate total time in seconds:
        # last_wal_timestamp - first_wal_timestamp
        wal_total_seconds = wal_list[-1].time - wal_list[0].time
        # Evaluate the wals_per_second value:
        # wals_in_backup + wals_until_next_backup / total_time_in_seconds
        wals_per_second = len(wal_list) / wal_total_seconds
        wal_info = server.get_wal_info(backup_info)
        assert wal_info
        assert wal_info["wal_total_seconds"] == wal_total_seconds
        assert wal_info["wals_per_second"] == wals_per_second

    @patch("barman.server.BackupManager.get_previous_backup")
    @patch("barman.server.Server.check")
    @patch("barman.server.Server._make_directories")
    @patch("barman.backup.BackupManager.backup")
    @patch("barman.server.Server.archive_wal")
    @patch("barman.server.ServerBackupLock")
    def test_backup(
        self,
        backup_lock_mock,
        archive_wal_mock,
        backup_mock,
        dir_mock,
        check_mock,
        gpm_mock,
        capsys,
    ):
        """

        :param backup_lock_mock: mock ServerBackupLock
        :param archive_wal_mock: mock archive_wal server method
        :param backup_mock: mock BackupManager.backup
        :param dir_mock: mock _make_directories
        :param check_mock: mock check
        """

        # This is not the first backup
        gpm_mock.return_value = build_test_backup_info()

        # Create server
        server = build_real_server()
        dir_mock.side_effect = OSError()
        server.backup()
        out, err = capsys.readouterr()
        assert "failed to create" in err

        dir_mock.side_effect = None
        server.backup()
        backup_mock.assert_called_once_with(wait=False, wait_timeout=None, name=None)
        archive_wal_mock.assert_called_once_with(verbose=False)

        backup_mock.side_effect = LockFileBusy()
        server.backup()
        out, err = capsys.readouterr()
        assert "Another backup process is running" in err

        backup_mock.side_effect = LockFilePermissionDenied()
        server.backup()
        out, err = capsys.readouterr()
        assert "Permission denied, unable to access" in err

    @patch("barman.server.BackupManager.remove_wal_before_backup")
    @patch("barman.server.BackupManager.get_previous_backup")
    @patch("barman.server.Server.check")
    @patch("barman.server.Server._make_directories")
    @patch("barman.backup.BackupManager.backup")
    @patch("barman.server.Server.archive_wal")
    @patch("barman.server.ServerBackupLock")
    def test_backup_worm_mode_skip(
        self,
        backup_lock_mock,
        archive_wal_mock,
        backup_mock,
        dir_mock,
        check_mock,
        gpm_mock,
        rwbb_mock,
        capsys,
    ):
        """
        Test creating the first backup in the catalog and skipping the removal of
        unused WAL files when :attr:`worm_mode` is enabled

        :param backup_lock_mock: mock ServerBackupLock
        :param archive_wal_mock: mock archive_wal server method
        :param backup_mock: mock BackupManager.backup
        :param dir_mock: mock _make_directories
        :param check_mock: mock check
        :param gpm_mock: mock BackupManager.get_previous_backup
        :param rwbb_mock: mock BackupManager.remove_wal_before_backup
        :param capsys: mock standard output and error
        """
        # This is the first backup
        gpm_mock.return_value = None

        server = build_real_server(
            main_conf={
                "backup_options": BackupOptions.EXCLUSIVE_BACKUP,
                "worm_mode": "on",
            }
        )
        dir_mock.side_effect = None
        server.backup()
        backup_mock.assert_called_once_with(wait=False, wait_timeout=None, name=None)
        archive_wal_mock.assert_called_once_with(verbose=False)
        # Assert that BackupManager.remove_wal_before_backup is not called
        rwbb_mock.assert_not_called()

    @patch("barman.backup.BackupManager.should_keep_backup")
    def test_cannot_delete_keep_backup(self, mock_should_keep_backup, caplog, tmpdir):
        """Verify that we cannot delete backups directly if they have a keep"""
        server = build_real_server({"barman_home": tmpdir.strpath})
        backup_info = build_test_backup_info(
            backup_id="fake_backup_id",
            status=BackupInfo.DONE,
            server=server,
        )
        backup_info.save()

        mock_should_keep_backup.return_value = True

        assert server.delete_backup(backup_info) is False
        assert (
            "Skipping delete of backup %s for server %s as it has a current "
            "keep request. If you really want to delete this backup please remove "
            "the keep and try again."
            % (backup_info.backup_id, server.config.name)
            in caplog.text
        )

    @patch("barman.backup.BackupManager.get_available_backups")
    def test_cannot_delete_backup_due_to_minimum_redundancy(
        self, mock_get_available_backups, caplog, tmpdir
    ):
        """
        Verify that we cannot delete a backup if it does not satisfy the server's
        minimum redundancy policy
        """
        server = build_real_server({"barman_home": tmpdir.strpath})
        server.config.minimum_redundancy = 2
        backup_info = build_test_backup_info(
            backup_id="fake_backup_id",
            status=BackupInfo.DONE,
            server=server,
        )
        backup_info.save()

        mock_get_available_backups.return_value = {backup_info.backup_id: backup_info}

        assert server.delete_backup(backup_info) is False
        assert (
            "Skipping delete of backup %s for server %s due to minimum redundancy "
            "requirements (minimum redundancy = 2, current redundancy = 1)"
            % (backup_info.backup_id, server.config.name)
            in caplog.text
        )

    @patch("barman.server.Server.perform_delete_backup")
    @patch("barman.backup.BackupManager.get_available_backups")
    def test_can_delete_backup_due_to_minimum_redundancy_and_being_incremental(
        self, mock_get_available_backups, mock_perform_delete, caplog, tmpdir
    ):
        """
        Verify that we can delete a backup when it is an incremental backup even if it
        does not satisfy the server's minimum redundancy policy.
        """
        server = build_real_server({"barman_home": tmpdir.strpath})
        server.config.minimum_redundancy = 2

        backup_info = build_test_backup_info(
            backup_id="full_backup_id",
            status=BackupInfo.DONE,
            server=server,
            mode="postgres",
        )

        backup_info_ch = build_test_backup_info(
            backup_id="child_backup_id",
            status=BackupInfo.DONE,
            server=server,
            mode="postgres",
            parent_backup_id="full_backup_id",
        )

        mock_get_available_backups.return_value = {
            backup_info.backup_id: backup_info,
            backup_info_ch.backup_id: backup_info_ch,
        }
        mock_perform_delete.return_value = True
        # Test we CAN delete an incremental backup
        res = server.delete_backup(backup_info_ch)
        mock_perform_delete.assert_called_once_with(backup_info_ch)
        assert res is True

        # Test we CANNOT delete a full backup
        mock_perform_delete.reset_mock()
        res = server.delete_backup(backup_info)
        mock_perform_delete.assert_not_called()
        assert res is not True
        assert "Skipping delete of backup full_backup_id for server main" in caplog.text

    @patch("barman.server.BackupManager.delete_backup")
    @patch("barman.backup.BackupManager.get_available_backups")
    def test_delete_running_backup(
        self, get_available_backups, delete_mock, tmpdir, capsys
    ):
        """
        Simple test for the deletion of a running backup.
        We want to test the behaviour of the server.delete_backup method
        when invoked on a running backup
        """
        # Test the removal of a running backup
        server = build_real_server({"barman_home": tmpdir.strpath})
        backup_info = build_test_backup_info(
            status=BackupInfo.DONE, server_name=server.config.name
        )
        get_available_backups.return_value = {backup_info.backup_id: backup_info}
        with ServerBackupLock(tmpdir.strpath, server.config.name):
            server.delete_backup(backup_info)
            out, err = capsys.readouterr()
            assert (
                "Another process in running on server %s. Impossible to delete the backup."
                % server.config.name
                in err
            )

        # Test the removal of a backup not running
        server.delete_backup(backup_info)
        delete_mock.assert_called_with(backup_info)

    def test_delete_backup_with_children(self, tmpdir):
        """
        Test that a parent backup is deleted along with its descendants
        """
        server = build_real_server({"barman_home": tmpdir.strpath})
        server.backup_manager.delete_backup = Mock()

        # This test works with the following backup tree structure:
        #            root
        #             |
        #      -----------------
        #     |                 |
        #   child1            child2
        #    |                  |
        #    |                child2.1
        # child1.1 child1.2

        # Mounts the tree. key = backup_id, value = tuple(parent_id, children_ids)
        backup_tree = {
            "root": (None, ["child1", "child2"]),
            "child1": ("root", ["child1.1", "child1.2"]),
            "child1.1": ("child1", None),
            "child1.2": ("child1", None),
            "child2": ("root", ["child2.1"]),
            "child2.1": ("child2", None),
        }
        for backup_id, attributes in backup_tree.items():
            backup_info_object = build_test_backup_info(
                backup_id=backup_id,
                server=server,
                parent_backup_id=attributes[0],
                children_backup_ids=attributes[1],
            )
            backup_info_object.save()
            backup_tree[backup_id] = backup_info_object

        # Test 1: deleting the root backup should also delete all its children
        root_backup = backup_tree["root"]
        server.delete_backup(root_backup)
        # assert that the backup manager mock received the expected backups for deletion
        manager_delete_calls = server.backup_manager.delete_backup.call_args_list
        to_delete = ["child1.1", "child1.2", "child1", "child2.1", "child2", "root"]
        for n_call, call_obj in enumerate(manager_delete_calls):
            assert call_obj.args[0].backup_id == to_delete[n_call]

        # Test 2: deleting a leaf backup should only delete that one
        server.backup_manager.delete_backup.reset_mock()
        leaf_backup = backup_tree["child2.1"]
        server.delete_backup(leaf_backup)
        server.backup_manager.delete_backup.assert_called_once_with(leaf_backup)

        # We could have additional tests with other backups in different positions in the tree
        # but then we would essentially be testing the tree-walk algorithm instead.
        # This test only ensures that children are being deleted along with the parent when they exist

    @patch("subprocess.Popen")
    def test_archive_wal_lock_acquisition(self, subprocess_mock, tmpdir, capsys):
        """
        Basic test for archive-wal lock acquisition
        """
        server = build_real_server({"barman_home": tmpdir.strpath})

        with ServerWalArchiveLock(tmpdir.strpath, server.config.name):
            server.archive_wal()
            out, err = capsys.readouterr()
            assert (
                "Another archive-wal process is already running "
                "on server %s. Skipping to the next server" % server.config.name
            ) in out

    @patch("subprocess.Popen")
    def test_cron_lock_acquisition(self, subprocess_mock, tmpdir, capsys, caplog):
        """
        Basic test for cron process lock acquisition
        """
        # See all logs
        caplog.set_level(0)

        server = build_real_server({"barman_home": tmpdir.strpath})

        # Basic cron lock acquisition
        with ServerCronLock(tmpdir.strpath, server.config.name):
            server.cron(wals=True, retention_policies=False)
            out, err = capsys.readouterr()
            assert (
                "Another cron process is already running on server %s. "
                "Skipping to the next server\n" % server.config.name
            ) in out

        # Lock acquisition for archive-wal
        with ServerWalArchiveLock(tmpdir.strpath, server.config.name):
            server.cron(wals=True, retention_policies=False)
            out, err = capsys.readouterr()
            assert (
                "Another archive-wal process is already running "
                "on server %s. Skipping to the next server" % server.config.name
            ) in out
        # Lock acquisition for receive-wal
        with ServerWalArchiveLock(tmpdir.strpath, server.config.name):
            with ServerWalReceiveLock(tmpdir.strpath, server.config.name):
                # force the streaming_archiver to True for this test
                server.config.streaming_archiver = True
                server.cron(wals=True, retention_policies=False)
                assert (
                    "Another STREAMING ARCHIVER process is running for "
                    "server %s" % server.config.name
                ) in caplog.text

    @patch("barman.server.ProcessManager")
    def test_cron_stops_receive_wal_when_inactive(self, pm_mock, tmpdir, capsys):
        """
        Inactive servers must have their background receive-wal subprocess
        terminated by cron, and no other cron work must be performed.
        """
        # GIVEN an inactive server with a running receive-wal subprocess
        server = build_real_server({"barman_home": tmpdir.strpath})
        server.config.active = False
        pid = 1234
        task = "receive-wal"
        pm_mock.return_value.list.return_value = [
            ProcessInfo(pid, server.config.name, task)
        ]
        pm_mock.return_value.kill.return_value = True
        server.backup_manager = MagicMock()

        # WHEN cron runs
        with (
            patch.object(server, "cron_archive_wal") as archive_mock,
            patch.object(server, "background_receive_wal") as bg_receive_mock,
            patch.object(server, "cron_check_backup") as check_mock,
            patch.object(server, "sync_cron") as sync_mock,
        ):
            server.cron(wals=True, retention_policies=True)

        # THEN the receive-wal subprocess is stopped with an explicit log line
        out, _ = capsys.readouterr()
        assert (
            "Server '%s' is inactive: stopping receive-wal subprocess"
            % server.config.name
        ) in out
        assert ("Stopped process %s(%s)" % (task, pid)) in out
        pm_mock.return_value.list.assert_any_call("receive-wal")
        # AND no other cron work runs for the inactive server
        archive_mock.assert_not_called()
        bg_receive_mock.assert_not_called()
        check_mock.assert_not_called()
        sync_mock.assert_not_called()
        server.backup_manager.cron_retention_policy.assert_not_called()

    @patch("barman.server.ProcessManager")
    def test_kill(self, pm_mock, capsys):
        server = build_real_server()

        # Empty process list, the process is not running
        task_name = "test_task"
        process_list = []
        pm_mock.return_value.list.return_value = process_list
        pm_mock.return_value.kill.return_value = True
        server.kill(task_name)
        out, err = capsys.readouterr()
        assert (
            "Termination of %s failed: no such process for server %s"
            % (task_name, server.config.name)
        ) in err

        # Successful kill
        pid = 1234
        process_list.append(ProcessInfo(pid, server.config.name, task_name))
        pm_mock.return_value.list.return_value = process_list
        pm_mock.return_value.kill.return_value = True
        server.kill("test_task")
        out, err = capsys.readouterr()
        assert ("Stopped process %s(%s)" % (task_name, pid)) in out

        # The process don't terminate
        pm_mock.return_value.kill.return_value = False
        server.kill("test_task")
        out, err = capsys.readouterr()
        assert ("ERROR: Cannot terminate process %s(%s)" % (task_name, pid)) in err

    @patch("os.listdir")
    @patch("os.path.isdir")
    def test_check_archiver_errors(self, isdir_mock, listdir_mock):
        server = build_real_server()
        check_strategy = MagicMock()

        # There is no error file
        check_strategy.reset_mock()
        listdir_mock.return_value = []
        server.check_archiver_errors(check_strategy)
        check_strategy.result.assert_called_with("main", True, hint=None)

        # There is one duplicate file
        check_strategy.reset_mock()
        listdir_mock.return_value = ["testing.duplicate"]
        server.check_archiver_errors(check_strategy)
        check_strategy.result.assert_called_with(
            "main",
            False,
            hint="duplicates: 1",
        )

        # There is one unknown file
        check_strategy.reset_mock()
        listdir_mock.return_value = ["testing.unknown"]
        server.check_archiver_errors(check_strategy)
        check_strategy.result.assert_called_with(
            "main",
            False,
            hint="unknown: 1",
        )

        # There is one not relevant file
        check_strategy.reset_mock()
        listdir_mock.return_value = ["testing.error"]
        server.check_archiver_errors(check_strategy)
        check_strategy.result.assert_called_with(
            "main",
            False,
            hint="not relevant: 1",
        )

        # There is one extraneous file
        check_strategy.reset_mock()
        listdir_mock.return_value = ["testing.wrongextension"]
        server.check_archiver_errors(check_strategy)
        check_strategy.result.assert_called_with(
            "main", False, hint="unknown failure: 1"
        )

    def test_switch_wal(self, capsys):
        server = build_real_server()

        server.postgres = MagicMock()
        server.postgres.switch_wal.return_value = "000000010000000000000001"
        server.switch_wal(force=False)
        out, err = capsys.readouterr()
        assert (
            "The WAL file 000000010000000000000001 has been closed "
            "on server 'main'" in out
        )
        assert server.postgres.checkpoint.called is False

        server.postgres.reset_mock()
        server.postgres.switch_wal.return_value = "000000010000000000000001"
        server.switch_wal(force=True)

        out, err = capsys.readouterr()
        assert (
            "The WAL file 000000010000000000000001 has been closed "
            "on server 'main'" in out
        )
        assert server.postgres.checkpoint.called is True
        server.postgres.reset_mock()
        server.postgres.switch_wal.return_value = ""

        server.switch_wal(force=False)

        out, err = capsys.readouterr()
        assert "No switch required for server 'main'" in out
        assert server.postgres.checkpoint.called is False

    @patch("barman.server.Server._is_xlogdb_empty", return_value=True)
    @patch("barman.server.Server.get_last_backup_id", return_value=None)
    @patch("barman.server.Server.archive_wal")
    @patch("barman.server.Server.switch_wal")
    @patch("barman.server.Server._check_wal_queue")
    def test_check_archive(
        self,
        mock_check_wal_queue,
        mock_switch_wal,
        mock_archive_wal,
        mock_get_last_backup,
        mock_is_xlogdb_empty,
        tmpdir,
    ):
        """
        Test the check_archive method.

        The defaults of this test make every check fail. In every case we modify
        a different piece of the logic which makes it succeed. When the check fails
        the ``strategy.result`` method is called, that's how we identify it here.
        """
        # Setup temp a server
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "check_timeout": 60,
                "wals_directory": tmpdir.mkdir("wals").strpath,
                "incoming_wals_directory": tmpdir.mkdir("incoming").strpath,
                "streaming_wals_directory": tmpdir.mkdir("streaming").strpath,
            },
        )
        server.postgres = None

        # Case 1: The defaults of this test makes every check fail, so this first case
        # should not succeed
        mock_strategy = Mock()
        server.check_archive(mock_strategy)
        mock_strategy.result.assert_called_once_with(
            server.config.name,
            False,
            hint="please make sure WAL shipping is setup",
        )
        mock_check_wal_queue.assert_has_calls(
            [
                mock.call(mock_strategy, "incoming", "archiver"),
                mock.call(mock_strategy, "streaming", "streaming_archiver"),
            ]
        )

        # Reset mocks for the next case
        mock_check_wal_queue.reset_mock()

        # Case 2: xlogdb is not empty, then it succeeds
        mock_is_xlogdb_empty.return_value = False
        mock_strategy = Mock()
        server.check_archive(mock_strategy)
        mock_strategy.result.assert_not_called()
        mock_check_wal_queue.assert_has_calls(
            [
                mock.call(mock_strategy, "incoming", "archiver"),
                mock.call(mock_strategy, "streaming", "streaming_archiver"),
            ]
        )
        # Reset mocks for the next case
        mock_is_xlogdb_empty.return_value = True
        mock_check_wal_queue.reset_mock()

        # Case 3: xlogdb is empty, but there is a backup in WAITING_FOR_WALS
        # so it succeeds
        mock_get_last_backup.return_value = "last_backup_id"
        mock_strategy = Mock()
        server.check_archive(mock_strategy)
        mock_strategy.result.assert_not_called()
        mock_check_wal_queue.assert_has_calls(
            [
                mock.call(mock_strategy, "incoming", "archiver"),
                mock.call(mock_strategy, "streaming", "streaming_archiver"),
            ]
        )

        # Reset mocks for the next case
        mock_get_last_backup.return_value = None
        mock_check_wal_queue.reset_mock()
        mock_archive_wal.reset_mock()

        # Case 4: xlogdb empty, no last backup, but incoming/streaming directories
        # might have files, so tries to archive such files and succeeds if successful
        mock_is_xlogdb_empty.side_effect = [True, False]
        mock_strategy = Mock()
        server.check_archive(mock_strategy)
        mock_archive_wal.assert_called_once_with(verbose=False)
        mock_strategy.result.assert_not_called()
        mock_check_wal_queue.assert_has_calls(
            [
                mock.call(mock_strategy, "incoming", "archiver"),
                mock.call(mock_strategy, "streaming", "streaming_archiver"),
            ]
        )

        # Reset mocks for the next case
        mock_is_xlogdb_empty.return_value = True
        mock_archive_wal.reset_mock()
        mock_check_wal_queue.reset_mock()

        # Case 5: xlogdb empty, no last backup, no files in incoming/streaming
        # directories, so it tries running switch-wal
        mock_is_xlogdb_empty.side_effect = [True, True, False]
        server.postgres = Mock()
        mock_strategy = Mock()
        server.check_archive(mock_strategy)
        mock_switch_wal.assert_called_once_with(
            force=False, archive=True, archive_timeout=20
        )
        mock_strategy.result.assert_not_called()
        mock_check_wal_queue.assert_has_calls(
            [
                mock.call(mock_strategy, "incoming", "archiver"),
                mock.call(mock_strategy, "streaming", "streaming_archiver"),
            ]
        )

    @pytest.mark.parametrize(
        "icoming_name, archiver_name",
        [
            ["incoming", "archiver"],
            ["streaming", "streaming_archiver"],
        ],
    )
    def test_incoming_thresholds(self, icoming_name, archiver_name, tmpdir):
        """
        Test the check_archive method thresholds
        """
        # Setup temp dir and server
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "wals_directory": tmpdir.mkdir("wals").strpath,
                "%s_wals_directory" % icoming_name: tmpdir.mkdir(icoming_name).strpath,
            },
        )

        # Make sure the test has configured correctly
        incoming_dir_setting = "%s_wals_directory" % icoming_name
        incoming_dir = getattr(server.config, incoming_dir_setting)
        assert incoming_dir

        # Create some content in the fake xlog.db to avoid triggering
        # empty xlogdb errors
        with open(server.xlogdb_file_path, "a") as fxlogdb:
            # write something
            fxlogdb.write("00000000000000000000")

        # Utility function to generate fake WALs
        def write_wal(target_dir, wal_number, partial=False):
            wal_name = "%s/0000000000000000%08d" % (target_dir, wal_number)
            if partial:
                wal_name += ".partial"
            with open(wal_name, "w") as wal_file:
                wal_file.write("fake WAL %s" % wal_number)

        # Case one, queue below the threshold

        # Enable the archiver we are checking and put max_incoming_wals_queue
        # files inside the directory
        setattr(server.config, archiver_name, True)
        server.config.max_incoming_wals_queue = 2
        # Fill the incoming dir to the threshold limit, we leave out the wal 0
        # to add it in a further test
        for x in range(1, server.config.max_incoming_wals_queue + 1):
            write_wal(incoming_dir, x)
        # If streaming, add a fake .partial file
        if icoming_name == "streaming":
            write_wal(
                incoming_dir, server.config.max_incoming_wals_queue + 1, partial=True
            )

        # Expect this to succeed
        strategy = CheckStrategy()
        server.check_archive(strategy)
        assert not strategy.has_error
        assert len(strategy.check_result) == 0

        # Case two, queue over the threshold

        # Add one more file to go over the threshold
        write_wal(incoming_dir, 0)
        # Expect this to fail, but with not critical errors
        strategy = CheckStrategy()
        server.check_archive(strategy)
        # Errors are not critical
        assert strategy.has_error is False
        assert len(strategy.check_result) == 1
        assert strategy.check_result[0].check == ("%s WALs directory" % icoming_name)
        assert strategy.check_result[0].status is False

        # Case three, disable the archiver and clean the incoming

        # Disable the archiver and clean the incoming dir
        setattr(server.config, archiver_name, False)
        for wal_file in os.listdir(incoming_dir):
            os.remove(os.path.join(incoming_dir, wal_file))

        # If streaming, add a fake .partial file
        if icoming_name == "streaming":
            write_wal(incoming_dir, 1, partial=True)

        # Expect this to succeed
        strategy = CheckStrategy()
        server.check_archive(strategy)
        assert not strategy.has_error
        assert len(strategy.check_result) == 0

        # Case four, disable the archiver an add something inside the
        # incoming directory. expect the check to fail

        # Disable the streaming archiver and add something inside the dir
        setattr(server.config, archiver_name, False)
        write_wal(incoming_dir, 0)
        # Expect this to fail, but with not critical errors
        strategy = CheckStrategy()
        server.check_archive(strategy)
        # Errors are not critical
        assert not strategy.has_error
        assert len(strategy.check_result) == 1
        assert strategy.check_result[0].check == ("empty %s directory" % icoming_name)
        assert strategy.check_result[0].status is False

    @pytest.mark.parametrize(
        "incoming_name, archiver_name",
        [
            ["incoming", "archiver"],
            ["streaming", "streaming_archiver"],
        ],
    )
    def test_check_wal_queue_ignores_partial(
        self, incoming_name, archiver_name, tmpdir
    ):
        """
        Verify that ``.partial`` files are not counted towards the WAL queue
        size in either the ``incoming`` or the ``streaming`` directory.

        This is a regression test for the case where the queue size was
        computed by counting every non-``.tmp`` file and then subtracting
        one for the ``streaming`` directory to compensate for the
        ``.partial`` file. That logic produced an off-by-one whenever no
        ``.partial`` file was actually present (for example when archiving
        through ``archive_command`` or when the WAL receiver is not
        running).
        """
        # GIVEN a server with an empty WAL queue directory
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "wals_directory": tmpdir.mkdir("wals").strpath,
                "%s_wals_directory" % incoming_name: tmpdir.mkdir(
                    incoming_name
                ).strpath,
            },
        )
        incoming_dir = getattr(server.config, "%s_wals_directory" % incoming_name)

        # AND a non-empty xlog.db so the empty-xlogdb check does not fire
        with open(server.xlogdb_file_path, "a") as fxlogdb:
            fxlogdb.write("00000000000000000000")

        # AND the relevant archiver is enabled with a known threshold
        setattr(server.config, archiver_name, True)
        server.config.max_incoming_wals_queue = 2

        def write_wal(wal_number, suffix=""):
            wal_name = "%s/0000000000000000%08d%s" % (
                incoming_dir,
                wal_number,
                suffix,
            )
            with open(wal_name, "w") as wal_file:
                wal_file.write("fake WAL %s" % wal_number)

        # WHEN the queue contains exactly ``max_incoming_wals_queue`` real
        # WALs and no ``.partial`` file
        for x in range(1, server.config.max_incoming_wals_queue + 1):
            write_wal(x)

        # THEN the check passes
        strategy = CheckStrategy()
        server.check_archive(strategy)
        assert not strategy.has_error
        assert len(strategy.check_result) == 0

        # WHEN one extra real WAL pushes the count above the threshold,
        # still with no ``.partial`` file present (the previously-broken
        # case for the ``streaming`` directory, where the count used to be
        # artificially decremented by one to compensate for an assumed
        # ``.partial`` file, masking the real backlog)
        write_wal(0)

        # THEN the check fails with the expected non-critical error
        strategy = CheckStrategy()
        server.check_archive(strategy)
        assert strategy.has_error is False
        assert len(strategy.check_result) == 1
        assert strategy.check_result[0].check == ("%s WALs directory" % incoming_name)
        assert strategy.check_result[0].status is False

        # WHEN a ``.partial`` and a ``.tmp`` file are also present
        write_wal(100, suffix=".partial")
        write_wal(101, suffix=".tmp")

        # THEN they are both ignored and the result is unchanged: still
        # exactly one failure for the WALs directory check
        strategy = CheckStrategy()
        server.check_archive(strategy)
        assert strategy.has_error is False
        assert len(strategy.check_result) == 1
        assert strategy.check_result[0].check == ("%s WALs directory" % incoming_name)
        assert strategy.check_result[0].status is False

    def test_replication_status(self, capsys):
        """
        Test management of pg_stat_archiver view output

        :param MagicMock connect_mock: mock the database connection
        :param capsys: retrieve output from console

        """

        # Build a fake get_replication_stats record
        replication_stats_data = dict(
            pid=93275,
            usesysid=10,
            usename="postgres",
            application_name="replica",
            client_addr=None,
            client_hostname=None,
            client_port=-1,
            slot_name=None,
            backend_start=datetime.datetime(
                2016, 5, 6, 9, 29, 20, 98534, tzinfo=FixedOffsetTimezone(offset=120)
            ),
            backend_xmin="940",
            state="streaming",
            sent_lsn="0/3005FF0",
            write_lsn="0/3005FF0",
            flush_lsn="0/3005FF0",
            replay_lsn="0/3005FF0",
            current_lsn="0/3005FF0",
            sync_priority=0,
            sync_state="async",
        )
        replication_stats_class = namedtuple("Record", replication_stats_data.keys())
        replication_stats_record = replication_stats_class(**replication_stats_data)

        # Prepare the server
        server = build_real_server(
            main_conf={
                "archiver": "on",
                # Silence the warning for default backup strategy
                "backup_options": "exclusive_backup",
            }
        )
        server.postgres = MagicMock()
        server.postgres.get_replication_stats.return_value = [replication_stats_record]
        server.postgres.current_xlog_location = "AB/CDEF1234"

        # Execute the test (ALL)
        server.postgres.reset_mock()
        server.replication_status("all")
        out, err = capsys.readouterr()
        assert err == ""
        server.postgres.get_replication_stats.assert_called_once_with(
            PostgreSQLConnection.ANY_STREAMING_CLIENT
        )

        # Execute the test (WALSTREAMER)
        server.postgres.reset_mock()
        server.replication_status("wal-streamer")
        out, err = capsys.readouterr()
        assert err == ""
        server.postgres.get_replication_stats.assert_called_once_with(
            PostgreSQLConnection.WALSTREAMER
        )

        # Execute the test (failure: PostgreSQL too old)
        server.postgres.reset_mock()
        server.postgres.get_replication_stats.side_effect = PostgresUnsupportedFeature(
            "9.1"
        )
        server.replication_status("all")
        out, err = capsys.readouterr()
        assert "Requires PostgreSQL 9.1 or higher" in out
        assert err == ""
        server.postgres.get_replication_stats.assert_called_once_with(
            PostgreSQLConnection.ANY_STREAMING_CLIENT
        )

        # Execute the test (failure: superuser required)
        server.postgres.reset_mock()
        server.postgres.get_replication_stats.side_effect = PostgresSuperuserRequired
        server.replication_status("all")
        out, err = capsys.readouterr()
        assert "Requires superuser rights" in out
        assert err == ""
        server.postgres.get_replication_stats.assert_called_once_with(
            PostgreSQLConnection.ANY_STREAMING_CLIENT
        )

        # Test output reaction to missing attributes
        del replication_stats_data["slot_name"]
        server.postgres.reset_mock()
        server.replication_status("all")
        out, err = capsys.readouterr()
        assert "Replication slot" not in out

    def test_timeline_has_children(self, tmpdir):
        """
        Test for the timeline_has_children
        """
        server = build_real_server({"barman_home": tmpdir.strpath})
        tmpdir.join("main/wals").ensure(dir=True)

        # Write two history files
        history_2 = server.wal_storage.get_full_path("00000002.history")
        with open(history_2, "w") as fp:
            fp.write('1\t2/83000168\tat restore point "myrp"\n')

        history_3 = server.wal_storage.get_full_path("00000003.history")
        with open(history_3, "w") as fp:
            fp.write('1\t2/83000168\tat restore point "myrp"\n')

        history_4 = server.wal_storage.get_full_path("00000004.history")
        with open(history_4, "w") as fp:
            fp.write('1\t2/83000168\tat restore point "myrp"\n')
            fp.write("2\t2/84000268\tunknown\n")

        # Check that the first timeline has children but the
        # others have not
        assert len(server.get_children_timelines(1)) == 3
        assert len(server.get_children_timelines(2)) == 1
        assert len(server.get_children_timelines(3)) == 0
        assert len(server.get_children_timelines(4)) == 0

    @patch("barman.server.Server.use_wal_cloud_storage", new_callable=lambda: False)
    def test_xlogdb_directory_no_cloud_storage(self, mock_use_wal_cloud_storage):
        """
        Test the xlogdb_directory server property when not using cloud storage
        """
        # When not using cloud storage, it should return config.xlogdb_directory
        server = build_real_server()
        assert server.xlogdb_directory == server.config.xlogdb_directory

    @patch("barman.server.Server.use_wal_cloud_storage", new_callable=lambda: True)
    def test_xlogdb_directory_cloud_storage_custom_path(
        self, mock_use_wal_cloud_storage, tmpdir
    ):
        """
        Test the xlogdb_directory server property when using cloud storage with custom xlogdb_directory
        """
        # When using cloud storage but xlogdb_directory is custom (not under wals_directory)
        custom_xlogdb = tmpdir.mkdir("custom_xlogdb").strpath
        server = build_real_server(
            main_conf={
                "wals_directory": tmpdir.mkdir("wals").strpath,
                "xlogdb_directory": custom_xlogdb,
            }
        )
        assert server.xlogdb_directory == custom_xlogdb

    @patch("barman.server.Server.use_wal_cloud_storage", new_callable=lambda: True)
    def test_xlogdb_directory_cloud_storage_default_path(
        self, mock_use_wal_cloud_storage, tmpdir
    ):
        """
        Test the xlogdb_directory server property when using cloud storage with default xlogdb_directory
        """
        # When using cloud storage and xlogdb_directory is under wals_directory
        # it should return meta_directory instead
        wals_dir = tmpdir.mkdir("wals").strpath
        server = build_real_server(
            main_conf={
                "wals_directory": wals_dir,
                "xlogdb_directory": wals_dir + "/xlogdb",
            }
        )
        assert server.xlogdb_directory == server.meta_directory

    def test_xlogdb_file_name(self):
        """
        Test the xlogdb_file_name server property
        """
        # It's the pattern {servername}-xlog.db
        server = build_real_server()
        assert server.xlogdb_file_name == "%s-xlog.db" % server.config.name

    def test_xlogdb_file_path(self):
        """
        Test the xlogdb_file_path server property
        """
        server = build_real_server()

        # It should be a combination of xlogdb_directory and xlogdb_file_name
        with patch.object(
            Server, "xlogdb_directory", new_callable=PropertyMock
        ) as xlogdb_dir_mock:
            with patch.object(
                Server, "xlogdb_file_name", new_callable=PropertyMock
            ) as xlogdb_name_mock:
                xlogdb_dir_mock.return_value = "/custom/global/xlogdb_directory"
                xlogdb_name_mock.return_value = "servername_xlog.db"
                assert (
                    server.xlogdb_file_path
                    == "/custom/global/xlogdb_directory/servername_xlog.db"
                )

    def test_create_physical_repslot(self, capsys):
        """
        Test the 'create_physical_repslot' method of the Postgres
        class
        """

        # No operation if there is no streaming connection
        server = build_real_server()
        server.streaming = None
        assert server.create_physical_repslot() is None

        # No operation if the slot name is empty
        server.streaming = MagicMock()
        server.config.slot_name = None
        server.streaming.server_version = 90400
        assert server.create_physical_repslot() is None

        # If there is a streaming connection and the replication
        # slot is defined, then the replication slot should be
        # created
        server.config.slot_name = "test_repslot"
        server.streaming.server_version = 90400
        server.create_physical_repslot()
        create_physical_repslot = server.streaming.create_physical_repslot
        create_physical_repslot.assert_called_with("test_repslot")

        # If the replication slot was already created
        # check that underlying the exception is correctly managed
        create_physical_repslot.side_effect = PostgresDuplicateReplicationSlot
        server.create_physical_repslot()
        create_physical_repslot.assert_called_with("test_repslot")
        out, err = capsys.readouterr()
        assert "Replication slot 'test_repslot' already exists" in err

        # If the replication slot was already created but duplicates are ignored
        # check that no error is reported
        create_physical_repslot.side_effect = PostgresDuplicateReplicationSlot
        server.create_physical_repslot(ignore_duplicate=True)
        create_physical_repslot.assert_called_with("test_repslot")
        out, err = capsys.readouterr()
        assert "Replication slot 'test_repslot' already exists and --if-not-exists was "
        "specified. Skipping creation" in out
        assert not err

        # Test the method failure if the replication slots
        # on the server are all taken
        create_physical_repslot.side_effect = PostgresReplicationSlotsFull
        server.create_physical_repslot()
        create_physical_repslot.assert_called_with("test_repslot")
        out, err = capsys.readouterr()
        assert "All replication slots for server 'main' are in use\n" in err

    def test_drop_repslot(self, capsys):
        """
        Test the 'drop_repslot' method of the Postgres
        class
        """

        # No operation if there is no streaming connection
        server = build_real_server()
        server.streaming = None
        assert server.drop_repslot() is None

        # No operation if the slot name is empty
        server.streaming = MagicMock()
        server.config.slot_name = None
        server.streaming.server_version = 90400
        assert server.drop_repslot() is None

        # If there is a streaming connection and the replication
        # slot is defined, then the replication slot should be
        # created
        server.config.slot_name = "test_repslot"
        server.streaming.server_version = 90400
        server.drop_repslot()
        drop_repslot = server.streaming.drop_repslot
        drop_repslot.assert_called_with("test_repslot")

        # If the replication slot doesn't exist
        # check that the underlying exception is correctly managed
        drop_repslot.side_effect = PostgresInvalidReplicationSlot
        server.drop_repslot()
        drop_repslot.assert_called_with("test_repslot")
        out, err = capsys.readouterr()
        assert "Replication slot 'test_repslot' does not exist" in err

    @pytest.mark.parametrize(
        ("remote_status", "expected_failure"),
        (
            # If all required status is present then there should be no failure
            ({}, None),
            # Monitoring privileges failure
            (
                {"has_monitoring_privileges": False},
                "Check 'no access to monitoring functions' failed for server 'main'",
            ),
            # Streaming supported failures
            (
                {"streaming": False},
                "Check 'PostgreSQL streaming (WAL streaming)' failed for server 'main'",
            ),
            (
                {
                    "connection_error": "test error",
                    "streaming": False,
                    "streaming_supported": None,
                },
                "Check 'PostgreSQL streaming (WAL streaming)' failed for server 'main'",
            ),
            # WAL level failure
            (
                {"wal_level": "minimal"},
                "Check 'wal_level (WAL streaming)' failed for server 'main'",
            ),
            # Identity failures
            (
                {"postgres_systemid": "12345678"},
                "Check 'systemid coherence (WAL streaming)' failed for server 'main'",
            ),
            (
                {"streaming_systemid": "12345678"},
                "Check 'systemid coherence (WAL streaming)' failed for server 'main'",
            ),
        ),
    )
    @patch("barman.wal_archiver.StreamingWalArchiver.receive_wal")
    @patch("barman.server.Server.get_remote_status")
    def test_receive_wal_checks(
        self,
        mock_remote_status,
        mock_receive_wal,
        remote_status,
        expected_failure,
        caplog,
        tmpdir,
    ):
        """
        Verify that receive-wal performs preflight checks.
        """
        # GIVEN a server configured for streaming archiving
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "streaming_archiver": "on",
            },
        )
        # AND a remote_status
        mock_remote_status.return_value = {
            "has_monitoring_privileges": True,
            "postgres_systemid": "01234567",
            "replication_slot": Mock(restart_lsn="mock_lsn", active=True),
            "streaming": True,
            "streaming_supported": True,
            "streaming_systemid": "01234567",
            "wal_level": "replica",
        }
        mock_remote_status.return_value.update(remote_status)

        # WHEN receive_wal is called
        server.receive_wal()

        # THEN if we expected the checks to pass, receive_wal was called on the archiver
        if expected_failure is None:
            mock_receive_wal.assert_called_once()
        else:
            # AND if we expected the checks to fail, the failing check is logged to file
            assert expected_failure in caplog.text
            # AND the impossible to start WAL streaming message is logged
            assert "Impossible to start WAL streaming" in caplog.text
            # AND receive_wal was not called on the archiver
            mock_receive_wal.assert_not_called()

    @pytest.mark.parametrize(
        ("lock_error", "backup_status", "manager_result", "manager_called", "expected"),
        [
            (None, BackupInfo.DONE, True, True, True),
            (None, BackupInfo.STARTED, False, True, False),
            (LockFileBusy(), BackupInfo.DONE, True, False, False),
            (LockFilePermissionDenied(), BackupInfo.DONE, True, False, False),
            (None, BackupInfo.FAILED, True, False, False),
        ],
    )
    @patch("barman.server.ServerBackupIdLock")
    def test_check_backup_return_value(
        self,
        mock_lock,
        lock_error,
        backup_status,
        manager_result,
        manager_called,
        expected,
        tmpdir,
    ):
        """
        Verify that check_backup reports whether the check was performed.
        """
        # GIVEN a server and a backup in the given status
        server = build_real_server(
            global_conf={"barman_home": tmpdir.mkdir("home").strpath},
        )
        # AND a backup manager which reports whether it checked the backup
        server.backup_manager.check_backup = MagicMock(return_value=manager_result)
        backup_info = build_test_backup_info(server=server, status=backup_status)
        # AND the backup lock may fail to be acquired
        if lock_error is not None:
            mock_lock.side_effect = lock_error

        # WHEN check_backup is called
        result = server.check_backup(backup_info)

        # THEN it returns whether the check was performed
        assert result is expected
        # AND the backup manager is only asked to check when the lock is acquired
        # and the backup has not failed
        assert server.backup_manager.check_backup.called is manager_called

    @patch("barman.infofile.BackupInfo.save")
    @patch("os.path.exists")
    def test_check_backup(
        self, mock_exists, backup_info_save, tmpdir, capsys, orig_exists=os.path.exists
    ):
        """
        Test the check_backup method
        """

        # Prepare a mock implementation of os.path.exists
        available_wals = []

        def mock_os_path_exist(file_name):
            return orig_exists(file_name) or file_name in available_wals

        mock_exists.side_effect = mock_os_path_exist

        timeline_info = {}
        server = build_real_server(
            global_conf={
                "barman_home": tmpdir.mkdir("home").strpath,
            },
        )
        server.backup_manager.get_latest_archived_wals_info = MagicMock()
        server.backup_manager.get_latest_archived_wals_info.return_value = timeline_info

        # Case 0: backup in progress
        backup_info = build_test_backup_info(
            server=server,
            begin_wal="000000010000000000000002",
            end_wal=None,
        )
        server.check_backup(backup_info)
        assert not backup_info_save.called

        # Case 1: timeline not present in the archived WALs
        # Nothing should happen
        backup_info = build_test_backup_info(
            server=server,
            begin_wal="000000010000000000000002",
            end_wal="000000010000000000000008",
        )
        server.check_backup(backup_info)
        assert backup_info_save.called
        assert backup_info.status == BackupInfo.WAITING_FOR_WALS

        # Case 2: the most recent WAL archived is older than the start of
        # the backup. Nothing should happen
        timeline_info["00000001"] = MagicMock()
        timeline_info["00000001"].name = "000000010000000000000001"
        server.check_backup(backup_info)
        assert backup_info_save.called
        assert backup_info.status == BackupInfo.WAITING_FOR_WALS

        # Case 3: the more recent WAL archived is more recent than the
        # start of the backup, but we still have not archived the
        # backup end.
        timeline_info["00000001"].name = "000000010000000000000004"

        # Case 3.1: we have all the files until this moment, nothing should
        # happen
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000002")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000003")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000004")
        )
        server.check_backup(backup_info)
        assert backup_info_save.called
        assert backup_info.status == BackupInfo.WAITING_FOR_WALS

        # Case 3.2: we miss two WAL files
        del available_wals[:]
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000002")
        )
        server.check_backup(backup_info)
        assert backup_info_save.called
        assert backup_info.status == BackupInfo.FAILED
        assert (
            backup_info.error == "At least one WAL file is missing. "
            "The first missing WAL file is "
            "000000010000000000000003"
        )
        _, err = capsys.readouterr()
        assert backup_info.error in err
        backup_info_save.reset_mock()

        # Case 4: the more recent WAL archived is more recent than the end
        # of the backup, so we can be sure if the backup is failed or not
        timeline_info["00000001"].name = "000000010000000000000009"

        # Case 4.1: we have all the files, so the backup should be marked as
        # done
        del available_wals[:]
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000002")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000003")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000004")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000005")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000006")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000007")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000008")
        )
        backup_info.status = BackupInfo.WAITING_FOR_WALS
        server.check_backup(backup_info)
        assert backup_info_save.called
        assert backup_info.status == BackupInfo.DONE
        backup_info_save.reset_mock()

        # Case 4.2: a WAL file is missing
        del available_wals[:]
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000002")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000003")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000005")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000006")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000007")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000008")
        )
        backup_info.status = BackupInfo.WAITING_FOR_WALS
        server.check_backup(backup_info)
        assert backup_info_save.called
        assert backup_info.status == BackupInfo.FAILED
        assert (
            backup_info.error == "At least one WAL file is missing. "
            "The first missing WAL file is "
            "000000010000000000000004"
        )
        _, err = capsys.readouterr()
        assert backup_info.error in err
        backup_info_save.reset_mock()

        # Case 4.3: we have all the files, but the backup is marked as
        # FAILED (i.e. the rsync copy failed). The backup should still be
        # kept as failed
        del available_wals[:]
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000002")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000003")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000004")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000005")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000006")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000007")
        )
        available_wals.append(
            server.wal_storage.get_full_path("000000010000000000000008")
        )
        backup_info.status = BackupInfo.FAILED
        server.check_backup(backup_info)
        assert not backup_info_save.called
        assert backup_info.status == BackupInfo.FAILED
        backup_info_save.reset_mock()

    def test_wait_for_wal(self, tmpdir):
        # Waiting for a new WAL without archive_timeout without any WAL
        # file archived and no timeout should not raise an error.
        server = build_real_server(
            global_conf={
                "barman_home": tmpdir.mkdir("barman_home").strpath,
            },
        )
        server.wait_for_wal(archive_timeout=0.1)

        # Doing the same thing with a wal file should also not raise an
        # error
        server.wait_for_wal(wal_file="00000001000000EF000000AB", archive_timeout=0.1)

    @patch("tempfile.mkdtemp")
    @patch("barman.xlog.is_partial_file", return_value=False)
    @patch("barman.server.NamedTemporaryFile")
    @patch("barman.backup.CompressionManager")
    def test_get_wal_sendfile_decompress_fail(
        self,
        mock_compression_manager,
        _mock_named_temporary_file,
        _mock_is_partial,
        mock_mkdtemp,
        capsys,
    ):
        """Verify CommandFailedException decompressing WAL is handled"""
        # GIVEN a server
        server = build_real_server(
            main_conf={"encryption_passphrase_command": "echo 'passphrase'"}
        )
        server.backup_manager = Mock()
        mock_wal_info = Mock()
        server.backup_manager.get_wal_file_info.return_value = mock_wal_info
        mock_wal_info.fullpath.return_value = "/some/path"
        # AND no existing errors in the output
        output.error_occurred = False
        # AND a mock compressor which raises CommandFailedException
        mock_compressor = Mock()
        mock_compressor.decompress.side_effect = CommandFailedException(
            "an error happened"
        )
        # Make sure the two compressors used by get_wal_sendfile are different mocks
        server.backup_manager.compression_manager.get_compressor.side_effect = [
            mock_compressor,
            Mock(),
        ]
        mock_wal_info = Mock()
        server.backup_manager.get_wal_file_info.return_value = mock_wal_info

        # WHEN get_wal_sendfile is called
        server.get_wal_sendfile(
            "test_wal_file", "some compression", False, "/path/to/dest"
        )

        # THEN output indicates an error
        assert output.error_occurred

        # AND the expected message is in the output
        _out, err = capsys.readouterr()
        assert "ERROR: Error decompressing WAL: an error happened" in err

    @patch("tempfile.mkdtemp")
    @patch("barman.server.open")
    @patch("barman.server.shutil")
    @patch("barman.server.NamedTemporaryFile")
    @patch("barman.xlog.is_partial_file")
    @patch("barman.backup.CompressionManager")
    def test_get_wal_sendfile_ignores_partial(
        self,
        mock_compression_manager,
        mock_is_partial,
        _mock_named_temporary_file,
        _mock_shutil,
        _mock_open,
        mock_tempdir,
    ):
        """
        Assert partial WAL files are ignored for compression/decompression.

        .. note::
            This addresses a previous issue, where partial WAL files were attempted to
            be decompressed when requested if a custom compression was set on the
            server. Partial WAL files are never compressed/decompressed.
        """
        # GIVEN a server
        server = build_real_server(
            main_conf={"encryption_passphrase_command": "echo 'passphrase'"}
        )
        server.backup_manager = Mock()
        # AND a mock compressor
        mock_compressor = Mock()
        mock_compressor.compression = "custom compression"
        server.backup_manager.compression_manager.get_compressor.side_effect = [
            Mock(),
            Mock(),
        ]
        # WHEN get_wal_sendfile is called and the WAL file is partial
        mock_is_partial.return_value = True
        server.get_wal_sendfile("test_wal_file.partial", None, False, "/path/to/dest")
        # THEN decompression should not occur
        mock_compressor.decompress.assert_not_called()

        # Reset mock and side effect
        mock_compressor.reset_mock()
        server.backup_manager.compression_manager.get_compressor.side_effect = [
            mock_compressor,
            Mock(),
        ]

        # WHEN get_wal_sendfile is called and the WAL file is not partial
        mock_is_partial.return_value = False
        server.get_wal_sendfile("test_wal_file", None, False, "/path/to/dest")
        # THEN decompression should occur
        mock_compressor.decompress.assert_called_once()

    @patch("tempfile.mkdtemp")
    @patch("barman.server.open")
    @patch("barman.server.shutil")
    @patch("barman.server.NamedTemporaryFile")
    @patch("barman.backup.CompressionManager")
    def test_get_wal_keep_compression(
        self,
        mock_compression_manager,
        _mock_named_temporary_file,
        _mock_shutil,
        _mock_open,
        mock_tempdir,
    ):
        """Assert `--keep-compression` option works in the ``get_wal_sendfile`` method"""
        # GIVEN a server
        server = build_real_server(
            main_conf={"encryption_passphrase_command": "echo 'passphrase'"}
        )
        server.backup_manager = Mock()
        mock_wal_info = Mock()
        server.backup_manager.get_wal_file_info.return_value = mock_wal_info
        mock_wal_info.fullpath.return_value = "/some/path"
        # AND a mock compressor, which is only present if the WAL is compressed
        mock_compressor = Mock()
        mock_compressor.compression = "some compression"
        server.backup_manager.compression_manager.get_compressor.side_effect = [
            mock_compressor,
            Mock(),
        ]

        # WHEN get_wal_sendfile is called and keep_compression is False
        keep_compression = False
        server.get_wal_sendfile(
            "test_wal_file", "some compression", keep_compression, "/path/to/dest"
        )
        # THEN decompression should occur
        mock_compressor.decompress.assert_called_once()

        # Reset mock and side effect
        mock_compressor.reset_mock()
        server.backup_manager.compression_manager.get_compressor.side_effect = [
            mock_compressor,
            Mock(),
        ]

        # WHEN get_wal_sendfile is called and keep_compression is True
        keep_compression = True
        server.get_wal_sendfile(
            "test_wal_file", "some compression", keep_compression, "/path/to/dest"
        )
        # THEN decompression should not occur
        mock_compressor.decompress.assert_not_called()

    @patch("tempfile.mkdtemp")
    @patch("barman.server.open")
    @patch("barman.server.shutil")
    @patch("barman.server.NamedTemporaryFile")
    @patch("barman.backup.CompressionManager")
    def test_get_wal_honoring_custom_decompression(
        self,
        mock_compression_manager,
        _mock_named_temporary_file,
        _mock_shutil,
        _mock_open,
        mock_tempdir,
    ):
        """
        Assert that it always prioritize using the custom decompression filter set.

        .. note::
            This handle cases where e.g., the user is using a custom compression filter
            which implements, let's say, the LZ4 algorithm. LZ4 is an algorithm
            supported natively by Barman so it has its own ways of handling it.
            However, we always have to honor the custom parameters set by the user,
            even if having a native handler for it. This is what this test is for.
        """
        # GIVEN a server with custom compression set to, let's say, compression A
        server = build_real_server(
            main_conf={
                "compression": "custom",
                "custom_compression_filter": "compression-A -c",
                "custom_decompression_filter": "compression-A -c -d",
                "encryption_passphrase_command": "echo 'passphrase'",
            }
        )
        server.backup_manager = Mock()
        mock_wal_info = Mock()
        server.backup_manager.get_wal_file_info.return_value = mock_wal_info
        mock_wal_info.fullpath.return_value = "/some/path"
        mock_custom_compressor = Mock()
        mock_custom_compressor.compression = "custom"
        server.backup_manager.compression_manager.custom_compression_filter = (
            "compression-A -c"
        )
        server.backup_manager.compression_manager.custom_decompression_filter = (
            "compression-A -c -d"
        )
        # AND the compression identified by the magic number is also compression A, to
        # which Barman also has its own internal implementation i.e. a compressor class
        mock_compressor = Mock()
        mock_compressor.compression = "compression-A"
        server.backup_manager.compression_manager.get_compressor.side_effect = [
            mock_compressor,  # compressor found based on the magic number
            None,  # compressor based on the `compression` param of get_wal_sendfile
            mock_custom_compressor,  # compressor to prioritize if a custom comp is set
        ]
        # WHEN get_wal_sendfile is called
        server.get_wal_sendfile("test_wal_file", None, False, "/path/to/dest")
        # THEN decompression should occur using the custom compressor, not the one
        # found by the magic number
        mock_custom_compressor.decompress.assert_called_once()
        mock_compressor.decompress.assert_not_called()

        # reset mocks and side effect
        mock_compressor.reset_mock()
        mock_custom_compressor.reset_mock()
        server.backup_manager.compression_manager.get_compressor.side_effect = [
            mock_compressor,
            None,
            mock_custom_compressor,
        ]

        # HOWEVER, if the custom decompression filter fails
        mock_custom_compressor.decompress.side_effect = CommandFailedException(
            "oh no! custom decompression failed!!!"
        )

        server.get_wal_sendfile("test_wal_file", None, False, "/path/to/dest")

        # THEN it should fallback to the native internal Barman implementation
        mock_custom_compressor.decompress.assert_called_once()
        mock_compressor.decompress.assert_called_once()

    @patch("barman.fs.LocalLibPathDeletionCommand")
    @patch("barman.server.get_passphrase_from_command")
    @patch("tempfile.mkdtemp")
    @patch("barman.server.open")
    @patch("barman.server.shutil")
    @patch("barman.server.NamedTemporaryFile")
    @patch("barman.backup.CompressionManager")
    def test_get_wal_encrypted(
        self,
        mock_compression_manager,
        _mock_named_temporary_file,
        _mock_shutil,
        _mock_open,
        mock_tempdir,
        mock_getpass,
        mock_fs_cmd,
    ):
        """
        Assert that it always prioritize using the custom decompression filter set.

        .. note::
            This handle cases where e.g., the user is using a custom compression filter
            which implements, let's say, the LZ4 algorithm. LZ4 is an algorithm
            supported natively by Barman so it has its own ways of handling it.
            However, we always have to honor the custom parameters set by the user,
            even if having a native handler for it. This is what this test is for.
        """
        # GIVEN a server with custom compression set to, let's say, compression A
        server = build_real_server(
            main_conf={
                "compression": "custom",
                "custom_compression_filter": "compression-A -c",
                "custom_decompression_filter": "compression-A -c -d",
                "encryption_passphrase_command": "echo 'passphrase'",
            }
        )
        server.backup_manager = Mock()
        mock_wal_info = Mock()
        server.backup_manager.get_wal_file_info.return_value = mock_wal_info
        mock_wal_info.fullpath.return_value = "/some/path"
        mock_wal_info.encryption = "gpg"
        mock_custom_compressor = Mock()
        mock_custom_compressor.compression = "custom"
        server.backup_manager.compression_manager.custom_compression_filter = (
            "compression-A -c"
        )
        server.backup_manager.compression_manager.custom_decompression_filter = (
            "compression-A -c -d"
        )
        # AND the compression identified by the magic number is also compression A, to
        # which Barman also has its own internal implementation i.e. a compressor class
        mock_compressor = Mock()
        mock_compressor.compression = "compression-A"
        server.backup_manager.compression_manager.get_compressor.side_effect = [
            mock_compressor,  # compressor found based on the magic number
            None,  # compressor based on the `compression` param of get_wal_sendfile
            mock_custom_compressor,  # compressor to prioritize if a custom comp is set
        ]
        encryption_handler = Mock()
        server.backup_manager.encryption_manager.get_encryption.return_value = (
            encryption_handler
        )
        # WHEN get_wal_sendfile is called
        server.get_wal_sendfile("test_wal_file", None, False, "/path/to/dest")

        mock_getpass.assert_called_once_with("echo 'passphrase'")
        server.backup_manager.encryption_manager.get_encryption.assert_called_once_with(
            encryption=mock_wal_info.encryption
        )
        mock_tempdir.assert_called_once_with(
            dir="/some/barman/home/main/wals",
            prefix=".%s." % os.path.basename("test_wal_file"),
        )

        encryption_handler.decrypt.assert_called_once_with(
            file="test_wal_file",
            dest=mock_tempdir.return_value,
            passphrase=mock_getpass.return_value,
        )
        server.backup_manager.compression_manager.identify_compression.assert_called_once_with(
            encryption_handler.decrypt.return_value
        )
        # THEN decompression should occur using the custom compressor, not the one
        # found by the magic number
        mock_custom_compressor.decompress.assert_called_once_with(
            encryption_handler.decrypt.return_value, mock.ANY
        )
        mock_compressor.decompress.assert_not_called()

        # reset mocks and side effect
        mock_compressor.reset_mock()
        mock_custom_compressor.reset_mock()
        server.backup_manager.compression_manager.get_compressor.side_effect = [
            mock_compressor,
            None,
            mock_custom_compressor,
        ]

        # HOWEVER, if the custom decompression filter fails
        mock_custom_compressor.decompress.side_effect = CommandFailedException(
            "oh no! custom decompression failed!!!"
        )

        mock_fs_cmd.assert_called_once_with(mock_tempdir.return_value)
        mock_fs_cmd.return_value.delete.assert_called_once_with()
        mock_fs_cmd.reset_mock()
        server.get_wal_sendfile("test_wal_file", None, False, "/path/to/dest")

        # THEN it should fallback to the native internal Barman implementation
        mock_custom_compressor.decompress.assert_called_once_with(
            encryption_handler.decrypt.return_value, mock.ANY
        )
        mock_compressor.decompress.assert_called_once_with(
            encryption_handler.decrypt.return_value, mock.ANY
        )

        mock_fs_cmd.assert_called_once_with(mock_tempdir.return_value)
        mock_fs_cmd.return_value.delete.assert_called_once_with()

    def test_get_wal_sendfile_encrypted_wal_with_no_passphrase_raise_exception(
        self, caplog
    ):
        """
        Test that when an encrypted WAL is found and no passphrase is passed, the
        get_wal process (a.k.a barman-wal-restore) will raise an exception.
        """
        server = build_real_server(
            main_conf={
                "encryption_passphrase_command": None,
            }
        )
        server.backup_manager = Mock()
        mock_wal_info = Mock()
        server.backup_manager.get_wal_file_info.return_value = mock_wal_info
        mock_wal_info.fullpath.return_value = "/some/path"
        mock_wal_info.encryption = "gpg"
        mock_wal_info.name = "test_wal_file"

        with pytest.raises(SystemExit):
            server.get_wal_sendfile("test_wal_file", None, False, "/path/to/dest")

        assert (
            "Encrypted WAL file 'test_wal_file' detected, but no "
            "'encryption_passphrase_command' is configured."
        ) in caplog.text

    @pytest.mark.parametrize(
        "obj, HASHSUMS_FILE, hash_algorithm, checksum, mode, success, error_msg",
        [
            [
                BytesIO(),
                "MD5SUMS",
                "md5",
                "34743e1e454e967eb76a16c66372b0ef",
                "plain",
                True,
                None,
            ],
            [
                BytesIO(),
                "MD5SUMS",
                "md5",
                "34743e1e454e967eb76a16c66372b0ef",
                "relative",
                True,
                None,
            ],
            [
                BytesIO(),
                "MD5SUMS",
                "md5",
                "34743e1e454e967eb76a16c66372b0ef",
                "bad_sum_line",
                True,
                "Bad checksum line",
            ],
            [
                BytesIO(),
                "MD5SUMS",
                "md5",
                "34743e1e454e967eb76a16c66372b0ef",
                "bad_file_type",
                False,
                "Unsupported file type",
            ],
            [
                BytesIO(),
                "MD5SUMS",
                "md5",
                "34743e1e454e967eb76a16c66372b0ef",
                "subdir",
                False,
                "Unsupported filename",
            ],
            [
                get_BytesIO_with_hash(hash_algorithm="sha256"),
                "SHA256SUMS",
                "sha256",
                "2432a5281590f6c17323a8dc9c5442757e79fdc4d2028ae36bcb0010410dfc64",
                "plain",
                True,
                None,
            ],
            [
                get_BytesIO_with_hash(hash_algorithm="sha256"),
                "SHA256SUMS",
                "sha256",
                "2432a5281590f6c17323a8dc9c5442757e79fdc4d2028ae36bcb0010410dfc64",
                "relative",
                True,
                None,
            ],
            [
                get_BytesIO_with_hash(hash_algorithm="sha256"),
                "SHA256SUMS",
                "sha256",
                "2432a5281590f6c17323a8dc9c5442757e79fdc4d2028ae36bcb0010410dfc64",
                "bad_sum_line",
                True,
                "Bad checksum line",
            ],
            [
                get_BytesIO_with_hash(hash_algorithm="sha256"),
                "SHA256SUMS",
                "sha256",
                "2432a5281590f6c17323a8dc9c5442757e79fdc4d2028ae36bcb0010410dfc64",
                "bad_file_type",
                False,
                "Unsupported file type",
            ],
            [
                get_BytesIO_with_hash(hash_algorithm="sha256"),
                "SHA256SUMS",
                "sha256",
                "2432a5281590f6c17323a8dc9c5442757e79fdc4d2028ae36bcb0010410dfc64",
                "subdir",
                False,
                "Unsupported filename",
            ],
        ],
    )
    def test_put_wal(
        self,
        obj,
        HASHSUMS_FILE,
        hash_algorithm,
        checksum,
        mode,
        success,
        error_msg,
        tmpdir,
        capsys,
        caplog,
        monkeypatch,
    ):
        # See all logs
        caplog.set_level(0)

        lab = tmpdir.mkdir("lab")
        incoming = tmpdir.mkdir("incoming")
        server = build_real_server(
            main_conf={
                "incoming_wals_directory": incoming.strpath,
                # Silence the warning for default backup strategy
                "backup_options": "exclusive_backup",
            }
        )
        output.error_occurred = False

        # Simulate a connection from a remote host
        monkeypatch.setenv("SSH_CONNECTION", "192.168.66.99")

        file_name = "00000001000000EF000000AB"
        if mode == "relative":
            file_name = "./" + file_name
        elif mode == "subdir":
            file_name = "test/" + file_name

        # Generate some test data in an in_memory tar
        tar_file = obj
        tar = tarfile.open(mode="w|", fileobj=tar_file, dereference=False)
        wal = lab.join(file_name)
        if mode == "bad_file_type":
            # Create a file with wrong file type
            wal.mksymlinkto("/nowhere")
            file_hash = hashlib.new(hash_algorithm).hexdigest()
        else:
            wal.write("some random content", ensure=True)
            file_hash = wal.computehash(hash_algorithm)
        tar.add(wal.strpath, file_name)
        hashsums = lab.join(HASHSUMS_FILE)
        if mode == "bad_sum_line":
            hashsums.write("bad_line\n")
        hashsums.write("%s *%s\n" % (file_hash, file_name), mode="a")
        tar.add(hashsums.strpath, hashsums.basename)
        tar.close()

        # Feed the data to put-wal
        tar_file.seek(0)
        server.put_wal(tar_file)
        out, err = capsys.readouterr()
        # Output is always empty
        assert not out

        # Test error conditions
        if error_msg:
            assert error_msg in err
        else:
            assert not err
        assert success == (not output.error_occurred)

        # Verify the result if success
        if success:
            dest_file = incoming.join(wal.basename)
            assert dest_file.computehash(hash_algorithm) == wal.computehash(
                hash_algorithm
            )
            assert (
                "Received file '00000001000000EF000000AB' "
                f"with checksum '{checksum}' "
                "by put-wal for server 'main' "
                "(SSH host: 192.168.66.99)\n" in caplog.text
            )

    @pytest.mark.parametrize(
        "HASHSUMS_FILE, hash_algorithm, mode, error_msg",
        [
            (
                "MD5SUMS",
                "md5",
                "file_absent",
                "Checksum without corresponding file",
            ),
            ("MD5SUMS", "md5", "sum_absent", "Missing checksum for file"),
            ("MD5SUMS", "md5", "sum_mismatch", "Bad file checksum"),
            (
                "SHA256SUMS",
                "sha256",
                "file_absent",
                "Checksum without corresponding file",
            ),
            ("SHA256SUMS", "sha256", "sum_absent", "Missing checksum for file"),
            ("SHA256SUMS", "sha256", "sum_mismatch", "Bad file checksum"),
        ],
    )
    def test_put_wal_fail(
        self,
        HASHSUMS_FILE,
        hash_algorithm,
        mode,
        error_msg,
        tmpdir,
        capsys,
        monkeypatch,
    ):
        lab = tmpdir.mkdir("lab")
        incoming = tmpdir.mkdir("incoming")
        server = build_real_server(
            main_conf={
                "incoming_wals_directory": incoming.strpath,
            }
        )
        output.error_occurred = False

        # Simulate a connection from a remote host
        monkeypatch.setenv("SSH_CONNECTION", "192.168.66.99")

        # Generate some test data in an in_memory tar
        tar_file = BytesIO()
        tar = tarfile.open(mode="w|", fileobj=tar_file)
        wal = lab.join("00000001000000EF000000AB")
        wal.write("some random content", ensure=True)
        if mode != "file_absent":
            tar.add(wal.strpath, wal.basename)
        hashsum = lab.join(HASHSUMS_FILE)
        if mode != "sum_mismatch":
            hashsum.write("%s *%s\n" % (wal.computehash(hash_algorithm), wal.basename))
        else:
            # put an incorrect checksum in the file
            hashsum.write(
                "%s *%s\n" % (hashlib.new(hash_algorithm).hexdigest(), wal.basename)
            )
        if mode != "sum_absent":
            tar.add(hashsum.strpath, hashsum.basename)
        tar.close()

        # Feed the data to put-wal
        tar_file.seek(0)
        server.put_wal(tar_file)

        out, err = capsys.readouterr()

        # Output is always empty
        assert not out

        assert error_msg in err
        assert (
            "file '00000001000000EF000000AB' in put-wal "
            "for server 'main' (SSH host: 192.168.66.99)\n" in err
        )
        assert output.error_occurred

    @pytest.mark.parametrize(
        "HASHSUMS_FILE, hash_algorithm, message, checksums_match",
        [
            (
                "MD5SUMS",
                "md5",
                "Duplicate Files Detected with Mismatched Checksums",
                False,
            ),
            ("MD5SUMS", "md5", "Duplicate Files with Identical Checksums.", True),
            (
                "SHA256SUMS",
                "sha256",
                "Duplicate Files Detected with Mismatched Checksums",
                False,
            ),
            ("SHA256SUMS", "sha256", "Duplicate Files with Identical Checksums.", True),
        ],
    )
    @patch("barman.server.Server.move_wal_file_to_errors_directory")
    def test_put_wal_with_duplicate_file(
        self,
        mock_move_wal_file_to_errors_dir,
        HASHSUMS_FILE,
        hash_algorithm,
        message,
        checksums_match,
        tmpdir,
        capsys,
        monkeypatch,
        caplog,
    ):
        # See all logs
        caplog.set_level(0)
        lab = tmpdir.mkdir("lab")
        incoming = tmpdir.mkdir("incoming")
        server = build_real_server(
            main_conf={
                "incoming_wals_directory": incoming.strpath,
                "backup_options": "concurrent_backup",
            }
        )
        output.error_occurred = False

        # Simulate a connection from a remote host
        monkeypatch.setenv("SSH_CONNECTION", "192.168.66.99")

        # Generate some test data in an in_memory tar
        tar_file = BytesIO()
        tar = tarfile.open(mode="w|", fileobj=tar_file)
        wal = lab.join("00000001000000EF000000AB")
        wal.write("some random content", ensure=True)
        tar.add(wal.strpath, wal.basename)
        hashsum = lab.join(HASHSUMS_FILE)
        hashsum.write("%s *%s\n" % (wal.computehash(hash_algorithm), wal.basename))
        tar.add(hashsum.strpath, hashsum.basename)
        tar.close()

        dest_file = incoming.join(wal.basename)
        if checksums_match:
            dest_file.write("some random content", ensure=True)
        else:
            dest_file.write("I might be corrupted!", ensure=True)

        mock_move_wal_file_to_errors_dir.return_value = None
        # Feed the data to put-wal
        tar_file.seek(0)
        server.put_wal(tar_file)

        out, err = capsys.readouterr()
        # Should not have an error msg
        assert not err
        if not checksums_match:
            mock_move_wal_file_to_errors_dir.assert_called_once()
            # info message from stdout/stderr
            assert message in out
        else:
            # debug message from logs
            assert message in caplog.text
        # Should not have an error occurred
        assert not output.error_occurred

    @pytest.mark.parametrize(
        "obj, HASHSUMS_FILE, hash_algorithm, checksum",
        [
            (BytesIO(), "MD5SUMS", "md5", "34743e1e454e967eb76a16c66372b0ef"),
            (
                get_BytesIO_with_hash(hash_algorithm="sha256"),
                "SHA256SUMS",
                "sha256",
                "2432a5281590f6c17323a8dc9c5442757e79fdc4d2028ae36bcb0010410dfc64",
            ),
        ],
    )
    @patch("barman.server.fsync_file")
    @patch("barman.server.fsync_dir")
    def test_put_wal_fsync(
        self,
        fd_mock,
        ff_mock,
        obj,
        HASHSUMS_FILE,
        hash_algorithm,
        checksum,
        tmpdir,
        capsys,
        caplog,
    ):
        # See all logs
        caplog.set_level(0)

        lab = tmpdir.mkdir("lab")
        incoming = tmpdir.mkdir("incoming")
        server = build_real_server(
            main_conf={
                "incoming_wals_directory": incoming.strpath,
                # Silence the warning for default backup strategy
                "backup_options": "exclusive_backup",
            }
        )
        output.error_occurred = False

        tar_file = obj
        tar = tarfile.open(mode="w|", fileobj=tar_file, format=tarfile.PAX_FORMAT)
        wal = lab.join("00000001000000EF000000AB")
        wal.write("some random content", ensure=True)
        wal.setmtime(wal.mtime() - 100)  # Set mtime to 100 seconds ago
        tar.add(wal.strpath, wal.basename)
        hashsum = lab.join(HASHSUMS_FILE)
        hashsum.write("%s *%s\n" % (wal.computehash(hash_algorithm), wal.basename))
        tar.add(hashsum.strpath, hashsum.basename)
        tar.close()

        # Feed the data to put-wal
        tar_file.seek(0)
        server.put_wal(tar_file)
        out, err = capsys.readouterr()

        # Output is always empty
        assert not out

        # Verify the result (this time without SSH_CONNECTION)
        assert not err
        assert not output.error_occurred
        dest_file = incoming.join(wal.basename)
        assert dest_file.computehash() == wal.computehash()
        assert (
            "Received file '00000001000000EF000000AB' "
            f"with checksum '{checksum}' "
            "by put-wal for server 'main'" in caplog.text
        )

        # Verify fsync calls
        ff_mock.assert_called_once_with(dest_file.strpath)
        fd_mock.assert_called_once_with(incoming.strpath)

        # Verify file mtime
        # Use a round(2) comparison because float is not precise in Python 2.x
        assert round(wal.mtime(), 2) == round(dest_file.mtime(), 2)

    @patch("barman.server.output")
    def test_cloud_wal_archive_wrong_backup_method(self, mock_output):
        """
        Test that the cloud_wal_archive method logs an error and aborts when backup_method
        is not as expected.
        """
        # GIVEN a server configured for without local-to-cloud backup method
        server = build_real_server(
            main_conf={
                "backup_method": "postgres",
            },
        )
        server.backup_manager = Mock()

        # WHEN cloud_wal_archive is called
        server.cloud_wal_archive("some_wal_file", parallel=0)

        # THEN expected error is logged
        mock_output.error.assert_called_once_with(
            "cloud-wal-archive is only supported for servers with 'backup_method' set "
            "to 'local-to-cloud'. Please check the configuration of server %s.",
            server.config.name,
        )

        # AND the manager is not called to archive the WAL file
        server.backup_manager.cloud_wal_archive.assert_not_called()

    @patch("barman.server.output")
    @patch("barman.server.Server.use_wal_cloud_storage", new_callable=PropertyMock)
    def test_cloud_wal_archive_no_cloud_storage(
        self, mock_use_wal_cloud_storage, mock_output
    ):
        """
        Test that the cloud_wal_archive method logs an error and aborts when no cloud storage
        is configured for the server.
        """
        # GIVEN a server configured for local-to-cloud backup method but without cloud
        # storage
        server = build_real_server(
            main_conf={
                "backup_method": "local-to-cloud",
            },
        )
        server.backup_manager = Mock()
        mock_use_wal_cloud_storage.return_value = False

        # WHEN cloud_wal_archive is called
        server.cloud_wal_archive("some_wal_file", parallel=0)

        # THEN expected error is logged
        mock_output.error.assert_called_once_with(
            "cloud-wal-archive is not supported for server %s because no cloud storage "
            "configuration is set in 'wals_directory'. Please check the server "
            "configuration.",
            server.config.name,
        )

        # AND the manager is not called to archive the WAL file
        server.backup_manager.cloud_wal_archive.assert_not_called()

    @patch("barman.server.output")
    @patch("barman.server.Server.use_wal_cloud_storage", new_callable=PropertyMock)
    def test_cloud_wal_archive_success(self, mock_use_wal_cloud_storage, mock_output):
        """
        Test that the cloud_wal_archive method successfully archives the WAL file when the
        server is properly configured.
        """
        # GIVEN a server configured for local-to-cloud backup method with cloud storage
        server = build_real_server(
            main_conf={
                "backup_method": "local-to-cloud",
            },
        )
        server.backup_manager = Mock()
        mock_use_wal_cloud_storage.return_value = True

        # WHEN cloud_wal_archive is called
        server.cloud_wal_archive("some_wal_file", parallel=4)

        # THEN the manager's cloud_wal_archive method is called with all args
        server.backup_manager.cloud_wal_archive.assert_called_once_with(
            "some_wal_file", 4
        )

        # AND no error is logged
        mock_output.error.assert_not_called()

    @patch("barman.server.Server.use_wal_cloud_storage", new_callable=PropertyMock)
    def test_cloud_wal_restore_success(self, mock_use_wal_cloud_storage):
        """
        Test that the cloud_wal_restore method successfully restores the WAL file
        when the server is properly configured for cloud storage by asserting the
        backup manager is called with the correct parameters.
        """
        server = build_real_server()
        server.backup_manager = Mock()
        mock_use_wal_cloud_storage.return_value = True

        server.cloud_wal_restore("some_wal_file", "some_dest_path", "/path/to/spool")

        server.backup_manager.cloud_wal_restore.assert_called_once_with(
            "some_wal_file", "some_dest_path", "/path/to/spool"
        )

    @patch("barman.server.Server.use_wal_cloud_storage", new_callable=PropertyMock)
    @patch("barman.server.output")
    def test_cloud_wal_restore_no_cloud_storage_configured(
        self, mock_output, mock_use_wal_cloud_storage
    ):
        """
        Test that the cloud_wal_restore method logs an error and returns without
        calling the backup manager when no cloud storage is configured for the server.
        """
        server = build_real_server()
        server.backup_manager = Mock()
        mock_use_wal_cloud_storage.return_value = False

        server.cloud_wal_restore("some_wal_file", "some_dest_path", "/path/to/spool")

        server.backup_manager.cloud_wal_restore.assert_not_called()
        mock_output.error.assert_called_once_with(
            "cloud-wal-restore is not supported for server %s because no cloud "
            "storage configuration is set in 'wals_directory'. Please check the "
            "configuration of the server." % server.config.name,
        )

    def test_get_systemid_file_path(self):
        # Basic test for the get_systemid_file_path function
        server = build_real_server()
        file_path = "/some/barman/home/main/identity.json"
        assert server.get_identity_file_path() == file_path

    @patch("barman.postgres.PostgreSQL.server_major_version", new_callable=PropertyMock)
    @patch("barman.server.Server.get_remote_status")
    def test_write_systemid_file(self, get_remote_status, major_version, tmpdir):
        """
        Test the function to write the systemid file in the Barman home
        """
        server = build_real_server(
            global_conf={
                "barman_home": tmpdir.mkdir("barman_home").strpath,
            },
            main_conf={
                "backup_directory": tmpdir.mkdir("backup").strpath,
            },
        )
        major_version.return_value = "11"

        # First case: we have no systemid defined, the systemid file
        # cannot be written
        get_remote_status.return_value = {}
        server.write_identity_file()
        assert not os.path.exists(server.get_identity_file_path())

        # Second case: we have systemid defined from the PostgreSQL
        # connection
        get_remote_status.return_value = {"postgres_systemid": "1234567890"}
        server.write_identity_file()
        with open(server.get_identity_file_path(), "r") as fp:
            assert json.load(fp) == {
                "systemid": "1234567890",
                "version": "11",
            }

        # Third case: we have systemid defined from the PostgreSQL
        # streaming connection
        get_remote_status.return_value = {"streaming_systemid": "0987654321"}
        server.postgres._remote_status = None
        # Cleanup old file and write a new one
        os.unlink(server.get_identity_file_path())
        server.write_identity_file()
        with open(server.get_identity_file_path(), "r") as fp:
            assert json.load(fp) == {
                "systemid": "0987654321",
                "version": "11",
            }

    @patch("barman.server.Server.get_remote_status")
    def test_check_systemid(self, get_remote_status_mock, capsys, tmpdir):
        """
        Test the management of the check_systemid function
        """

        server = Server(
            build_config_from_dicts(
                global_conf={
                    "barman_home": tmpdir.mkdir("barman_home").strpath,
                },
                main_conf={
                    "backup_directory": tmpdir.mkdir("backup").strpath,
                },
            ).get_server("main")
        )

        # First case: we can't check anything since
        # we have no systemid from the PostgreSQL connection and no
        # systemid from the streaming connection
        get_remote_status_mock.return_value = {
            "streaming_systemid": None,
            "postgres_systemid": None,
        }
        strategy = CheckOutputStrategy()
        server.check_identity(strategy)
        out, err = capsys.readouterr()
        assert out == "\tsystemid coherence: OK (no system Id available)\n"
        assert not os.path.exists(server.get_identity_file_path())

        # Second case: we have the systemid from the PostgreSQL connection,
        # but we still haven't written the systemid file
        get_remote_status_mock.return_value = {
            "streaming_systemid": "1234567890",
            "postgres_systemid": None,
        }
        strategy = CheckOutputStrategy()
        server.check_identity(strategy)
        out, err = capsys.readouterr()
        assert out == "\tsystemid coherence: OK (no system Id stored on disk)\n"
        assert not os.path.exists(server.get_identity_file_path())

        # Third case: we don't have the systemid from the PostgreSQL
        # connection, but we have the one from the data connection.
        # The systemid file is still not written
        get_remote_status_mock.return_value = {
            "streaming_systemid": None,
            "postgres_systemid": "1234567890",
        }
        strategy = CheckOutputStrategy()
        server.check_identity(strategy)
        out, err = capsys.readouterr()
        assert out == "\tsystemid coherence: OK (no system Id stored on disk)\n"
        assert not os.path.exists(server.get_identity_file_path())

        # Forth case: we have the streaming and the normal connection, and
        # they are pointing to the same server
        get_remote_status_mock.return_value = {
            "streaming_systemid": "1234567890",
            "postgres_systemid": "1234567890",
        }
        strategy = CheckOutputStrategy()
        server.check_identity(strategy)
        out, err = capsys.readouterr()
        assert out == "\tsystemid coherence: OK (no system Id stored on disk)\n"
        assert not os.path.exists(server.get_identity_file_path())

        # Fifth case: the systemid from the streaming connection and the
        # one from the data connection are not the same
        get_remote_status_mock.return_value = {
            "streaming_systemid": "0987654321",
            "postgres_systemid": "1234567890",
        }
        strategy = CheckOutputStrategy()
        server.check_identity(strategy)
        out, err = capsys.readouterr()
        assert (
            out == "\tsystemid coherence: FAILED (is the streaming "
            "DSN targeting the same server of the PostgreSQL "
            "connection string?)\n"
        )
        assert not os.path.exists(server.get_identity_file_path())

        # Sixth case: the systemid loaded from the PostgreSQL connection
        # is not the same as the one written in the systemid file
        get_remote_status_mock.return_value = {
            "streaming_systemid": None,
            "postgres_systemid": "1234567890",
        }
        with open(server.get_identity_file_path(), "w") as fp:
            fp.write('{"systemid": "test"}')
        strategy = CheckOutputStrategy()
        server.check_identity(strategy)
        out, err = capsys.readouterr()
        assert (
            out == "\tsystemid coherence: FAILED "
            "(the system Id of the connected PostgreSQL "
            'server changed, stored in "%s")\n' % server.get_identity_file_path()
        )

        os.unlink(server.get_identity_file_path())

        # Seventh case: the systemid loaded from the PostgreSQL connection
        # is the same as the one written in the systemid file
        get_remote_status_mock.return_value = {
            "streaming_systemid": None,
            "postgres_systemid": "1234567890",
        }
        with open(server.get_identity_file_path(), "w") as fp:
            fp.write('{"systemid": "1234567890"}')
        strategy = CheckOutputStrategy()
        server.check_identity(strategy)
        out, err = capsys.readouterr()
        assert out == "\tsystemid coherence: OK\n"

    @pytest.fixture
    def server(self, tmpdir):
        """Returns a basic real server."""
        return Server(
            build_config_from_dicts(
                global_conf={
                    "barman_home": tmpdir.mkdir("barman_home").strpath,
                },
                main_conf={
                    "backup_directory": tmpdir.mkdir("backup").strpath,
                    "wals_directory": tmpdir.mkdir("wals").strpath,
                },
            ).get_server("main")
        )

    def test_check_wal_validity_no_wals(self, server, capsys):
        """Verify the check fails if there is no last WAL"""
        server.config.last_wal_maximum_age = datetime.timedelta(hours=1)
        strategy = CheckOutputStrategy()
        server.check_wal_validity(strategy)
        assert strategy.has_error
        out, _err = capsys.readouterr()
        assert (
            "\twal maximum age: FAILED (No WAL files archived for last backup)\n" in out
        )

    def _get_epoch_time_hours_ago(self, hours):
        """Helper function which returns unix timestamp exactly the specified hours old"""
        n_hours_ago = datetime.datetime.now(dateutil.tz.tzlocal()) - datetime.timedelta(
            hours=hours
        )
        return time.mktime(n_hours_ago.timetuple())

    def test_check_wal_validity_within_maximum_age(self, server, capsys):
        """Verify the check passes if the last WAL is newer than specified"""
        with server.xlogdb("w") as fxlogdb:
            fxlogdb.write(
                "000000020000000000000001 42 %s None"
                % self._get_epoch_time_hours_ago(1)
            )

        backup = build_test_backup_info(
            server=server,
            begin_wal="000000020000000000000001",
            end_wal="000000020000000000000001",
        )
        backup.save()

        server.config.last_wal_maximum_age = datetime.timedelta(hours=2)
        strategy = CheckOutputStrategy()
        server.check_wal_validity(strategy)
        assert not strategy.has_error
        out, _err = capsys.readouterr()
        assert (
            "\twal maximum age: OK (interval provided: 2 hours, latest wal age: 1 hour"
            in out
        )

    def test_check_wal_validity_exceeds_maximum_age(self, server, capsys):
        """Verify the check fails if the last WAL is older than specified"""
        with server.xlogdb("w") as fxlogdb:
            fxlogdb.write(
                "000000020000000000000001 42 %s None"
                % self._get_epoch_time_hours_ago(2)
            )

        backup = build_test_backup_info(
            server=server,
            begin_wal="000000020000000000000001",
            end_wal="000000020000000000000001",
        )
        backup.save()

        server.config.last_wal_maximum_age = datetime.timedelta(hours=1)
        strategy = CheckOutputStrategy()
        server.check_wal_validity(strategy)
        assert strategy.has_error
        out, _err = capsys.readouterr()
        assert (
            "\twal maximum age: FAILED (interval provided: 1 hour, latest wal age: 2 hours"
            in out
        )

    def test_check_wal_validity_no_maximum_age(self, server, capsys):
        """Verify the check passes when last_wal_maximum_age isn't set"""
        with server.xlogdb("w") as fxlogdb:
            fxlogdb.write("000000020000000000000001 42 0 None\n")

        backup = build_test_backup_info(
            server=server,
            begin_wal="000000020000000000000001",
            end_wal="000000020000000000000001",
        )
        backup.save()

        strategy = CheckOutputStrategy()
        server.check_wal_validity(strategy)
        assert not strategy.has_error
        out, _err = capsys.readouterr()
        assert "\twal maximum age: OK (no last_wal_maximum_age provided)\n" in out

    def test_check_wal_validity_size(self, server, capsys):
        """Verify that the correct WAL size since the last backup is returned"""
        with server.xlogdb("w") as fxlogdb:
            fxlogdb.write("000000020000000000000001 42 0 None\n")
            fxlogdb.write("000000020000000000000002 43 0 None\n")
            fxlogdb.write("000000020000000000000003 42 0 None\n")

        backup = build_test_backup_info(
            server=server,
            begin_wal="000000020000000000000001",
            end_wal="000000020000000000000001",
        )
        backup.save()

        strategy = CheckOutputStrategy()
        server.check_wal_validity(strategy)
        assert not strategy.has_error
        out, _err = capsys.readouterr()
        assert "\twal size: OK (85 B)\n" in out

    def test_check_backup_validity_no_minimum_age_or_size(self, server, capsys):
        backup = build_test_backup_info(
            server=server,
            begin_wal="000000020000000000000001",
            end_wal="000000020000000000000001",
        )
        backup.save()

        strategy = CheckOutputStrategy()
        server.check_backup_validity(strategy)

        assert not strategy.has_error
        out, _err = capsys.readouterr()
        assert "\tbackup maximum age: OK (no last_backup_maximum_age provided)\n" in out

    def test_check_backup_validity_within_minimum_age(self, server, capsys):
        backup = build_test_backup_info(
            server=server,
            begin_wal="000000020000000000000001",
            end_wal="000000020000000000000001",
            end_time=datetime.datetime.now(dateutil.tz.tzlocal())
            - datetime.timedelta(hours=1),
        )
        backup.save()

        server.config.last_backup_maximum_age = datetime.timedelta(hours=2)
        strategy = CheckOutputStrategy()
        server.check_backup_validity(strategy)

        assert not strategy.has_error
        out, _err = capsys.readouterr()
        assert (
            "\tbackup maximum age: OK (interval provided: 2 hours, latest backup age: 1 hour"
            in out
        )

    def test_check_backup_validity_exceeds_minimum_age(self, server, capsys):
        backup = build_test_backup_info(
            server=server,
            begin_wal="000000020000000000000001",
            end_wal="000000020000000000000001",
            end_time=datetime.datetime.now(dateutil.tz.tzlocal())
            - datetime.timedelta(hours=2),
        )
        backup.save()

        server.config.last_backup_maximum_age = datetime.timedelta(hours=1)
        strategy = CheckOutputStrategy()
        server.check_backup_validity(strategy)

        assert strategy.has_error
        out, _err = capsys.readouterr()
        assert (
            "\tbackup maximum age: FAILED (interval provided: 1 hour, latest backup age: 2 hours"
            in out
        )

    @patch("barman.server.tempfile.NamedTemporaryFile")
    @patch("os.unlink")
    def test_check_encryption(self, mock_unlink, mock_tmp_file):
        """
        Test the check_encryption method of the Server class.
        """
        # Case 1: no encryption configured so the check is ignored
        mock_strategy = Mock()
        server = build_real_server(main_conf={"encryption": "none"})
        server.check_encryption(mock_strategy)
        mock_strategy.init_check.assert_not_called()

        # Case 2: encryption configuration is invalid
        # Mock the strategy and make the validate_config raise an exception
        mock_strategy = Mock()
        server = build_real_server(main_conf={"encryption": "gpg"})
        server.backup_manager.encryption_manager = Mock()
        server.backup_manager.encryption_manager.validate_config.side_effect = (
            ValueError("A terrible error!!!")
        )
        # Run the check
        server.check_encryption(mock_strategy)
        # Assert that the check was initialized, the validate_config was called
        # and that the strategy result was as expected
        mock_strategy.init_check.assert_called_once_with("encryption")
        server.backup_manager.encryption_manager.validate_config.assert_called_once()
        mock_strategy.result.assert_called_once_with(
            server.config.name, False, hint="A terrible error!!!"
        )

        # Case 3: encryption configuration is valid, but encrypting fails
        # Mock the strategy, named-temporary file and make the encrypt method
        # raise an exception
        mock_strategy = Mock()
        mock_tmp_file.return_value.__enter__.return_value = Mock()
        mock_tmp_file.return_value.__enter__.return_value.name = "path/to/tmp/file"
        server = build_real_server(main_conf={"encryption": "gpg"})
        server.backup_manager.encryption_manager = Mock()
        encryption = (
            server.backup_manager.encryption_manager.get_encryption.return_value
        )
        encryption.encrypt.side_effect = CommandFailedException("terrible exception!!!")
        # Run the check
        server.check_encryption(mock_strategy)
        # Assert the check was initialized and that the get_encryption was called correctly
        mock_strategy.init_check.assert_called_once_with("encryption")
        server.backup_manager.encryption_manager.get_encryption.assert_called_once()
        # Assert that a message was written to the temp file
        mock_tmp_file.return_value.__enter__.return_value.write.assert_called_once_with(
            "I am a secret message. Encrypt me!"
        )
        # Assert that the encrypt method was called correctly and that the result was
        # was expected
        encryption.encrypt.assert_called_once_with("path/to/tmp/file", "path/to/tmp")
        mock_strategy.result.assert_called_once_with(
            server.config.name,
            False,
            hint="encryption test failed. Check the log file for more details",
        )

        # Case 3: encryption configuration is valid and encrypting also succeeds
        # Mock the strategy, named-temporary file and make the encrypt method succeeds
        mock_strategy = Mock()
        mock_tmp_file.return_value.__enter__.return_value = Mock()
        mock_tmp_file.return_value.__enter__.return_value.name = "path/to/tmp/file"
        server = build_real_server(main_conf={"encryption": "gpg"})
        server.backup_manager.encryption_manager = Mock()
        encryption = (
            server.backup_manager.encryption_manager.get_encryption.return_value
        )
        encryption.encrypt.return_value = "path/to/tmp/file.gpg"
        # Run the check
        server.check_encryption(mock_strategy)
        # Assert the check was initialized and that the get_encryption was called
        mock_strategy.init_check.assert_called_once_with("encryption")
        server.backup_manager.encryption_manager.get_encryption.assert_called_once()
        # Assert that the encrypt method was called correctly and that the encrypted
        # file generated was deleted
        encryption.encrypt.assert_called_once_with("path/to/tmp/file", "path/to/tmp")
        mock_unlink.assert_called_once_with("path/to/tmp/file.gpg")
        # Assert that the result was as expected
        mock_strategy.result.assert_called_once_with(
            server.config.name,
            True,
            hint="encryption test succeeded",
        )

    @pytest.mark.parametrize(
        "backup_compression, compression, encryption, backup_method, worm_mode, hint",
        [
            (
                "gzip",
                None,
                None,
                "postgres",
                "off",
                "compression is not supported when the backup destination is a cloud storage",
            ),
            (
                None,
                "gzip",
                None,
                "postgres",
                "off",
                None,
            ),
            (
                None,
                "pigz",
                None,
                "postgres",
                "off",
                "cloud WAL storage only supports in-memory compression "
                "algorithms (gzip, bzip2, xz, zstd, lz4, snappy). "
                "'pigz' is not supported",
            ),
            (
                None,
                "custom",
                None,
                "postgres",
                "off",
                "cloud WAL storage only supports in-memory compression "
                "algorithms (gzip, bzip2, xz, zstd, lz4, snappy). "
                "'custom' is not supported",
            ),
            (
                None,
                None,
                "gpg",
                "postgres",
                "off",
                "encryption is not supported when the backup destination is a cloud storage",
            ),
            (
                None,
                None,
                None,
                "rsync",
                "off",
                "cloud backup destination is only supported with 'backup_method = postgres' or 'backup_method = local-to-cloud'",
            ),
            (
                None,
                None,
                None,
                "postgres",
                True,
                "WORM mode is not supported when the backup or WAL destination is a cloud storage",
            ),
            (
                None,
                None,
                None,
                "postgres",
                "off",
                None,
            ),
            (
                None,
                None,
                None,
                "local-to-cloud",
                "off",
                None,
            ),
        ],
    )
    @patch("barman.server.Server.get_wal_cloud_interface", new_callable=lambda: Mock())
    @patch(
        "barman.server.Server.get_backup_cloud_interface", new_callable=lambda: Mock()
    )
    @patch("barman.server.Server.use_wal_cloud_storage", new_callable=lambda: True)
    @patch("barman.server.Server.use_backup_cloud_storage", new_callable=lambda: True)
    def test_check_cloud_storage_configuration(
        self,
        _mock_use_backup_cloud,
        _mock_use_wal_cloud,
        _mock_get_backup_cloud_interface,
        _mock_get_wal_cloud_interface,
        backup_compression,
        compression,
        encryption,
        backup_method,
        worm_mode,
        hint,
    ):
        mock_strategy = Mock()
        server = build_real_server(
            main_conf={
                "backup_compression": backup_compression,
                "compression": compression,
                "encryption": encryption,
                "backup_method": backup_method,
                "worm_mode": worm_mode,
            }
        )
        server.check_cloud_storage_configuration(mock_strategy)
        mock_strategy.init_check.assert_called_once_with("cloud storage configuration")
        if hint:
            mock_strategy.result.assert_called_once_with(
                server.config.name, False, hint=hint
            )
        else:
            mock_strategy.result.assert_called_once_with(server.config.name, True)

    @pytest.mark.parametrize("wal_cloud_connectivity", [False, True])
    @pytest.mark.parametrize("backup_cloud_connectivity", [False, True])
    @patch("barman.server.Server.use_wal_cloud_storage", new_callable=lambda: True)
    @patch("barman.server.Server.use_backup_cloud_storage", new_callable=lambda: True)
    def test_check_cloud_storage_configuration_cloud_connectivity(
        self,
        _mock_use_backup_cloud,
        _mock_use_wal_cloud,
        backup_cloud_connectivity,
        wal_cloud_connectivity,
    ):
        """
        Test check_cloud_storage_configuration and make sure it fails when the
        respective cloud provider for backup or WAL is not reachable.
        """
        # Mock a strategy and a server with no problematic configuration
        mock_strategy = Mock()
        server = build_real_server(
            main_conf={
                "backup_compression": "none",
                "compression": None,
                "encryption": None,
                "backup_method": "postgres",
                "worm_mode": "off",
            }
        )
        # Mock the cloud interfaces to return the desired connectivity status
        server.get_backup_cloud_interface = Mock(
            return_value=Mock(test_connectivity=lambda: backup_cloud_connectivity)
        )
        server.get_wal_cloud_interface = Mock(
            return_value=Mock(test_connectivity=lambda: wal_cloud_connectivity)
        )
        # WHEN the check is performed
        server.check_cloud_storage_configuration(mock_strategy)
        # THEN the check is initialized
        mock_strategy.init_check.assert_called_once_with("cloud storage configuration")
        # AND the result and hint messages are as expected
        if not backup_cloud_connectivity:
            mock_strategy.result.assert_any_call(
                server.config.name,
                False,
                hint="Could not connect to the cloud provider for backup storage. "
                "Check your credentials and configuration",
            )
        elif not wal_cloud_connectivity:
            mock_strategy.result.assert_any_call(
                server.config.name,
                False,
                hint="Could not connect to the cloud provider for WAL storage. Check "
                "your credentials and configuration",
            )
        else:
            mock_strategy.result.assert_called_once_with(server.config.name, True)

    @patch("barman.server.Server.use_wal_cloud_storage", new_callable=lambda: False)
    @patch("barman.server.Server.use_backup_cloud_storage", new_callable=lambda: False)
    def test_check_cloud_storage_configuration_no_url_configured(
        self, _mock_use_backup_cloud, use_wal_cloud
    ):
        mock_strategy = Mock()
        server = build_real_server()
        server.check_cloud_storage_configuration(mock_strategy)
        mock_strategy.init_check.assert_not_called()

    def test_check_backup_validity_exceeds_minimum_size(self, server, capsys):
        backup = build_test_backup_info(
            server=server,
            begin_wal="000000020000000000000001",
            end_wal="000000020000000000000001",
            size=43,
        )
        backup.save()

        server.config.last_backup_minimum_size = 42
        strategy = CheckOutputStrategy()
        server.check_backup_validity(strategy)

        assert not strategy.has_error
        out, _err = capsys.readouterr()
        assert (
            "\tbackup minimum size: OK (last backup size 43 B > 42 B minimum)\n" in out
        )

    def test_check_backup_validity_under_minimum_size(self, server, capsys):
        backup = build_test_backup_info(
            server=server,
            begin_wal="000000020000000000000001",
            end_wal="000000020000000000000001",
            size=41,
        )
        backup.save()

        server.config.last_backup_minimum_size = 42
        strategy = CheckOutputStrategy()
        server.check_backup_validity(strategy)

        assert strategy.has_error
        out, _err = capsys.readouterr()
        assert (
            "\tbackup minimum size: FAILED (last backup size 41 B < 42 B minimum)\n"
            in out
        )

    @patch("barman.infofile.LocalBackupInfo.walk_to_root")
    @patch("barman.server.Server.get_children_timelines")
    @patch("barman.server.Server.get_wal_info")
    @patch("barman.backup.BackupManager.get_next_backup")
    @patch("barman.backup.BackupManager.get_previous_backup")
    def test_get_backup_ext_info(
        self,
        prev_backup_mock,
        next_backup_mock,
        wal_info_mock,
        children_timeline_mock,
        walk_to_root_mock,
    ):
        """
        Unit test for the get_backup_ext_info method that creates a dict
        to be used as an input to render outputs.

        This unit tests checks if all fields read or created are present
        in the final dict.

        :param prev_backup_mock: get_previous_backup mock parameter
        :param next_backup_mock: get_next_backup mock parameter
        :param wal_info_mock: get_wal_info mock parameter
        :param children_timeline_mock: get_children_timelines mock parameter
        :param walk_to_root_mock: walk_to_root mock parameter
        """
        prev_backup_id = prev_backup_mock.return_value.backup_id = "12345"
        next_backup_id = next_backup_mock.return_value.backup_id = "12347"
        wal_info_mock.return_value = dict(
            wal_num=1,
            wal_size=1024,
            wal_until_next_num=12,
            wal_until_next_size=1024,
            wal_until_next_compression_ratio=0.5,
            wal_compression_ratio=0.5,
        )
        children_tlis = children_timeline_mock.return_value = [
            mock.Mock(tli="1"),
            mock.Mock(tli="2"),
        ]

        server = build_real_server(main_conf={"backup_options": "concurrent_backup"})

        wtr_list = walk_to_root_mock.return_value = [
            build_test_backup_info(
                backup_id="b%s" % i,
                server=server,
                parent_backup_id=(None if i == 0 else "b" + str(i - 1)),
            )
            for i in range(2)
        ]
        root_backup_id = wtr_list[-1].backup_id
        chain_size = len(wtr_list)

        backup_info = build_test_backup_info(
            server=server,
            backup_id="b2",
            summarize_wal="on",
            cluster_size=2048,
            deduplicated_size=1234,
            systemid="systemid",
            data_checksums="on",
            copy_stats={"analysis_time": 2, "copy_time": 1, "number_of_workers": 2},
            parent_backup_id="b1",
        )
        analysis_time = backup_info.copy_stats["analysis_time"]
        copy_time = backup_info.copy_stats["copy_time"]
        number_of_workers = backup_info.copy_stats["number_of_workers"]
        est_throughput = backup_info.deduplicated_size * copy_time
        ext_info = server.get_backup_ext_info(backup_info)
        key_pairs_check = [
            ("previous_backup_id", prev_backup_id),
            ("next_backup_id", next_backup_id),
            ("retention_policy_status", None),
            ("children_timelines", children_tlis),
            ("copy_time", copy_time),
            ("analysis_time", analysis_time),
            ("estimated_throughput", est_throughput),
            ("number_of_workers", number_of_workers),
            ("mode", backup_info.mode),
            ("parent_backup_id", backup_info.parent_backup_id),
            ("children_backup_ids", backup_info.children_backup_ids),
            ("cluster_size", backup_info.cluster_size),
            ("root_backup_id", root_backup_id),
            ("chain_size", chain_size),
            ("deduplication_ratio", backup_info.deduplication_ratio),
            (
                "est_dedup_size",
                backup_info.cluster_size * backup_info.deduplication_ratio,
            ),
            ("backup_type", backup_info.backup_type),
        ]
        for field in key_pairs_check:
            assert field[0] in ext_info and field[1] == ext_info[field[0]]

    def get_HashableTarfile(self, hash_algorithm=None):
        class HashableTarfile(tarfile.TarFile):
            def __init__(self, hash_algorithm=hash_algorithm, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.hash_algorithm = hash_algorithm

        return HashableTarfile()

    @pytest.mark.parametrize(
        "suffix",
        ["duplicate", "unknown"],
    )
    @patch("barman.server.datetime")
    def test_get_errors_dst(self, mock_datetime, suffix):
        """
        Test the get_errors_dst method generates correct destination paths
        """
        errors_dir = "path/to/errors"
        server = build_real_server(
            main_conf={
                "backup_options": "concurrent_backup",
                "errors_directory": errors_dir,
            }
        )

        # Mock datetime to return a fixed timestamp
        mock_now = Mock()
        mock_now.strftime.return_value = "20260212T093045Z"
        mock_datetime.datetime.now.return_value = mock_now

        filename = "000000010000000000000001"
        result = server.get_errors_dst(filename, suffix)

        # Verify datetime.now was called with timezone.utc
        mock_datetime.datetime.now.assert_called_once_with(mock_datetime.timezone.utc)

        # Verify the returned path has the correct format
        expected = "%s/%s.%s.%s" % (errors_dir, filename, "20260212T093045Z", suffix)
        assert result == expected

    @pytest.mark.parametrize(
        "suffix",
        ["duplicate", "unknown"],
    )
    @patch("barman.server.shutil")
    def test_move_wal_file_to_errors_directory(self, mock_shutil, suffix):
        """
        Test the move_wal_file_to_errors_directory method generates correct destination
        paths and moves the file to the errors directory.
        """
        errors_dir = "path/to/errors"
        server = build_real_server(
            main_conf={
                "backup_options": "concurrent_backup",
                "errors_directory": errors_dir,
            }
        )

        src = "original_file"
        filename = "filename"
        stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        error_dst = "%s/%s.%s.%s" % (errors_dir, filename, stamp, suffix)
        server.move_wal_file_to_errors_directory(src, filename, suffix)
        mock_shutil.move.assert_called_once_with(src, error_dst)
        mock_shutil.copy.assert_not_called()

    # ------------------------------------------------------------------
    # check_archived_wal_range
    # ------------------------------------------------------------------

    def _make_backup_info_with_seg_size(self, xlog_segment_size=None):
        """Return a MagicMock backup_info with the given xlog_segment_size."""
        if xlog_segment_size is None:
            xlog_segment_size = xlog.DEFAULT_XLOG_SEG_SIZE
        backup_info = MagicMock()
        backup_info.xlog_segment_size = xlog_segment_size
        return backup_info

    def _mock_wal_storage(self, server, present_wals):
        """
        Replace *server.wal_storage* with a MagicMock whose ``exists`` method
        returns True for WAL names in *present_wals*.
        """
        present = set(present_wals)
        server.wal_storage = MagicMock()
        server.wal_storage.exists.side_effect = lambda name: name in present

    @patch("barman.server.Server.get_backup")
    @patch("barman.server.Server.get_last_backup_id")
    def test_check_archived_wal_range_complete_sequence(
        self, mock_last_backup_id, mock_get_backup
    ):
        """
        Check that an empty list is returned when all WAL segments in the
        requested range are present in the archive.
        """
        wal_1 = "000000010000000100000001"
        wal_2 = "000000010000000100000002"
        wal_3 = "000000010000000100000003"

        # GIVEN a server whose archive contains the full expected sequence
        server = build_real_server()
        mock_last_backup_id.return_value = "1234567890"
        mock_get_backup.return_value = self._make_backup_info_with_seg_size()
        self._mock_wal_storage(server, [wal_1, wal_2, wal_3])

        # WHEN check_archived_wal_range is called for that exact range
        result = server.check_archived_wal_range(wal_1, wal_3)

        # THEN no missing WALs are reported
        assert result == []

    @patch("barman.server.Server.get_backup")
    @patch("barman.server.Server.get_last_backup_id")
    def test_check_archived_wal_range_missing_wals_returned_in_order(
        self, mock_last_backup_id, mock_get_backup
    ):
        """
        Check that missing WAL segments are returned in sequence order when
        gaps exist in the archive.
        """
        wal_1 = "000000010000000100000001"
        wal_2 = "000000010000000100000002"
        wal_3 = "000000010000000100000003"

        # GIVEN an archive that is missing the middle segment
        server = build_real_server()
        mock_last_backup_id.return_value = "1234567890"
        mock_get_backup.return_value = self._make_backup_info_with_seg_size()
        self._mock_wal_storage(server, [wal_1, wal_3])

        # WHEN the range spanning all three segments is checked
        result = server.check_archived_wal_range(wal_1, wal_3)

        # THEN only the missing middle segment is reported
        assert result == [wal_2]

    @patch("barman.server.Server.get_backup")
    @patch("barman.server.Server.get_last_backup_id")
    def test_check_archived_wal_range_empty_archive(
        self, mock_last_backup_id, mock_get_backup
    ):
        """
        Check that all expected segments are reported when the archive is empty.
        """
        wal_1 = "000000010000000100000001"
        wal_2 = "000000010000000100000002"

        # GIVEN an archive with no WAL files at all
        server = build_real_server()
        mock_last_backup_id.return_value = "1234567890"
        mock_get_backup.return_value = self._make_backup_info_with_seg_size()
        self._mock_wal_storage(server, [])

        # WHEN a two-segment range is checked
        result = server.check_archived_wal_range(wal_1, wal_2)

        # THEN both segments are reported as missing
        assert result == [wal_1, wal_2]

    @patch("barman.server.Server.get_last_backup_id")
    def test_check_archived_wal_range_no_backup_raises(self, mock_last_backup_id):
        """
        Check that WalRangeCheckError is raised when no backup exists in the
        catalog, since the segment size cannot be determined without one.
        """
        wal_1 = "000000010000000100000001"
        wal_2 = "000000010000000100000002"

        # GIVEN a server with no backups in the catalog
        server = build_real_server()
        mock_last_backup_id.return_value = None

        # WHEN the range is checked
        # THEN WalRangeCheckError is raised
        with pytest.raises(WalRangeCheckError):
            server.check_archived_wal_range(wal_1, wal_2)

    @patch("barman.server.Server.get_backup")
    @patch("barman.server.Server.get_last_backup_id")
    def test_check_archived_wal_range_single_segment_present_and_absent(
        self, mock_last_backup_id, mock_get_backup
    ):
        """
        Check that a range containing a single segment works correctly for
        both present and absent cases.
        """
        wal_1 = "000000010000000100000001"

        server = build_real_server()
        mock_last_backup_id.return_value = "1234567890"
        mock_get_backup.return_value = self._make_backup_info_with_seg_size()

        # GIVEN the single segment is present
        self._mock_wal_storage(server, [wal_1])

        # WHEN the single-segment range is checked
        result = server.check_archived_wal_range(wal_1, wal_1)

        # THEN no missing segments are reported
        assert result == []

        # GIVEN the single segment is absent
        self._mock_wal_storage(server, [])

        # WHEN the same range is checked again
        result = server.check_archived_wal_range(wal_1, wal_1)

        # THEN the one missing segment is reported
        assert result == [wal_1]

    @patch("barman.server.Server.get_backup")
    @patch("barman.server.Server.get_last_backup_id")
    def test_check_archived_wal_range_uses_segment_size_from_latest_backup(
        self, mock_last_backup_id, mock_get_backup
    ):
        """
        Check that the xlog segment size from the most recent backup is used
        when computing the sequence, so that non-default segment sizes are
        handled correctly.
        """
        # GIVEN a server whose latest backup uses 1 GiB segments
        server = build_real_server()
        mock_last_backup_id.return_value = "1234567890"
        large_seg_size = 1 << 30  # 1 GiB
        mock_get_backup.return_value = self._make_backup_info_with_seg_size(
            large_seg_size
        )

        # AND the archive only holds the first of two expected segments
        wal_a = "000000010000000100000001"
        wal_b = "000000010000000100000002"
        self._mock_wal_storage(server, [wal_a])

        # WHEN the two-segment range is checked
        result = server.check_archived_wal_range(wal_a, wal_b)

        # THEN the segment size from the backup is used and the missing WAL
        # is correctly identified
        assert result == [wal_b]
        mock_get_backup.assert_called_once_with("1234567890")


class TestCheckStrategy(object):
    """
    Test the different strategies for the results of the check command
    """

    def test_check_output_strategy(self, capsys):
        """
        Test correct output result
        """
        strategy = CheckOutputStrategy()
        # Expected result OK
        strategy.result("test_server_one", True, check="wal_level")
        out, err = capsys.readouterr()
        assert out == "	wal_level: OK\n"
        # Expected result FAILED
        strategy.result("test_server_one", False, check="wal_level")
        out, err = capsys.readouterr()
        assert out == "	wal_level: FAILED\n"

    def test_check_output_strategy_log(self, caplog):
        """
        Test correct output log

        :type caplog: pytest_capturelog.CaptureLogFuncArg
        """
        # See all logs
        caplog.set_level(0)

        strategy = CheckOutputStrategy()
        # Expected result OK
        strategy.result("test_server_one", True, check="wal_level")
        records = list(caplog.records)
        assert len(records) == 1
        record = records.pop()
        assert record.msg == "Check 'wal_level' succeeded for server 'test_server_one'"
        assert record.levelname == "DEBUG"
        # Expected result FAILED
        strategy = CheckOutputStrategy()
        strategy.result("test_server_one", False, check="wal_level")
        strategy.result("test_server_one", False, check="backup maximum age")
        records = list(caplog.records)
        assert len(records) == 3
        record = records.pop()
        assert record.levelname == "ERROR"
        assert (
            record.msg
            == "Check 'backup maximum age' failed for server 'test_server_one'"
        )
        record = records.pop()
        assert record.levelname == "ERROR"
        assert record.msg == "Check 'wal_level' failed for server 'test_server_one'"

    def test_check_strategy(self, capsys):
        """
        Test correct values result

        :type capsys: pytest
        """
        strategy = CheckStrategy()
        # Expected no errors
        strategy.result("test_server_one", True, check="wal_level")
        strategy.result("test_server_one", True, check="archive_mode")
        assert ("", "") == capsys.readouterr()
        assert strategy.has_error is False
        assert strategy.check_result
        assert len(strategy.check_result) == 2
        # Expected two errors
        strategy = CheckStrategy()
        strategy.result("test_server_one", False, check="wal_level")
        strategy.result("test_server_one", False, check="archive_mode")
        assert ("", "") == capsys.readouterr()
        assert strategy.has_error is True
        assert strategy.check_result
        assert len(strategy.check_result) == 2
        assert (
            len([result for result in strategy.check_result if not result.status]) == 2
        )
        # Test Non blocking error behaviour (one non blocking error)
        strategy = CheckStrategy()
        strategy.result("test_server_one", False, check="backup maximum age")
        strategy.result("test_server_one", True, check="archive mode")
        assert ("", "") == capsys.readouterr()
        assert strategy.has_error is False
        assert strategy.check_result
        assert len(strategy.check_result) == 2
        assert (
            len([result for result in strategy.check_result if not result.status]) == 1
        )

        # Test Non blocking error behaviour (2 errors one is non blocking)
        strategy = CheckStrategy()
        strategy.result("test_server_one", False, check="backup maximum age")
        strategy.result("test_server_one", False, check="archive mode")
        assert ("", "") == capsys.readouterr()
        assert strategy.has_error is True
        assert strategy.check_result
        assert len(strategy.check_result) == 2
        assert (
            len([result for result in strategy.check_result if not result.status]) == 2
        )

    def test_check_strategy_log(self, caplog):
        """
        Test correct log

        :type caplog: pytest_capturelog.CaptureLogFuncArg
        """
        # See all logs
        caplog.set_level(0)

        strategy = CheckStrategy()
        # Expected result OK
        strategy.result("test_server_one", True, check="wal_level")
        records = list(caplog.records)
        assert len(records) == 1
        record = records.pop()
        assert record.msg == "Check 'wal_level' succeeded for server 'test_server_one'"
        assert record.levelname == "DEBUG"
        # Expected result FAILED
        strategy.result("test_server_one", False, check="wal_level")
        records = list(caplog.records)
        assert len(records) == 2
        record = records.pop()
        assert record.levelname == "ERROR"
        assert record.msg == "Check 'wal_level' failed for server 'test_server_one'"

    def test_get_wal_cloud_interface(self):
        pass

    def test_get_backup_cloud_interface(self):
        pass

    def test_get_shared_backup_cloud_interface(self):
        # GIVEN a server whose backup cloud interface is built on demand
        server = build_real_server()
        with patch.object(
            server, "get_backup_cloud_interface", side_effect=lambda: Mock()
        ) as mock_get:
            # WHEN the shared interface is asked for several times
            first = server.get_shared_backup_cloud_interface()
            second = server.get_shared_backup_cloud_interface()
        # THEN it is built only once, and the same object is returned
        assert first is second
        mock_get.assert_called_once_with()


class TestExportBackup(object):
    """Test class for Server.export_backup."""

    @patch("os.rename")
    @patch("barman.server.file_hash", return_value="abc12345")
    @patch("barman.server.get_barman_system_info")
    def test_export_backup_success(
        self, mock_get_system_info, mock_file_hash, mock_rename, tmpdir
    ):
        """
        Test that export_backup orchestrates the export process correctly.
        """
        # GIVEN a server with a valid backup
        output_directory = tmpdir.mkdir("export")

        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
        )

        backup_info = build_test_backup_info(
            backup_id="20240101T120000",
            server=server,
        )

        # AND identity data and system info are available
        identity_data = {"systemid": "1234567890"}
        mock_get_system_info.return_value = {"barman_ver": "3.10.0"}

        # WHEN export_backup is called
        with patch.object(server, "read_identity_file", return_value=identity_data):
            with patch.object(server.backup_manager, "export_backup") as mock_export:
                server.export_backup(backup_info, output_directory.strpath)

        # THEN backup_manager.export_backup was called with correct arguments
        mock_export.assert_called_once()
        call_args = mock_export.call_args
        assert call_args[0][0] == backup_info
        assert call_args[0][1].startswith(output_directory.strpath)
        assert call_args[0][1].endswith(".tmp")
        assert call_args[0][2] == identity_data
        assert call_args[0][3] == {"barman_ver": "3.10.0"}
        assert call_args[1]["compression"] is None
        assert call_args[1]["compression_level"] is None

        # AND file_hash was called on the temp file
        mock_file_hash.assert_called_once()

        # AND os.rename was called with correct temp and final paths
        mock_rename.assert_called_once()
        rename_args = mock_rename.call_args[0]
        assert rename_args[0].endswith(".tmp")
        assert rename_args[1].endswith(".tar")
        assert "abc12345" in rename_args[1]

    @pytest.mark.parametrize(
        "compression,expected_ext",
        [
            (None, ".tar"),
            ("gzip", ".tar.gz"),
            ("bzip2", ".tar.bz2"),
            ("xz", ".tar.xz"),
        ],
    )
    @patch("os.rename")
    @patch("barman.server.file_hash", return_value="abc12345")
    @patch("barman.server.get_barman_system_info")
    def test_export_backup_compression_extension(
        self,
        mock_get_system_info,
        mock_file_hash,
        mock_rename,
        compression,
        expected_ext,
        tmpdir,
    ):
        """
        Test that export_backup produces the correct file extension and forwards
        compression options to backup_manager.export_backup.
        """
        # GIVEN a server with a valid backup
        output_directory = tmpdir.mkdir("export")

        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
        )

        backup_info = build_test_backup_info(
            backup_id="20240101T120000",
            server=server,
        )

        # AND identity data and system info are available
        identity_data = {"systemid": "1234567890"}
        mock_get_system_info.return_value = {"barman_ver": "3.10.0"}

        # WHEN export_backup is called with the specified compression
        with patch.object(server, "read_identity_file", return_value=identity_data):
            with patch.object(server.backup_manager, "export_backup") as mock_export:
                server.export_backup(
                    backup_info,
                    output_directory.strpath,
                    compression=compression,
                    compression_level=5,
                )

        # THEN backup_manager.export_backup receives the compression arguments
        call_kwargs = mock_export.call_args[1]
        assert call_kwargs["compression"] == compression
        assert call_kwargs["compression_level"] == 5

        # AND os.rename produces a file with the correct extension
        rename_args = mock_rename.call_args[0]
        assert rename_args[1].endswith(expected_ext)

    def test_export_backup_no_identity_returns_error(self, tmpdir, capsys):
        """
        Test that export_backup returns early with an error when no identity
        file exists.
        """
        # GIVEN a server without an identity file
        backup_dir = tmpdir.mkdir("base")
        output_directory = tmpdir.mkdir("export")

        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "basebackups_directory": backup_dir.strpath,
            },
        )

        backup_info = build_test_backup_info(
            backup_id="20240101T120000",
            server=server,
        )

        # WHEN export_backup is called with no identity file
        with patch.object(server, "read_identity_file", return_value={}):
            server.export_backup(backup_info, output_directory.strpath)

        # THEN no tarball is created
        export_files = [
            f for f in os.listdir(output_directory.strpath) if f.endswith(".tar")
        ]
        assert len(export_files) == 0

        # AND an error message is displayed
        out, err = capsys.readouterr()
        assert "No identity file found" in err
        assert "identity file is required" in err

    def test_export_backup_cloud_storage_returns_error(self, tmpdir, capsys):
        """
        Test that export_backup returns early with an error when cloud storage
        is configured.
        """
        # GIVEN a server with cloud storage configured
        output_directory = tmpdir.mkdir("export")

        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
        )

        backup_info = build_test_backup_info(
            backup_id="20240101T120000",
            server=server,
        )

        # AND cloud storage is configured
        with patch.object(
            type(server), "use_backup_cloud_storage", new_callable=PropertyMock
        ) as mock_cloud:
            mock_cloud.return_value = True
            # WHEN export_backup is called
            server.export_backup(backup_info, output_directory.strpath)

        # THEN no tarball is created
        export_files = [
            f for f in os.listdir(output_directory.strpath) if f.endswith(".tar")
        ]
        assert len(export_files) == 0

        # AND an error message is displayed
        out, err = capsys.readouterr()
        assert "not supported for cloud storage" in err

    def test_export_backup_cleanup_on_failure(self, tmpdir):
        """
        Test that export_backup cleans up temp file on failure.
        """
        # GIVEN a server
        backup_dir = tmpdir.mkdir("base")
        output_directory = tmpdir.mkdir("export")

        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "basebackups_directory": backup_dir.strpath,
            },
        )

        backup_info = build_test_backup_info(
            backup_id="20240101T120000",
            server=server,
        )

        # AND the backup_manager.export_backup will raise an exception
        with patch.object(
            server.backup_manager, "export_backup", side_effect=Exception("Test error")
        ):
            with patch.object(
                server, "read_identity_file", return_value={"systemid": "1234567890"}
            ):
                # WHEN export_backup is called
                # THEN an exception is raised
                with pytest.raises(Exception, match="Test error"):
                    server.export_backup(backup_info, output_directory.strpath)

        # AND no files are left in the export directory
        assert len(os.listdir(output_directory.strpath)) == 0

    @pytest.mark.parametrize(
        "lock_exception, expected_message",
        [
            (LockFileBusy(), "Another backup operation is already running"),
            (LockFilePermissionDenied(), "Permission denied while acquiring"),
            (LockFileException("disk full"), "Unable to acquire backup export lock"),
        ],
    )
    def test_export_backup_lock_acquisition_failure(
        self, tmpdir, capsys, lock_exception, expected_message
    ):
        """
        Test that export_backup reports a clear error when acquiring the
        source-backup lock fails, and does not propagate the exception.
        """
        # GIVEN a server with valid identity
        backup_dir = tmpdir.mkdir("base")
        output_directory = tmpdir.mkdir("export")

        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
            main_conf={
                "basebackups_directory": backup_dir.strpath,
            },
        )

        backup_info = build_test_backup_info(
            backup_id="20240101T120000",
            server=server,
        )

        identity_data = {"systemid": "1234567890"}

        # WHEN export_backup is called and acquiring ServerBackupIdLock raises
        # the given LockFile* exception
        with patch.object(server, "read_identity_file", return_value=identity_data):
            with patch("barman.server.ServerBackupIdLock") as mock_lock_cls:
                mock_lock_cls.return_value.__enter__.side_effect = lock_exception
                # THEN no exception is propagated
                server.export_backup(backup_info, output_directory.strpath)

        # AND the right error message is reported
        out, err = capsys.readouterr()
        assert expected_message in err


class TestImportBackup(object):
    """Test class for Server.import_backup."""

    def test_import_backup_success(self, tmpdir):
        """
        Test that import_backup orchestrates the import process correctly.
        """
        # GIVEN a server with a valid identity file
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
        )

        identity_data = {"systemid": "1234567890", "version": "15"}
        input_tarball = "/some/backup.tar"

        # WHEN import_backup is called
        with patch.object(server, "read_identity_file", return_value=identity_data):
            with patch.object(server, "_make_directories"):
                with patch.object(
                    server,
                    "_validate_import_tarball_name",
                    return_value="20240101T120000",
                ):
                    with patch.object(
                        server.backup_manager, "import_backup"
                    ) as mock_import:
                        server.import_backup(input_tarball)

        # THEN backup_manager.import_backup was called with correct arguments
        mock_import.assert_called_once_with(
            input_tarball, identity_data, "20240101T120000"
        )

    def test_import_backup_no_identity_returns_error(self, tmpdir, capsys):
        """
        Test that import_backup returns early with an error when no identity
        file exists.
        """
        # GIVEN a server without an identity file
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
        )

        # WHEN import_backup is called with no identity file
        with patch.object(server, "read_identity_file", return_value={}):
            with patch.object(server.backup_manager, "import_backup") as mock_import:
                server.import_backup("/some/backup.tar")

        # THEN an error message is displayed
        out, err = capsys.readouterr()
        assert "No identity file found" in err
        assert "identity file is required" in err

        # AND backup_manager.import_backup was NOT called
        mock_import.assert_not_called()

    def test_import_backup_cloud_storage_returns_error(self, tmpdir, capsys):
        """
        Test that import_backup returns early with an error when cloud storage
        is configured.
        """
        # GIVEN a server with cloud storage configured
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
        )

        # AND cloud storage is configured
        with patch.object(
            type(server), "use_backup_cloud_storage", new_callable=PropertyMock
        ) as mock_cloud:
            mock_cloud.return_value = True
            # WHEN import_backup is called
            server.import_backup("/some/backup.tar")

        # THEN an error message is displayed
        out, err = capsys.readouterr()
        assert "not supported for cloud storage" in err

    def test_import_backup_make_directories_failure(self, tmpdir, capsys):
        """
        Test that import_backup returns early with an error when directory
        creation fails.
        """
        # GIVEN a server with valid identity
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
        )

        identity_data = {"systemid": "1234567890"}
        os_error = OSError(13, "Permission denied")
        os_error.filename = "/some/dir"

        # WHEN import_backup is called and _make_directories fails
        with patch.object(server, "read_identity_file", return_value=identity_data):
            with patch.object(server, "_make_directories", side_effect=os_error):
                server.import_backup("/some/backup.tar")

        # THEN an error message is displayed
        out, err = capsys.readouterr()
        assert "Failed to create backup directory" in err

    def test_import_backup_invalid_tarball_name_returns_error(self, tmpdir):
        """
        Test that import_backup returns early when the tarball filename
        does not pass validation.
        """
        # GIVEN a server with valid identity
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
        )

        identity_data = {"systemid": "1234567890"}

        # WHEN import_backup is called with an invalid filename
        with patch.object(server, "read_identity_file", return_value=identity_data):
            with patch.object(server, "_make_directories"):
                with patch.object(
                    server, "_validate_import_tarball_name", return_value=None
                ):
                    with patch.object(
                        server.backup_manager, "import_backup"
                    ) as mock_import:
                        server.import_backup("/some/bad-name.tar")

        # THEN backup_manager.import_backup was NOT called
        mock_import.assert_not_called()

    @pytest.mark.parametrize(
        "extension",
        [".tar", ".tar.gz", ".tar.bz2", ".tar.xz"],
    )
    def test_validate_import_tarball_name_valid(self, tmpdir, extension):
        """
        Test that _validate_import_tarball_name returns the backup_id for a
        tarball with a valid filename and matching checksum, for each of the
        supported tarball extensions.
        """
        # GIVEN a server
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
        )

        # AND a tarball with a valid export filename and matching checksum
        tarball_path = tmpdir.join(
            "backup-export-main-20240101T120000-20240101T130000-abcd1234" + extension
        ).strpath
        with open(tarball_path, "wb") as f:
            f.write(b"test content")

        # AND the checksum matches
        with patch("barman.server.file_hash", return_value="abcd1234" + "0" * 56):
            # WHEN _validate_import_tarball_name is called
            result = server._validate_import_tarball_name(tarball_path)

        # THEN it returns the backup_id
        assert result == "20240101T120000"

    def test_validate_import_tarball_name_invalid_pattern(self, tmpdir, capsys):
        """
        Test that _validate_import_tarball_name returns None for a filename
        that doesn't match the expected pattern.
        """
        # GIVEN a server
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
        )

        # AND a tarball with an invalid filename
        tarball_path = tmpdir.join("random-backup.tar").strpath
        with open(tarball_path, "wb") as f:
            f.write(b"test content")

        # WHEN _validate_import_tarball_name is called
        result = server._validate_import_tarball_name(tarball_path)

        # THEN it returns None
        assert result is None

        # AND an error about the filename format is displayed
        out, err = capsys.readouterr()
        assert "does not match the expected export format" in err

    def test_validate_import_tarball_name_checksum_mismatch(self, tmpdir, capsys):
        """
        Test that _validate_import_tarball_name returns None when the
        embedded checksum does not match the file's actual checksum.
        """
        # GIVEN a server
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
        )

        # AND a tarball with a valid filename but wrong checksum
        tarball_path = tmpdir.join(
            "backup-export-main-20240101T120000-20240101T130000-abcd1234.tar"
        ).strpath
        with open(tarball_path, "wb") as f:
            f.write(b"test content")

        # AND the actual checksum is different
        with patch("barman.server.file_hash", return_value="deadbeef" + "0" * 56):
            # WHEN _validate_import_tarball_name is called
            result = server._validate_import_tarball_name(tarball_path)

        # THEN it returns None
        assert result is None

        # AND an error about checksum mismatch is displayed
        out, err = capsys.readouterr()
        assert "checksum mismatch" in err.lower()
        assert "abcd1234" in err
        assert "deadbeef" in err

    @pytest.mark.parametrize(
        "filename",
        [
            "backup-export-.tar",
            "backup-export-main-20240101T120000-abcd1234.tar",
            "backup-export-main-20240101T120000-20240101T130000-abcd1234.zip",
            "backup-export-main-20240101T120000-20240101T130000-abcd1234.tar.zst",
            "not-an-export.tar",
        ],
    )
    def test_validate_import_tarball_name_rejects_bad_patterns(self, tmpdir, filename):
        """
        Test that _validate_import_tarball_name rejects various malformed
        filenames.
        """
        # GIVEN a server
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
        )

        # AND a tarball with a malformed filename
        tarball_path = tmpdir.join(filename).strpath
        with open(tarball_path, "wb") as f:
            f.write(b"test content")

        # WHEN _validate_import_tarball_name is called
        result = server._validate_import_tarball_name(tarball_path)

        # THEN it returns None
        assert result is None

    def test_validate_import_tarball_name_server_with_hyphens(self, tmpdir):
        """
        Test that _validate_import_tarball_name correctly handles server
        names containing hyphens.
        """
        # GIVEN a server whose name contains hyphens
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
        )
        server.config.name = "my-pg-server"

        # AND a tarball with that hyphenated server name
        tarball_path = tmpdir.join(
            "backup-export-my-pg-server-20240101T120000-20240101T130000-abcd1234.tar"
        ).strpath
        with open(tarball_path, "wb") as f:
            f.write(b"test content")

        # AND the checksum matches
        with patch("barman.server.file_hash", return_value="abcd1234" + "0" * 56):
            # WHEN _validate_import_tarball_name is called
            result = server._validate_import_tarball_name(tarball_path)

        # THEN it returns the backup_id
        assert result == "20240101T120000"

    def test_validate_import_tarball_name_wrong_server(self, tmpdir, capsys):
        """
        Test that _validate_import_tarball_name rejects a tarball exported
        from a different server.
        """
        # GIVEN a server
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
        )

        # AND a tarball exported from a different server
        tarball_path = tmpdir.join(
            "backup-export-other-server-20240101T120000-20240101T130000-abcd1234.tar"
        ).strpath
        with open(tarball_path, "wb") as f:
            f.write(b"test content")

        # WHEN _validate_import_tarball_name is called
        result = server._validate_import_tarball_name(tarball_path)

        # THEN it returns None
        assert result is None

        # AND an error about the filename format is displayed
        out, err = capsys.readouterr()
        assert "does not match the expected export format" in err

    @pytest.mark.parametrize(
        "lock_exception, expected_message",
        [
            (LockFileBusy(), "Another backup operation is already running"),
            (LockFilePermissionDenied(), "Permission denied while acquiring"),
            (LockFileException("disk full"), "Unable to acquire backup import lock"),
        ],
    )
    def test_import_backup_lock_acquisition_failure(
        self, tmpdir, capsys, lock_exception, expected_message
    ):
        """
        Test that import_backup reports a clear error when lock acquisition
        (or any operation under the lock) raises a LockFile* exception, and
        does not propagate the exception.
        """
        # GIVEN a server with valid identity
        server = build_real_server(
            global_conf={"barman_lock_directory": tmpdir.mkdir("lock").strpath},
        )
        identity_data = {"systemid": "1234567890", "version": "15"}

        # WHEN import_backup is called and the operation under the lock raises
        # the given LockFile* exception
        with patch.object(server, "read_identity_file", return_value=identity_data):
            with patch.object(server, "_make_directories"):
                with patch.object(
                    server,
                    "_validate_import_tarball_name",
                    return_value="20240101T120000",
                ):
                    with patch.object(
                        server.backup_manager,
                        "import_backup",
                        side_effect=lock_exception,
                    ):
                        # THEN no exception is propagated
                        server.import_backup("/some/backup.tar")

        # AND the right error message is reported
        out, err = capsys.readouterr()
        assert expected_message in err
