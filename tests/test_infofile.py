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

import copy
import io
import json
import os
import warnings
from datetime import datetime

import mock
import pytest
from dateutil.tz import tzlocal, tzoffset
from mock import PropertyMock, patch
from testing_helpers import (
    build_backup_manager,
    build_mocked_server,
    build_real_server,
    build_test_backup_info,
)

from barman import xlog
from barman.cloud_providers.aws_s3 import AwsSnapshotMetadata, AwsSnapshotsInfo
from barman.cloud_providers.azure_blob_storage import (
    AzureSnapshotMetadata,
    AzureSnapshotsInfo,
)
from barman.cloud_providers.google_cloud_storage import (
    GcpSnapshotMetadata,
    GcpSnapshotsInfo,
)
from barman.infofile import (
    BackupInfo,
    CloudLocalBackupInfo,
    Field,
    FieldListFile,
    LocalBackupInfo,
    Tablespace,
    VolatileBackupInfo,
    WalFileInfo,
    dump_backup_ids,
    load_backup_ids,
    load_datetime_tz,
    load_tablespace_list,
)

BASE_BACKUP_INFO = """backup_label=None
begin_offset=40
begin_time=2014-12-22 09:25:22.561207+01:00
begin_wal=000000010000000000000004
begin_xlog=0/4000028
children_backup_ids=20260214T005129,20260214T014325
config_file=/fakepath/postgresql.conf
end_offset=184
end_time=2014-12-22 09:25:27.410470+01:00
end_wal=000000010000000000000004
end_xlog=0/40000B8
error=None
hba_file=/fakepath/pg_hba.conf
ident_file=/fakepath/pg_ident.conf
mode=default
parent_backup_id=None
pgdata=/fakepath/data
server_name=fake-9.4-server
size=20935690
status=DONE
tablespaces=[('fake_tbs', 16384, '/fake_tmp/tbs')]
timeline=1
version=90400"""


def test_load_datetime_tz():
    """
    Unit test for load_datetime_tz function

    This test covers all load_datetime_tz code with correct parameters
    and checks that a ValueError is raised when called with a bad parameter.
    """
    # try to load a tz-less timestamp
    assert load_datetime_tz("2012-12-15 10:14:51.898000") == datetime(
        2012, 12, 15, 10, 14, 51, 898000, tzinfo=tzlocal()
    )

    # try to load a tz-aware timestamp
    assert load_datetime_tz("2012-12-15 10:14:51.898000 +0100") == datetime(
        2012, 12, 15, 10, 14, 51, 898000, tzinfo=tzoffset("GMT+1", 3600)
    )

    # try to load an incorrect date
    with pytest.raises(ValueError):
        load_datetime_tz("Invalid datetime")


@pytest.mark.parametrize(
    ("input", "expected"),
    [
        (None, None),
        (["SOME_BACKUP_ID"], "SOME_BACKUP_ID"),
        (["SOME_BACKUP_ID_1", "SOME_BACKUP_ID_2"], "SOME_BACKUP_ID_1,SOME_BACKUP_ID_2"),
    ],
)
def test_dump_backup_ids(input, expected):
    """
    Unit tests for :func:`dump_backup_ids`.
    """
    assert dump_backup_ids(input) == expected


@pytest.mark.parametrize(
    ("input", "expected"),
    [
        (None, None),
        ("SOME_BACKUP_ID", ["SOME_BACKUP_ID"]),
        ("SOME_BACKUP_ID_1,SOME_BACKUP_ID_2", ["SOME_BACKUP_ID_1", "SOME_BACKUP_ID_2"]),
    ],
)
def test_load_backup_ids(input, expected):
    """
    Unit tests for :func:`load_backup_ids`.
    """
    assert load_backup_ids(input) == expected


@pytest.mark.parametrize(
    ("input", "expected"),
    [
        ("[]", None),
        ("[('tbs1', 16384, '/tbs1')]", [Tablespace("tbs1", 16384, "/tbs1")]),
        (
            "[('tbs1', 16384, '/tbs1'), ('tbs2', 16385, '/tbs2')]",
            [Tablespace("tbs1", 16384, "/tbs1"), Tablespace("tbs2", 16385, "/tbs2")],
        ),
    ],
)
def test_load_tablespace_list(input, expected):
    """
    Unit tests for :func:`load_tablespace_list`.
    """
    assert load_tablespace_list(input) == expected


@pytest.mark.parametrize("oid", ["'16384'", "'../../outside'", "16384.0", "None"])
def test_load_tablespace_list_invalid_oid(oid):
    """
    Unit tests for :func:`load_tablespace_list` with an OID that is not an integer.
    """
    with pytest.raises(ValueError, match="invalid OID .* 'tbs2'"):
        load_tablespace_list("[('tbs1', 16384, '/tbs1'), ('tbs2', %s, '/tbs2')]" % oid)


# noinspection PyMethodMayBeStatic
class TestField(object):
    def test_field_creation(self):
        field = Field("test_field")
        assert field

    def test_field_with_arguments(self):
        dump_function = str
        load_function = int
        default = 10
        docstring = "Test Docstring"
        field = Field("test_field", dump_function, load_function, default, docstring)
        assert field
        assert field.name == "test_field"
        assert field.to_str == dump_function
        assert field.from_str == load_function
        assert field.default == default
        assert field.__doc__ == docstring

    def test_field_dump_decorator(self):
        test_field = Field("test_field")
        dump_function = str
        test_field = test_field.dump(dump_function)
        assert test_field.to_str == dump_function

    def test_field_load_decorator(self):
        test_field = Field("test_field")
        load_function = int
        test_field = test_field.dump(load_function)
        assert test_field.to_str == load_function


class DummyFieldListFile(FieldListFile):
    dummy = Field("dummy", dump=str, load=int, default=12, doc="dummy_field")


class HideIfNullFieldListFile(FieldListFile):
    dummy = Field("dummy", dump=str, load=int, default=None, doc="dummy_field")
    _hide_if_null = "dummy"


# noinspection PyMethodMayBeStatic
class TestFieldListFile(object):
    def test_field_list_file_creation(self):
        with pytest.raises(AttributeError):
            FieldListFile(test_argument=11)

        field = FieldListFile()
        assert field

    def test_subclass_creation(self):
        with pytest.raises(AttributeError):
            DummyFieldListFile(test_argument=11)

        field = DummyFieldListFile()
        assert field
        assert field.dummy == 12

        field = DummyFieldListFile(dummy=13)
        assert field
        assert field.dummy == 13

    def test_subclass_access(self):
        dummy = DummyFieldListFile()

        dummy.dummy = 14

        assert dummy.dummy == 14

        with pytest.raises(AttributeError):
            del dummy.dummy

    def test_subclass_load(self, tmpdir):
        tmp_file = tmpdir.join("test_file")
        tmp_file.write("dummy=15\n")
        dummy = DummyFieldListFile()
        dummy.load(tmp_file.strpath)
        assert dummy.dummy == 15

    def test_subclass_save(self, tmpdir):
        tmp_file = tmpdir.join("test_file")
        dummy = DummyFieldListFile(dummy=16)
        dummy.save(tmp_file.strpath)
        assert "dummy=16" in tmp_file.read()

    def test_subclass_from_meta_file(self, tmpdir):
        tmp_file = tmpdir.join("test_file")
        tmp_file.write("dummy=17\n")
        dummy = DummyFieldListFile.from_meta_file(tmp_file.strpath)
        assert dummy.dummy == 17

    def test_subclass_items(self):
        dummy = DummyFieldListFile()
        dummy.dummy = 18
        assert list(dummy.items()) == [("dummy", "18")]

    def test_subclass_repr(self):
        dummy = DummyFieldListFile()
        dummy.dummy = 18
        assert repr(dummy) == "DummyFieldListFile(dummy='18')"

    def test_hide_if_null_when_null(self, tmpdir):
        # GIVEN a FieldListFile where the only field should be hidden if null
        dummy = HideIfNullFieldListFile()

        # WHEN the field is not set
        # THEN the field is not included in the items
        assert list(dummy.items()) == []

        # AND the field is not included in the repr
        assert repr(dummy) == "HideIfNullFieldListFile()"

        # AND the field is not saved
        tmp_file = tmpdir.join("test_file")
        dummy.save(tmp_file.strpath)
        assert "dummy" not in tmp_file.read()

    def test_hide_if_null_when_not_null(self, tmpdir):
        # GIVEN a FieldListFile where the only field should be hidden if null
        dummy = HideIfNullFieldListFile()

        # WHEN the field is set
        dummy_value = 32
        dummy.dummy = dummy_value

        # THEN the field is included in the items
        assert list(dummy.items()) == [("dummy", "%s" % dummy_value)]

        # AND the field is included in the repr
        assert repr(dummy) == "HideIfNullFieldListFile(dummy='%s')" % dummy_value

        # AND the field is saved
        tmp_file = tmpdir.join("test_file")
        dummy.save(tmp_file.strpath)
        assert "dummy=%s" % dummy_value in tmp_file.read()


# noinspection PyMethodMayBeStatic
class TestWalFileInfo(object):
    @mock.patch("barman.encryption.EncryptionManager")
    @mock.patch("barman.compression.CompressionManager")
    def test_from_file_no_compression(
        self, mock_compression_manager, mock_encryption_manager, tmpdir
    ):
        tmp_file = tmpdir.join("000000000000000000000001")
        tmp_file.write("dummy_content\n")
        stat = os.stat(tmp_file.strpath)
        wfile_info = WalFileInfo.from_file(
            filename=tmp_file.strpath,
            compression_manager=mock_compression_manager,
            encryption_manager=mock_encryption_manager,
        )
        assert wfile_info.name == tmp_file.basename
        assert wfile_info.size == stat.st_size
        assert wfile_info.time == stat.st_mtime
        assert wfile_info.filename == "%s.meta" % tmp_file.strpath
        assert wfile_info.relpath() == ("0000000000000000/000000000000000000000001")

    @mock.patch("barman.encryption.EncryptionManager")
    @mock.patch("barman.compression.CompressionManager")
    def test_from_file_compression(
        self, mock_compression_manager, mock_encryption_manager, tmpdir
    ):
        # prepare
        mock_compression_manager.identify_compression.return_value = "test_compression"

        tmp_file = tmpdir.join("000000000000000000000001")
        tmp_file.write("dummy_content\n")
        wfile_info = WalFileInfo.from_file(
            filename=tmp_file.strpath,
            compression_manager=mock_compression_manager,
            encryption_manager=mock_encryption_manager,
            encryption=None,
        )
        assert wfile_info.name == tmp_file.basename
        assert wfile_info.size == tmp_file.size()
        assert wfile_info.time == tmp_file.mtime()
        assert wfile_info.filename == "%s.meta" % tmp_file.strpath
        assert wfile_info.encryption is None
        assert wfile_info.compression == "test_compression"
        assert wfile_info.relpath() == ("0000000000000000/000000000000000000000001")

    @mock.patch("barman.encryption.EncryptionManager")
    @mock.patch("barman.compression.CompressionManager")
    def test_from_file_unidentified_compression(
        self, mock_compression_manager, mock_encryption_manager, tmpdir
    ):
        # prepare
        mock_compression_manager.identify_compression.return_value = None
        tmp_file = tmpdir.join("00000001000000E500000064")
        tmp_file.write("dummy_content\n")
        wfile_info = WalFileInfo.from_file(
            filename=tmp_file.strpath,
            compression_manager=mock_compression_manager,
            unidentified_compression="test_unidentified_compression",
            encryption_manager=mock_encryption_manager,
            encryption=None,
        )
        assert wfile_info.name == tmp_file.basename
        assert wfile_info.size == tmp_file.size()
        assert wfile_info.time == tmp_file.mtime()
        assert wfile_info.filename == "%s.meta" % tmp_file.strpath
        assert wfile_info.encryption is None
        assert wfile_info.compression == "test_unidentified_compression"
        assert wfile_info.relpath() == ("00000001000000E5/00000001000000E500000064")

    @mock.patch("barman.encryption.EncryptionManager")
    @mock.patch("barman.compression.CompressionManager")
    def test_from_file_override_compression(
        self, mock_compression_manager, mock_encryption_manager, tmpdir
    ):
        # prepare
        mock_compression_manager.identify_compression.return_value = None

        tmp_file = tmpdir.join("000000000000000000000001")
        tmp_file.write("dummy_content\n")
        wfile_info = WalFileInfo.from_file(
            filename=tmp_file.strpath,
            compression_manager=mock_compression_manager,
            compression="test_override_compression",
            encryption_manager=mock_encryption_manager,
            encryption=None,
        )
        assert wfile_info.name == tmp_file.basename
        assert wfile_info.size == tmp_file.size()
        assert wfile_info.time == tmp_file.mtime()
        assert wfile_info.filename == "%s.meta" % tmp_file.strpath
        assert wfile_info.encryption is None
        assert wfile_info.compression == "test_override_compression"
        assert wfile_info.relpath() == ("0000000000000000/000000000000000000000001")

    @mock.patch("barman.encryption.EncryptionManager")
    @mock.patch("barman.compression.CompressionManager")
    def test_from_file_override(
        self, compression_manager, mock_encryption_manager, tmpdir
    ):
        # prepare
        compression_manager.identify_compression.return_value = None
        compression_manager.unidentified_compression = None
        mock_encryption_manager.identify_encryption.return_vale = None
        tmp_file = tmpdir.join("000000000000000000000001")
        tmp_file.write("dummy_content\n")

        wfile_info = WalFileInfo.from_file(
            filename=tmp_file.strpath,
            compression_manager=compression_manager,
            name="000000000000000000000002",
            encryption_manager=mock_encryption_manager,
            encryption=None,
        )
        assert wfile_info.name == "000000000000000000000002"
        assert wfile_info.size == tmp_file.size()
        assert wfile_info.time == tmp_file.mtime()
        assert wfile_info.filename == "%s.meta" % tmp_file.strpath
        assert wfile_info.compression is None
        assert wfile_info.encryption is None
        assert wfile_info.relpath() == ("0000000000000000/000000000000000000000002")

        wfile_info = WalFileInfo.from_file(
            filename=tmp_file.strpath,
            compression_manager=compression_manager,
            size=42,
            encryption_manager=mock_encryption_manager,
            encryption=None,
        )
        assert wfile_info.name == tmp_file.basename
        assert wfile_info.size == 42
        assert wfile_info.time == tmp_file.mtime()
        assert wfile_info.filename == "%s.meta" % tmp_file.strpath
        assert wfile_info.compression is None
        assert wfile_info.encryption is None
        assert wfile_info.relpath() == ("0000000000000000/000000000000000000000001")

        wfile_info = WalFileInfo.from_file(
            filename=tmp_file.strpath,
            compression_manager=compression_manager,
            time=43,
            encryption_manager=mock_encryption_manager,
            encryption=None,
        )
        assert wfile_info.name == tmp_file.basename
        assert wfile_info.size == tmp_file.size()
        assert wfile_info.time == 43
        assert wfile_info.filename == "%s.meta" % tmp_file.strpath
        assert wfile_info.compression is None
        assert wfile_info.encryption is None
        assert wfile_info.relpath() == ("0000000000000000/000000000000000000000001")

    @mock.patch("barman.encryption.EncryptionManager")
    def test_from_file_encryption(self, mock_encryption_manager, tmpdir):
        # prepare
        mock_encryption_manager.identify_encryption.return_value = "test_encryption"

        tmp_file = tmpdir.join("000000000000000000000001")
        tmp_file.write("dummy_content\n")
        wfile_info = WalFileInfo.from_file(
            tmp_file.strpath,
            encryption_manager=mock_encryption_manager,
        )
        assert wfile_info.name == tmp_file.basename
        assert wfile_info.size == tmp_file.size()
        assert wfile_info.time == tmp_file.mtime()
        assert wfile_info.filename == "%s.meta" % tmp_file.strpath
        assert wfile_info.compression is None
        assert wfile_info.encryption == "test_encryption"
        assert wfile_info.relpath() == ("0000000000000000/000000000000000000000001")

    @mock.patch("barman.encryption.EncryptionManager")
    def test_from_file_override_encryption(self, encryption_manager, tmpdir):
        # prepare
        encryption_manager.identify_encryption.return_value = None

        tmp_file = tmpdir.join("000000000000000000000001")
        tmp_file.write("dummy_content\n")
        wfile_info = WalFileInfo.from_file(
            tmp_file.strpath,
            encryption_manager=encryption_manager,
            encryption="test_override_encryption",
        )
        assert wfile_info.name == tmp_file.basename
        assert wfile_info.size == tmp_file.size()
        assert wfile_info.time == tmp_file.mtime()
        assert wfile_info.filename == "%s.meta" % tmp_file.strpath
        assert wfile_info.compression is None
        assert wfile_info.encryption == "test_override_encryption"
        assert wfile_info.relpath() == ("0000000000000000/000000000000000000000001")

    def test_to_xlogdb_line(self):
        wfile_info = WalFileInfo()
        wfile_info.name = "000000000000000000000002"
        wfile_info.size = 42
        wfile_info.time = 43
        wfile_info.compression = None
        wfile_info.encryption = None
        assert wfile_info.relpath() == ("0000000000000000/000000000000000000000002")

        assert wfile_info.to_xlogdb_line() == (
            "000000000000000000000002\t42\t43\tNone\tNone\n"
        )

    def test_from_xlogdb_line(self):
        """
        Test the conversion from a string to a WalFileInfo file
        """
        # build a WalFileInfo object
        wfile_info = WalFileInfo()
        wfile_info.name = "000000000000000000000001"
        wfile_info.size = 42
        wfile_info.time = 43
        wfile_info.compression = None
        wfile_info.encryption = None
        assert wfile_info.relpath() == ("0000000000000000/000000000000000000000001")

        # mock a server object
        server = mock.Mock(name="server")
        server.config.wals_directory = "/tmp/wals"

        # parse the string
        info_file = wfile_info.from_xlogdb_line(
            "000000000000000000000001\t42\t43\tNone\tNone\n"
        )

        assert list(wfile_info.items()) == list(info_file.items())

    def test_timezone_aware_parser(self):
        """
        Test the timezone_aware_parser method with different string
        formats
        """
        # test case 1 string with timezone info
        tz_string = "2009/05/13 19:19:30 -0400"
        result = load_datetime_tz(tz_string)
        assert result.tzinfo == tzoffset(None, -14400)

        # test case 2 string with timezone info with a different format
        tz_string = "2004-04-09T21:39:00-08:00"
        result = load_datetime_tz(tz_string)
        assert result.tzinfo == tzoffset(None, -28800)

        # test case 3 string without timezone info,
        # expecting tzlocal() as timezone
        tz_string = str(datetime.now())
        result = load_datetime_tz(tz_string)
        assert result.tzinfo == tzlocal()

        # test case 4 string with a wrong timezone format,
        # expecting tzlocal() as timezone
        tz_string = "16:08:12 05/08/03 AEST"
        with warnings.catch_warnings():
            warnings.filterwarnings(
                "ignore", message="tzname AEST identified but not understood."
            )
            result = load_datetime_tz(tz_string)
        assert result.tzinfo == tzlocal()


# noinspection PyMethodMayBeStatic
class TestBackupInfo(object):
    def test_backup_info_from_file(self, tmpdir):
        """
        Test the initialization of a BackupInfo object
        loading data from a backup.info file
        """
        # we want to test the loading of BackupInfo data from local file.
        # So we create a file into the tmpdir containing a
        # valid BackupInfo dump
        infofile = tmpdir.join("backup.info")
        infofile.write(BASE_BACKUP_INFO)
        # Mock the server, we don't need it at the moment
        server = build_mocked_server()
        # load the data from the backup.info file
        b_info = LocalBackupInfo(server, info_file=infofile.strpath)
        assert b_info
        assert b_info.begin_offset == 40
        assert b_info.begin_wal == "000000010000000000000004"
        assert b_info.timeline == 1
        assert isinstance(b_info.tablespaces, list)
        assert b_info.tablespaces[0].name == "fake_tbs"
        assert b_info.tablespaces[0].oid == 16384
        assert b_info.tablespaces[0].location == "/fake_tmp/tbs"

    def test_backup_info_from_empty_file(self, tmpdir):
        """
        Test the initialization of a BackupInfo object
        loading data from a backup.info file
        """
        # we want to test the loading of BackupInfo data from local file.
        # So we create a file into the tmpdir containing a
        # valid BackupInfo dump
        infofile = tmpdir.join("fake_name-backup.info")
        infofile.write("")
        # Mock the server, we don't need it at the moment
        server = build_mocked_server(name="test_server")
        server.backup_manager.mode = "test-mode"
        # load the data from the backup.info file
        b_info = LocalBackupInfo(server, info_file=infofile.strpath)
        assert b_info
        assert b_info.server_name == "test_server"
        assert b_info.mode == "test-mode"

    def test_mode(self):
        # build a backup manager with a rsync executor (exclusive)
        backup_manager = build_backup_manager()
        # check the result of the mode property
        assert backup_manager.executor.mode == "rsync-concurrent"
        # build a backup manager with a postgres executor
        #  (strategy without mode)
        backup_manager = build_backup_manager(global_conf={"backup_method": "postgres"})
        # check the result of the mode property
        assert backup_manager.executor.mode == "postgres"

    def test_backup_info_from_backup_id(self, tmpdir):
        """
        Test the initialization of a BackupInfo object
        using a backup_id as argument
        """
        # We want to test the loading system using a backup_id.
        # So we create a backup.info file into the tmpdir then
        # we instruct the configuration on the position of the
        # testing backup.info file
        server = build_mocked_server(
            main_conf={
                "basebackups_directory": tmpdir.strpath,
                "backup_directory": tmpdir.join("main"),
            },
        )
        server_dir = tmpdir.mkdir("main")
        meta_dir = server_dir.mkdir("meta")
        infofile = meta_dir.join("fake_name-backup.info")
        infofile.write(BASE_BACKUP_INFO)
        # Load the backup.info file using the backup_id
        b_info = LocalBackupInfo(server, backup_id="fake_name")
        assert b_info
        assert b_info.begin_offset == 40
        assert b_info.begin_wal == "000000010000000000000004"
        assert b_info.timeline == 1
        assert isinstance(b_info.tablespaces, list)
        assert b_info.tablespaces[0].name == "fake_tbs"
        assert b_info.tablespaces[0].oid == 16384
        assert b_info.tablespaces[0].location == "/fake_tmp/tbs"

    @pytest.mark.parametrize(
        ("mode", "parent_backup_id", "expected_backup_type"),
        [
            ("rsync", None, "rsync"),
            ("postgres", "some_id", "incremental"),
            ("postgres", None, "full"),
            ("snapshot", None, "snapshot"),
        ],
    )
    def test_backup_type(self, mode, parent_backup_id, expected_backup_type):
        """
        Ensure :meth:`LocalBackupInfo.backup_type` returns the correct backup type label.
        """
        backup_info = build_test_backup_info(parent_backup_id=parent_backup_id)
        backup_info.mode = mode

        assert backup_info.backup_type == expected_backup_type

    def test_is_orphan(self, tmpdir):
        """
        Ensure :meth:`LocalBackupInfo.is_orphan` returns the correct value.
        """
        server = build_mocked_server(
            main_conf={
                "basebackups_directory": tmpdir.strpath,
                "backup_directory": tmpdir.join("main"),
            },
        )

        # Case 1: Orphan backup (only backup.info file, status not empty)
        backup_dir = tmpdir.mkdir("orphan_backup")
        backup_info_path = backup_dir.join("backup.info")
        backup_info_path.write("status = DONE\n")
        b_info = LocalBackupInfo(server, backup_id="orphan_backup")
        b_info.status = BackupInfo.DONE
        assert b_info.is_orphan is True

        # Case 1-B: Same case but for the new location of backup.info introduced in 3.13.2
        server_dir = tmpdir.mkdir("main")
        meta_dir = server_dir.mkdir("meta")
        backup_info_path = meta_dir.join("fake_backup_id-backup.info")
        b_info = LocalBackupInfo(server, backup_id="orphan_backup")
        b_info.status = BackupInfo.DONE
        assert b_info.is_orphan is True

        # Case 2: Not orphan (backup.info file and other files)
        backup_dir = tmpdir.mkdir("not_orphan_backup")
        backup_info_path = backup_dir.join("backup.info")
        backup_info_path.write("status = DONE\n")
        backup_dir.join("other_file").write("some content")
        b_info = LocalBackupInfo(server, backup_id="not_orphan_backup")
        b_info.status = BackupInfo.DONE
        assert b_info.is_orphan is False

        # Case 2-B: Same case but for the new location of backup.info introduced in 3.13.2
        server_dir = tmpdir.join("main")
        meta_dir = server_dir.join("meta")
        backup_info_path = meta_dir.join("not_orphan_backup2-backup.info")
        backup_info_path.write("status = DONE\n")
        backup_dir = tmpdir.mkdir("not_orphan_backup2")
        backup_dir.join("other_file").write("some content")
        b_info = LocalBackupInfo(server, backup_id="not_orphan_backup2")
        b_info.status = BackupInfo.DONE
        assert b_info.is_orphan is False

        # Case 3: Not orphan (status is empty)
        backup_dir = tmpdir.mkdir("empty_status_backup")
        backup_info_path = backup_dir.join("backup.info")
        backup_info_path.write("status = EMPTY\n")
        b_info = LocalBackupInfo(server, backup_id="empty_status_backup")
        b_info.status = BackupInfo.EMPTY
        assert b_info.is_orphan is False

        # Case 3-B: Same case but for the new location of backup.info introduced in 3.13.2
        server_dir = tmpdir.join("main")
        meta_dir = server_dir.join("meta")
        backup_info_path = meta_dir.join("empty_status_backup2-backup.info")
        backup_info_path.write("status = EMPTY\n")
        backup_dir = tmpdir.mkdir("empty_status_backup2")
        b_info = LocalBackupInfo(server, backup_id="empty_status_backup2")
        b_info.status = BackupInfo.EMPTY
        assert b_info.is_orphan is False

        # Case 4: Not orphan (no backup.info file)
        backup_dir = tmpdir.mkdir("no_backup_info")
        b_info = LocalBackupInfo(server, backup_id="no_backup_info")
        assert b_info.is_orphan is False

    def test_backup_info_save(self, tmpdir):
        """
        Test the save method of a BackupInfo object
        """
        # Check the saving method.
        # Load a backup.info file, modify the BackupInfo object
        # then save it.
        server = build_mocked_server(
            main_conf={
                "basebackups_directory": tmpdir.strpath,
                "backup_directory": tmpdir.join("main"),
            },
        )
        server_dir = tmpdir.join("main")
        meta_dir = server_dir.join("meta")
        infofile = meta_dir.join("fake_name-backup.info")
        b_info = LocalBackupInfo(server, backup_id="fake_name")
        b_info.status = BackupInfo.FAILED
        b_info.save()
        # read the file looking for the modified line
        for line in infofile.readlines():
            if line.startswith("status"):
                assert line.strip() == "status=FAILED"

    @pytest.mark.parametrize(
        ("whpg_dbid", "whpg_version", "expected"),
        [
            (None, None, False),
            (3, 70000, True),
            (3, None, False),
            (None, 70000, False),
        ],
    )
    def test_is_whpg(self, whpg_dbid, whpg_version, expected):
        """
        Test that a backup is a WarehousePG one if all the metadata is present
        """
        # GIVEN a backup with or without WarehousePG metadata
        backup_info = build_test_backup_info(
            whpg_dbid=whpg_dbid, whpg_version=whpg_version
        )

        # WHEN checking if it is a WarehousePG backup
        # THEN the result depends on the metadata being present
        assert backup_info.is_whpg is expected

    @pytest.mark.parametrize(
        ("whpg_dbid", "whpg_version", "expected"),
        [
            (None, None, None),
            (3, 60000, 6),
            (3, 70005, 7),
            (3, None, None),
        ],
    )
    def test_whpg_major_version(self, whpg_dbid, whpg_version, expected):
        """
        Test that the WarehousePG major version is derived from the version number
        """
        # GIVEN a backup with or without WarehousePG metadata
        backup_info = build_test_backup_info(
            whpg_dbid=whpg_dbid, whpg_version=whpg_version
        )

        # WHEN getting the WarehousePG major version
        # THEN it is derived from the version number, if the metadata is present
        assert backup_info.whpg_major_version == expected

    @pytest.mark.parametrize(
        ("whpg_dbid", "whpg_version", "expected"),
        [
            # Postgres: the link points to the tablespace location
            (None, None, "/path/to/tbs"),
            # WarehousePG: the link points to the directory of the dbid in it
            (3, 70000, "/path/to/tbs/3"),
        ],
    )
    def test_get_tablespace_link_target(self, whpg_dbid, whpg_version, expected):
        """
        Test that the target of a tablespace link depends on the flavour of the
        server the backup was taken from
        """
        # GIVEN a backup with or without WarehousePG metadata
        backup_info = build_test_backup_info(
            whpg_dbid=whpg_dbid, whpg_version=whpg_version
        )

        # WHEN getting the target of the link of a tablespace in a location
        # THEN the dbid is only appended for WarehousePG
        assert backup_info.get_tablespace_link_target("/path/to/tbs") == expected

    @pytest.mark.parametrize("is_whpg", [True, False])
    def test_whpg_metadata_save_and_load(self, is_whpg, tmpdir):
        """
        Test that the WarehousePG metadata is saved to backup.info and loaded back
        as integers, and that it stays unset for other PostgreSQL instances.
        """
        # GIVEN a backup with or without WarehousePG metadata
        server = build_mocked_server(
            main_conf={
                "basebackups_directory": tmpdir.strpath,
                "backup_directory": tmpdir.join("main"),
            },
        )
        b_info = LocalBackupInfo(server, backup_id="fake_name")
        if is_whpg:
            b_info.whpg_dbid = 3
            b_info.whpg_version = 70000

        # WHEN the backup.info is saved and loaded back
        b_info.save()
        loaded = LocalBackupInfo(server, backup_id="fake_name")

        # THEN the fields are only written for WarehousePG, so older versions
        # can still read backups of other PostgreSQL instances
        content = open(b_info.filename).read()
        assert ("whpg_dbid=" in content) is is_whpg
        assert ("whpg_version=" in content) is is_whpg

        # AND the metadata is the same as before saving
        assert loaded.is_whpg is is_whpg
        assert loaded.whpg_dbid == (3 if is_whpg else None)
        assert loaded.whpg_version == (70000 if is_whpg else None)

    def test_backup_info_version(self, tmpdir):
        """
        Simple test for backup_version management.
        """
        server = build_mocked_server(
            main_conf={"basebackups_directory": tmpdir.strpath},
        )

        # new version
        backup_dir = tmpdir.mkdir("fake_backup_id")
        backup_dir.mkdir("data")
        backup_dir.join("backup.info")
        b_info = LocalBackupInfo(server, backup_id="fake_backup_id")
        assert b_info.backup_version == 2

        # old version
        backup_dir = tmpdir.mkdir("another_fake_backup_id")
        backup_dir.mkdir("pgdata")
        backup_dir.join("backup.info")
        b_info = LocalBackupInfo(server, backup_id="another_fake_backup_id")
        assert b_info.backup_version == 1

    def test_data_dir(self, tmpdir):
        """
        Simple test for the method that is responsible of the build of the
        path to the datadir and to the tablespaces dir according
        with backup_version
        """
        server = build_mocked_server(
            main_conf={
                "basebackups_directory": tmpdir.strpath,
                "backup_directory": tmpdir.join("main"),
            },
        )

        # Build a fake v2 backup
        server_dir = tmpdir.mkdir("main")
        meta_dir = server_dir.mkdir("meta")
        info_file = meta_dir.join("fake_backup_id-backup.info")
        backup_dir = tmpdir.mkdir("fake_backup_id")
        data_dir = backup_dir.mkdir("data")
        info_file.write(BASE_BACKUP_INFO)
        b_info = LocalBackupInfo(server, backup_id="fake_backup_id")

        # Check that the paths are built according with version
        assert b_info.backup_version == 2
        assert b_info.get_data_directory() == data_dir.strpath
        assert b_info.get_data_directory(16384) == (backup_dir.strpath + "/16384")

        # Build a fake v1 backup
        backup_dir = tmpdir.mkdir("another_fake_backup_id")
        pgdata_dir = backup_dir.mkdir("pgdata")
        info_file = meta_dir.join("another_fake_backup_id-backup.info")
        info_file.write(BASE_BACKUP_INFO)
        b_info = LocalBackupInfo(server, backup_id="another_fake_backup_id")

        # Check that the paths are built according with version
        assert b_info.backup_version == 1
        assert (
            b_info.get_data_directory(16384)
            == backup_dir.strpath + "/pgdata/pg_tblspc/16384"
        )
        assert b_info.get_data_directory() == pgdata_dir.strpath

        # Check that an exception is raised if an invalid oid
        # is provided to the method
        with pytest.raises(ValueError):
            b_info.get_data_directory(12345)

        # Check that a ValueError exception is raised with an
        # invalid oid when the tablespaces list is None
        b_info.tablespaces = None
        # and expect a value error
        with pytest.raises(ValueError):
            b_info.get_data_directory(16384)

    def test_to_json(self, tmpdir):
        server = build_mocked_server(
            main_conf={
                "basebackups_directory": tmpdir.strpath,
                "backup_directory": tmpdir.join("main"),
            },
        )

        # Build a fake backup
        server_dir = tmpdir.mkdir("main")
        meta_dir = server_dir.mkdir("meta")
        info_file = meta_dir.join("fake_backup_id-backup.info")
        info_file.write(BASE_BACKUP_INFO)
        b_info = LocalBackupInfo(server, backup_id="fake_backup_id")

        # This call should not raise
        assert json.dumps(b_info.to_json())

    def test_from_json(self, tmpdir):
        server = build_mocked_server(
            main_conf={
                "basebackups_directory": tmpdir.strpath,
                "backup_directory": tmpdir.join("main"),
            },
        )

        # Build a fake backup
        server_dir = tmpdir.mkdir("main")
        meta_dir = server_dir.mkdir("meta")
        info_file = meta_dir.join("fake_backup_id-backup.info")
        info_file.write(BASE_BACKUP_INFO)
        b_info = LocalBackupInfo(server, backup_id="fake_backup_id")

        # Build another BackupInfo from the json dump
        new_binfo = LocalBackupInfo.from_json(server, b_info.to_json())

        assert b_info.to_dict() == new_binfo.to_dict()

    def test_from_json_tablespaces(self, tmpdir):
        server = build_mocked_server(
            main_conf={"basebackups_directory": tmpdir.strpath}
        )
        data = {"backup_id": "fake_backup_id", "tablespaces": [["tbs1", 16384, "/t"]]}

        b_info = LocalBackupInfo.from_json(server, data)

        assert b_info.tablespaces == [Tablespace("tbs1", 16384, "/t")]

    @pytest.mark.parametrize("oid", ["16384", "../../outside", 16384.5, None])
    def test_from_json_invalid_tablespace_oid(self, tmpdir, oid):
        server = build_mocked_server(
            main_conf={"basebackups_directory": tmpdir.strpath}
        )
        data = {
            "backup_id": "fake_backup_id",
            "tablespaces": [["tbs1", 16384, "/tbs1"], ["tbs2", oid, "/tbs2"]],
        }

        with pytest.raises(ValueError, match="invalid OID .* 'tbs2'"):
            LocalBackupInfo.from_json(server, data)

    def test_xlog_segment_size(self, tmpdir):
        """
        Test the `xlog_segment_size` field of BackupInfo
        """

        # Create an empty backup info file, to test the
        # default value of xlog_segment_size. It's relevent
        # also for retrocompatibility with backup info which
        # doesn't contain the xlog_segment_size field.

        infofile = tmpdir.join("fake_backup_info-backup.info")
        infofile.write("")

        # Mock the server, we don't need it at the moment
        server = build_mocked_server(name="test_server")
        server.backup_manager.mode = "test-mode"

        # load the data from the backup.info file
        b_info = LocalBackupInfo(server, info_file=infofile.strpath)
        assert b_info.xlog_segment_size == 1 << 24

    @mock.patch("barman.postgres.PostgreSQLConnection.connect")
    def test_backupinfo_load(self, connect_mock, tmpdir):
        server = build_real_server(
            main_conf={
                "basebackups_directory": tmpdir.strpath,
                "backup_directory": tmpdir.join("main"),
            },
        )

        # Build a fake backup info and try to load id, to ensure that we won't
        # need a PostgreSQL connection to do that
        server_dir = tmpdir.mkdir("main")
        meta_dir = server_dir.mkdir("meta")
        info_file = meta_dir.join("backup.info")
        info_file.write(BASE_BACKUP_INFO)

        # Monkey patch the PostgreSQL connection function to raise a
        # RuntimeError
        connect_mock.side_effect = RuntimeError

        # The following constructor will raise a RuntimeError if we are
        # needing a PostgreSQL connection
        LocalBackupInfo(server, backup_id="fake_backup_id")

    def test_pg_version(self, tmpdir):
        """
        Test handling of postgres version in BackupInfo object
        """
        infofile = tmpdir.join("fake_name-backup.info")
        infofile.write(BASE_BACKUP_INFO)
        server = build_mocked_server()
        b_info = LocalBackupInfo(server, info_file=infofile.strpath)
        # BASE_BACKUP_INFO has version 90400 so expect 9.4
        assert b_info.pg_major_version() == "9.4"
        assert b_info.wal_directory() == "pg_xlog"
        # Set backup_info.version to 100600 so expect 10
        b_info.version = 100600
        assert b_info.pg_major_version() == "10"
        assert b_info.wal_directory() == "pg_wal"

    def test_with_backup_name(self, tmpdir):
        """
        Test that backup name is included in file and output if set.
        """
        # GIVEN a backup.info file for a server
        server = build_mocked_server(
            main_conf={
                "basebackups_directory": tmpdir.strpath,
                "backup_directory": tmpdir.join("main"),
            },
        )
        server_dir = tmpdir.join("main")
        meta_dir = server_dir.join("meta")
        infofile = meta_dir.join("fake_name-backup.info")
        b_info = LocalBackupInfo(server, backup_id="fake_name")
        b_info.status = BackupInfo.DONE

        # WHEN a backup_name is set
        b_info.backup_name = "test name"
        b_info.save()

        # THEN the backup name is written to the file
        assert "backup_name=test name" in infofile.read()
        # AND the backup name is included in the JSON output
        assert b_info.to_json()["backup_name"] == "test name"

    def test_with_no_backup_name(self, tmpdir):
        """
        Test that backup name is not included in file and output if not set.
        """
        # GIVEN a backup.info file for a server
        server = build_mocked_server(
            main_conf={
                "basebackups_directory": tmpdir.strpath,
                "backup_directory": tmpdir.join("main"),
            },
        )
        server_dir = tmpdir.join("main")
        meta_dir = server_dir.join("meta")
        infofile = meta_dir.join("fake_name-backup.info")
        b_info = LocalBackupInfo(server, backup_id="fake_name")
        b_info.status = BackupInfo.DONE

        # WHEN no backup_name is set
        b_info.save()

        # THEN the backup name is not written to the file
        assert "backup_name" not in infofile.read()
        # AND the backup name is not included in the JSON output
        assert "backup_name" not in b_info.to_json().keys()

    def test_with_snapshots_info_gcp(self, tmpdir):
        """
        Test that snapshots_info is included in file and output if set.
        """
        # GIVEN a backup.info file for a server
        server = build_mocked_server(
            main_conf={
                "basebackups_directory": tmpdir.strpath,
                "backup_directory": tmpdir.join("main"),
            },
        )
        server_dir = tmpdir.join("main")
        meta_dir = server_dir.join("meta")
        infofile = meta_dir.join("fake_name-backup.info")
        b_info = LocalBackupInfo(server, backup_id="fake_name")
        b_info.status = BackupInfo.DONE

        # WHEN snapshots_info is set and the file is saved
        snapshots_info = GcpSnapshotsInfo(
            project="project_name",
            snapshots=[
                GcpSnapshotMetadata(
                    mount_point="/opt/mount0",
                    mount_options="rw",
                    device_name="dev0",
                    snapshot_name="short_snapshot_name",
                    snapshot_project="project_name",
                )
            ],
        )
        b_info.snapshots_info = snapshots_info
        b_info.save()

        # THEN a new BackupInfo created from the saved file has the SnapshotsInfo attributes
        new_backup_info = LocalBackupInfo(server, info_file=infofile.strpath)
        assert new_backup_info.snapshots_info.provider == "gcp"
        assert new_backup_info.snapshots_info.project == "project_name"
        snapshot0 = new_backup_info.snapshots_info.snapshots[0]
        assert snapshot0.mount_point == "/opt/mount0"
        assert snapshot0.mount_options == "rw"
        assert snapshot0.device_name == "dev0"
        assert snapshot0.snapshot_name == "short_snapshot_name"
        assert snapshot0.snapshot_project == "project_name"

        # AND the snapshots_info is included in the JSON output
        snapshots_json = b_info.to_json()["snapshots_info"]
        assert snapshots_json["provider"] == "gcp"
        assert snapshots_json["provider_info"]["project"] == "project_name"
        snapshot0_json = snapshots_json["snapshots"][0]
        assert snapshot0_json["mount"]["mount_point"] == "/opt/mount0"
        assert snapshot0_json["mount"]["mount_options"] == "rw"
        assert snapshot0_json["provider"]["device_name"] == "dev0"
        assert snapshot0_json["provider"]["snapshot_name"] == "short_snapshot_name"
        assert snapshot0_json["provider"]["snapshot_project"] == "project_name"

    def test_with_snapshots_info_azure(self, tmpdir):
        """
        Test that snapshots_info is included in file and output if set.
        """
        # GIVEN a backup.info file for a server
        server = build_mocked_server(
            main_conf={
                "basebackups_directory": tmpdir.strpath,
                "backup_directory": tmpdir.join("main"),
            },
        )
        server_dir = tmpdir.mkdir("main")
        meta_dir = server_dir.join("meta")
        infofile = meta_dir.join("fake_name-backup.info")
        b_info = LocalBackupInfo(server, backup_id="fake_name")
        b_info.status = BackupInfo.DONE

        # WHEN snapshots_info is set and the file is saved
        snapshots_info = AzureSnapshotsInfo(
            subscription_id="test-subscription",
            resource_group="test-rg",
            snapshots=[
                AzureSnapshotMetadata(
                    mount_point="/opt/mount0",
                    mount_options="rw",
                    lun="10",
                    snapshot_name="short_snapshot_name",
                    location="uksouth",
                )
            ],
        )
        b_info.snapshots_info = snapshots_info
        b_info.save()

        # THEN a new BackupInfo created from the saved file has the SnapshotsInfo attributes
        new_backup_info = LocalBackupInfo(server, info_file=infofile.strpath)
        assert new_backup_info.snapshots_info.provider == "azure"
        assert new_backup_info.snapshots_info.subscription_id == "test-subscription"
        snapshot0 = new_backup_info.snapshots_info.snapshots[0]
        assert snapshot0.mount_point == "/opt/mount0"
        assert snapshot0.mount_options == "rw"
        assert snapshot0.lun == "10"
        assert snapshot0.snapshot_name == "short_snapshot_name"
        assert snapshot0.location == "uksouth"

        # AND the snapshots_info is included in the JSON output
        snapshots_json = b_info.to_json()["snapshots_info"]
        assert snapshots_json["provider"] == "azure"
        assert snapshots_json["provider_info"]["subscription_id"] == "test-subscription"
        snapshot0_json = snapshots_json["snapshots"][0]
        assert snapshot0_json["mount"]["mount_point"] == "/opt/mount0"
        assert snapshot0_json["mount"]["mount_options"] == "rw"
        assert snapshot0_json["provider"]["lun"] == "10"
        assert snapshot0_json["provider"]["snapshot_name"] == "short_snapshot_name"
        assert snapshot0_json["provider"]["location"] == "uksouth"

    def test_with_snapshots_info_aws(self, tmpdir):
        """
        Test that snapshots_info is included in file and output if set.
        """
        # GIVEN a backup.info file for a server
        server = build_mocked_server(
            main_conf={
                "basebackups_directory": tmpdir.strpath,
                "backup_directory": tmpdir.join("main"),
            },
        )
        server_dir = tmpdir.join("main")
        meta_dir = server_dir.join("meta")
        infofile = meta_dir.join("fake_name-backup.info")
        b_info = LocalBackupInfo(server, backup_id="fake_name")
        b_info.status = BackupInfo.DONE

        # WHEN snapshots_info is set and the file is saved
        snapshots_info = AwsSnapshotsInfo(
            account_id="0123456789",
            region="eu-west-2",
            snapshots=[
                AwsSnapshotMetadata(
                    mount_point="/opt/mount0",
                    mount_options="rw",
                    device_name="/dev/sdf",
                    snapshot_name="user-assigned name",
                    snapshot_id="snap-0123",
                    snapshot_lock_mode="compliance",
                )
            ],
        )
        b_info.snapshots_info = snapshots_info
        b_info.save()

        # THEN a new BackupInfo created from the saved file has the SnapshotsInfo attributes
        new_backup_info = LocalBackupInfo(server, info_file=infofile.strpath)
        assert new_backup_info.snapshots_info.provider == "aws"
        assert new_backup_info.snapshots_info.account_id == "0123456789"
        snapshot0 = new_backup_info.snapshots_info.snapshots[0]
        assert snapshot0.mount_point == "/opt/mount0"
        assert snapshot0.mount_options == "rw"
        assert snapshot0.device_name == "/dev/sdf"
        assert snapshot0.snapshot_name == "user-assigned name"
        assert snapshot0.snapshot_id == "snap-0123"
        assert snapshot0.snapshot_lock_mode == "compliance"

        # AND the snapshots_info is included in the JSON output
        snapshots_json = b_info.to_json()["snapshots_info"]
        assert snapshots_json["provider"] == "aws"
        assert snapshots_json["provider_info"]["account_id"] == "0123456789"
        snapshot0_json = snapshots_json["snapshots"][0]
        assert snapshot0_json["mount"]["mount_point"] == "/opt/mount0"
        assert snapshot0_json["mount"]["mount_options"] == "rw"
        assert snapshot0_json["provider"]["device_name"] == "/dev/sdf"
        assert snapshot0_json["provider"]["snapshot_name"] == "user-assigned name"
        assert snapshot0_json["provider"]["snapshot_id"] == "snap-0123"
        assert snapshot0_json["provider"]["snapshot_lock_mode"] == "compliance"

    def test_with_no_snapshots_info(self, tmpdir):
        """
        Test that snapshots_info is not included in file and output if not set.
        """
        # GIVEN a backup.info file for a server
        server = build_mocked_server(
            main_conf={
                "basebackups_directory": tmpdir.strpath,
                "backup_directory": tmpdir.join("main"),
            },
        )
        server_dir = tmpdir.join("main")
        meta_dir = server_dir.join("meta")
        infofile = meta_dir.join("fake_name-backup.info")
        b_info = LocalBackupInfo(server, backup_id="fake_name")
        b_info.status = BackupInfo.DONE

        # WHEN no snapshots_info is set
        b_info.save()

        # THEN the backup name is not written to the file
        assert "snapshots_info" not in infofile.read()
        # AND the backup name is not included in the JSON output
        assert "snapshots_info" not in b_info.to_json().keys()


class TestLocalBackupInfo:
    """
    Unit tests for :class:`LocalBackupInfo`.
    """

    @pytest.fixture
    def backup_info(self, tmpdir):
        """
        Create a new instance of :class:`LocalBackupInfo`.

        :return LocalBackupInfo: an instance of a local backup info.
        """
        infofile = tmpdir.join("backup.info")
        infofile.write(BASE_BACKUP_INFO)
        # Mock the server, we don't need it at the moment
        server = build_mocked_server()
        # load the data from the backup.info file
        return LocalBackupInfo(server, info_file=infofile.strpath)

    @mock.patch("barman.infofile.LocalBackupInfo.get_data_directory")
    def test_get_backup_manifest_path(self, mock_get_data_dir, backup_info):
        """
        Ensure :meth:`LocalBackupInfo.get_backup_manifest_path` returns the expected
        path for its ``backup_manifest`` file.
        """
        expected = "/some/random/path/backup_manifest"
        mock_get_data_dir.return_value = "/some/random/path"
        assert backup_info.get_backup_manifest_path() == expected

    @patch("barman.infofile.BackupInfo.is_incremental", new_callable=PropertyMock)
    def test_get_parent_backup_info_no_parent(self, mock_is_incremental, backup_info):
        """
        Ensure :meth:`LocalBackupInfo.get_parent_backup_info` returns ``None`` if the
        backup is not incremental.
        """
        mock_is_incremental.return_value = False
        assert backup_info.get_parent_backup_info() is None

    @patch("barman.infofile.BackupInfo.is_incremental", new_callable=PropertyMock)
    def test_get_parent_backup_info_empty_parent(
        self, mock_is_incremental, backup_info
    ):
        """
        Ensure :meth:`LocalBackupInfo.get_parent_backup_info` returns ``None`` if the
        backup is incremental and has a parent backup, but the parent backup is empty.
        """
        mock_is_incremental.return_value = True
        backup_info.parent_backup_id = "SOME_ID"

        with patch("barman.infofile.BackupInfoFactory.build_backup_info") as mock:
            mock.return_value.status = BackupInfo.EMPTY
            assert backup_info.get_parent_backup_info() is None
            mock.assert_called_once_with(backup_info.server, backup_id="SOME_ID")

    @patch("barman.infofile.BackupInfo.is_incremental", new_callable=PropertyMock)
    def test_get_parent_backup_info_parent_ok(self, mock_is_incremental, backup_info):
        """
        Ensure :meth:`LocalBackupInfo.get_parent_backup_info` returns the backup info
        object of the parent.
        """
        mock_is_incremental.return_value = True
        backup_info.parent_backup_id = "SOME_ID"

        with patch("barman.infofile.BackupInfoFactory.build_backup_info") as mock:
            mock.return_value.status = BackupInfo.DONE
            assert backup_info.get_parent_backup_info() is mock.return_value
            mock.assert_called_once_with(backup_info.server, backup_id="SOME_ID")

    def test_get_child_backup_info_no_parent(self, backup_info):
        """
        Ensure :meth:`LocalBackupInfo.get_child_backup_info` returns ``None`` if the
        backup doesn't have children backups.
        """
        backup_info.children_backup_ids = None
        assert backup_info.get_child_backup_info("SOME_ID") is None

    def test_get_child_backup_info_not_a_child(self, backup_info):
        """
        Ensure :meth:`LocalBackupInfo.get_child_backup_info` returns ``None`` if the
        backup has children, but requested ID is not a child.
        """
        backup_info.children_backup_ids = ["SOME_CHILD_ID_1", "SOME_CHILD_ID_2"]
        assert backup_info.get_child_backup_info("SOME_ID") is None

    def test_get_child_backup_info_empty_child(self, backup_info):
        """
        Ensure :meth:`LocalBackupInfo.get_child_backup_info` returns ``None`` if the
        backup has children, but requested ID is from an empty child.
        """
        backup_info.children_backup_ids = ["SOME_CHILD_ID_1", "SOME_CHILD_ID_2"]

        with patch("barman.infofile.BackupInfoFactory.build_backup_info") as mock:
            mock.return_value.status = BackupInfo.EMPTY
            assert backup_info.get_child_backup_info("SOME_CHILD_ID_1") is None
            mock.assert_called_once_with(
                backup_info.server,
                backup_id="SOME_CHILD_ID_1",
            )

    def test_get_child_backup_info_child_ok(self, backup_info):
        """
        Ensure :meth:`LocalBackupInfo.get_child_backup_info` returns the backup info
        object of the requested child.
        """
        backup_info.children_backup_ids = ["SOME_CHILD_ID_1", "SOME_CHILD_ID_2"]

        with patch("barman.infofile.BackupInfoFactory.build_backup_info") as mock:
            mock.return_value.status = BackupInfo.DONE
            assert (
                backup_info.get_child_backup_info("SOME_CHILD_ID_1")
                is mock.return_value
            )
            mock.assert_called_once_with(
                backup_info.server,
                backup_id="SOME_CHILD_ID_1",
            )

    def test_walk_to_root(self, backup_info):
        """
        Unit test for :meth:`LocalBackupInfo.walk_to_root` method.

        This test checks if the method correctly walks through all the parent backups
        of the current backup and returns a generator of :class:`LocalBackupInfo`
        objects for each parent backup.
        """
        # Create a LocalBackupInfo used as a model for the parent backups
        # inside the side_effect function `provide_parent_backup_info`
        model_backup_info = LocalBackupInfo(
            backup_info.server, backup_id="model_backup"
        )

        def provide_parent_backup_info(server, backup_id):
            """
            Helper function to provide a :class:`LocalBackupInfo` object for a given
            backup ID.
            """
            next_backup_id = int(backup_id[-1]) + 1
            parent_backup_info = copy.copy(model_backup_info)
            parent_backup_info.backup_id = backup_id
            parent_backup_info.status = BackupInfo.DONE
            if next_backup_id < 4:
                parent_backup_info.parent_backup_id = (
                    "parent_backup_id%s" % next_backup_id
                )
            else:
                parent_backup_info.parent_backup_id = None
            return parent_backup_info

        # Create parent backup info objects
        backup_info.parent_backup_id = "parent_backup_id1"
        with mock.patch(
            "barman.infofile.BackupInfoFactory.build_backup_info",
            side_effect=provide_parent_backup_info,
        ):
            # Call the walk_to_root method
            result = list(backup_info.walk_to_root(return_self=False))

            # Check if the method correctly walks through all the parent backups
            # in the correct order
            assert len(result) == 3
            assert result[0].backup_id == "parent_backup_id1"
            assert result[1].backup_id == "parent_backup_id2"
            assert result[2].backup_id == "parent_backup_id3"

        # Test case for when the method is set to also return the current backup
        backup_info.backup_id = "incremental_backup_id"
        with mock.patch(
            "barman.infofile.BackupInfoFactory.build_backup_info",
            side_effect=provide_parent_backup_info,
        ):
            # Call the walk_to_root method with include_self=True
            result = list(backup_info.walk_to_root())

            # Check if the method includes the current backup and walks through all
            # the parent backups in the correct order and ALSO yields the current
            # backup
            assert len(result) == 4
            assert result[0].backup_id == "incremental_backup_id"
            assert result[1].backup_id == "parent_backup_id1"
            assert result[2].backup_id == "parent_backup_id2"
            assert result[3].backup_id == "parent_backup_id3"

    def test_walk_backups_tree(self):
        """
        Unit test for the :meth:`LocalBackupInfo.walk_backups_tree` method.
        """
        # Create a mock server
        server = build_mocked_server()
        # Create a LocalBackupInfo used as a model for the parent backups
        # inside the side_effect function `provide_parent_backup_info`
        model_backup_info = LocalBackupInfo(server, backup_id="model_backup")

        def provide_child_backup_info(server, backup_id):
            """
            Helper function to provide a :class:`LocalBackupInfo` object for a given
            backup ID of a child backup.
            """
            if backup_id == "child_backup1":
                child1_backup_info = copy.copy(model_backup_info)
                child1_backup_info.backup_id = "child_backup1"
                child1_backup_info.status = BackupInfo.DONE
                child1_backup_info.parent_backup_id = "root_backup"
                child1_backup_info.children_backup_ids = ["child_backup3"]
                return child1_backup_info
            if backup_id == "child_backup2":
                child2_backup_info = copy.copy(model_backup_info)
                child2_backup_info.backup_id = "child_backup2"
                child2_backup_info.status = BackupInfo.DONE
                child2_backup_info.parent_backup_id = "root_backup"
                return child2_backup_info
            if backup_id == "child_backup3":
                child3_backup_info = copy.copy(model_backup_info)
                child3_backup_info.backup_id = "child_backup3"
                child3_backup_info.status = BackupInfo.DONE
                child3_backup_info.parent_backup_id = "child_backup1"
                child3_backup_info.children_backup_ids = []
                return child3_backup_info

        # Create a root backup info object
        # the final structure of the backups tree is:
        #          root_backup
        #          /         \
        #   child_backup1 child_backup2
        #       /
        # child_backup3
        root_backup_info = LocalBackupInfo(server, backup_id="root_backup")
        root_backup_info.status = BackupInfo.DONE
        root_backup_info.children_backup_ids = ["child_backup1", "child_backup2"]

        # Mock the `LocalBackupInfo` constructor to return the corresponding backup info objects
        with patch(
            "barman.infofile.BackupInfoFactory.build_backup_info",
            side_effect=provide_child_backup_info,
        ):
            # Call the `walk_backups_tree` method on the root backup info
            backups = list(root_backup_info.walk_backups_tree())
            # Assert that the backups are returned in the correct order
            # We want to walk through the tree in a depth-first post order,
            # so leaf nodes are visited first, then their parent, and so on.
            assert len(backups) == 4
            assert backups[0].backup_id == "child_backup3"
            assert backups[1].backup_id == "child_backup1"
            assert backups[2].backup_id == "child_backup2"
            assert backups[3].backup_id == "root_backup"

            # Call the `walk_backups_tree` method on the root backup info
            backups = list(root_backup_info.walk_backups_tree(return_self=False))
            # Assert that the backups are returned in the correct order
            # We want to walk through the tree in a depth-first post order,
            # so leaf nodes are visited first, then their parent, and so on.
            assert len(backups) == 3
            assert backups[0].backup_id == "child_backup3"
            assert backups[1].backup_id == "child_backup1"
            assert backups[2].backup_id == "child_backup2"

    @pytest.mark.parametrize(
        # The following are data_checksum configurations for 4 different backups of a chain
        # root_backup incremental1 incremental2 incremental3 expected_result
        ("conf_root", "conf_inc1", "conf_inc2", "conf_inc3", "expected"),
        (
            # Case 1: checksums were disabled in the most recent backup
            # so the chain is considered consistent automatically
            ("on", "on", "on", "off", True),
            # Case 2: checksums were enabled in the most recent backup and on all
            # previous backups in the chain, so the chain is considered consistent
            ("on", "on", "on", "on", True),
            # Case 3: checksums were enabled in the most recent backup and disabled in
            # one or more backups in the chain, so the chain is considered inconsistent
            ("off", "off", "on", "on", False),
        ),
    )
    @patch("barman.infofile.BackupInfo.is_incremental", new_callable=PropertyMock)
    def test_is_checksum_consistent(
        self, mock_is_incremental, conf_root, conf_inc1, conf_inc2, conf_inc3, expected
    ):
        """
        Test checksum configuration consistency between Postgres incremental backups of a chain
        """
        mock_is_incremental.return_value = True
        backup_manager = build_backup_manager(main_conf={"backup_method": "postgres"})
        root_backup = build_test_backup_info(
            server=backup_manager.server, data_checksums=conf_root
        )
        incremental1 = build_test_backup_info(
            server=backup_manager.server,
            data_checksums=conf_inc1,
            parent_backup_id=root_backup.backup_id,
        )
        incremental2 = build_test_backup_info(
            server=backup_manager.server,
            data_checksums=conf_inc2,
            parent_backup_id=incremental1.backup_id,
        )
        incremental3 = build_test_backup_info(
            server=backup_manager.server,
            data_checksums=conf_inc3,
            parent_backup_id=incremental2.backup_id,
        )

        with patch("barman.infofile.LocalBackupInfo.walk_to_root") as walk_mock:
            walk_mock.return_value = (incremental2, incremental1, root_backup)
            assert incremental3.is_checksum_consistent() is expected

    @pytest.mark.parametrize(
        ("backup_method", "is_incremental"),
        [
            ("postgres", False),
            ("rsync", False),
        ],
    )
    @patch("barman.infofile.BackupInfo.is_incremental", new_callable=PropertyMock)
    def test_true_is_full(self, mock_is_incremental, backup_method, is_incremental):
        """
        Test that the function applies the correct conditions for a full backup. The
        backup_method should not be ``snapshot`` and the backup should not be
        incremental.

        It tests if the backup is a full backup.
        """
        mock_is_incremental.return_value = is_incremental

        pg_backup_manager = build_backup_manager(
            main_conf={"backup_method": backup_method}
        )

        backup_info = build_test_backup_info(
            server=pg_backup_manager.server,
            backup_id="12345",
        )

        assert backup_info.is_full

    @pytest.mark.parametrize(
        ("backup_method", "is_incremental"),
        [
            ("postgres", True),
            ("snapshot", False),
        ],
    )
    @patch("barman.infofile.BackupInfo.is_incremental", new_callable=PropertyMock)
    def test_false_is_full(self, mock_is_incremental, backup_method, is_incremental):
        """
        Test that the function applies the correct conditions for a full backup. The
        ``backup_method`` should not be ``snapshot`` and the backup should not be
        incremental.

        It tests if the backup is not a full backup.
        """
        mock_is_incremental.return_value = is_incremental

        backup_manager = build_backup_manager(
            main_conf={"backup_method": backup_method}
        )

        backup_info = build_test_backup_info(
            server=backup_manager.server,
            backup_id="12345",
        )

        assert not backup_info.is_full

    @pytest.mark.parametrize("target", ["data", "standalone", "full", "wal"])
    @patch("barman.infofile.LocalBackupInfo.get_required_wal_segments")
    @patch("barman.infofile.LocalBackupInfo.get_basebackup_directory")
    def test_get_directory_entries(
        self,
        mock_base_backup_dir,
        mock_required_wal_segments,
        target,
        tmpdir,
    ):
        """
        Test that `get_directory_entries` yields files under the backup directory for
        each target and empty dirs when requested.
        """
        backup_id = "test_backup"
        server = build_mocked_server(main_conf={"backup_directory": tmpdir.strpath})
        base_dir = tmpdir.mkdir("base")
        wals_dir = tmpdir.mkdir("wals")
        backup_dir = base_dir.mkdir(backup_id)
        data_dir = backup_dir.mkdir("data")
        # Create empty subdirectories
        empty1 = data_dir.mkdir("empty1")
        empty2 = data_dir.mkdir("empty2")
        # Create a non-empty directory
        non_empty = data_dir.mkdir("not_empty")
        file_path = non_empty.join("file.txt")
        file_path.write("content")
        b_info = LocalBackupInfo(server, backup_id=backup_id)
        mock_base_backup_dir.return_value = backup_dir
        segment_name = "%08X%08X%08X" % (1, 1, 0)
        mock_required_wal_segments.return_value = [segment_name]
        server.wal_storage.get_full_path = mock.Mock(
            side_effect=lambda x: os.path.join(
                wals_dir,
                xlog.hash_dir(x),
                x,
            )
        )
        wal1_file_path = os.path.join(
            wals_dir,
            xlog.hash_dir(segment_name),
            segment_name,
        )

        server.get_wal_until_next_backup.return_value = [
            WalFileInfo.from_xlogdb_line("000000000000000000000002 42 43 none none ")
        ]

        wal2_file_path = os.path.join(
            wals_dir,
            "0000000000000000",
            "000000000000000000000002",
        )

        # Collect all yielded
        entries_list = list(b_info.get_directory_entries(target, empty_dirs=True))
        # Should include all files and empty directories.
        if target in ("full", "standalone", "data"):
            assert str(file_path) in entries_list
            assert str(empty1) in entries_list
            assert str(empty2) in entries_list
        # Should include only the WAL from `get_required_wal_segments`, not the one from
        # `get_wal_until_next_backup`
        if target == "standalone":
            assert str(wal1_file_path) in entries_list
            assert str(wal2_file_path) not in entries_list
        # Should include only the WAL from `get_wal_until_next_backup`, not the one from
        # `get_required_wal_segments`
        if target in ("full", "wal"):
            assert str(wal2_file_path) in entries_list
            assert str(wal1_file_path) not in entries_list
        # Should not include WALs
        if target == "data":
            assert str(wal2_file_path) not in entries_list
            assert str(wal1_file_path) not in entries_list

        # Collect only "files" yielded
        entries_list = list(b_info.get_directory_entries(target))
        # Should not include empty directories.
        if target in ("full", "standalone", "data"):
            assert str(file_path) in entries_list
            assert str(empty1) not in entries_list
            assert str(empty2) not in entries_list

    def test_load_unknown_field(self, tmpdir, caplog):
        server = build_mocked_server()
        infofile = tmpdir.mkdir("backup_id").join("backup.info")
        infofile.write(BASE_BACKUP_INFO)
        infofile.write("dummy=15\n")
        with pytest.raises(SystemExit):
            dummy = LocalBackupInfo(server=server, info_file=infofile.strpath)
            dummy.load(infofile.strpath)

        assert "Unsupported field 'dummy' found in backup metadata" in caplog.text


class TestVolatileBackupInfo:
    """
    Unit tests for the :class:`VolatileBackupInfo` class.
    """

    @mock.patch("barman.infofile.LocalBackupInfo.__init__", return_value=None)
    def test_volatile_backup_info_init_calls_super(self, mock_local_backup_info_init):
        """
        Test that :class:`VolatileBackupInfo` correctly calls the superclass
        :class:`LocalBackupInfo` during initialization.
        """
        server = build_mocked_server()
        base_directory = "/fake/path/"
        backup_id = "fake_backup_id"

        # Initialize VolatileBackupInfo
        volatile_backup_info = VolatileBackupInfo(
            server=server,
            base_directory=base_directory,
            backup_id=backup_id,
        )

        # Assert that the superclass __init__ was called with the correct arguments
        mock_local_backup_info_init.assert_called_once_with(
            server,
            None,
            backup_id,
        )

        # Ensure the object is an instance of VolatileBackupInfo
        assert isinstance(volatile_backup_info, VolatileBackupInfo)

    def test_get_basebackup_directory(self):
        """
        Test the :meth:`get_basebackup_directory` method.
        """
        server = build_mocked_server()
        base_directory = "/fake/path/"
        backup_id = "fake_backup_id"
        volatile_backup_info = VolatileBackupInfo(
            server=server,
            base_directory=base_directory,
            backup_id=backup_id,
        )
        expected_directory = os.path.join(base_directory, backup_id)
        assert volatile_backup_info.get_basebackup_directory() == expected_directory

    def test_volatile_backup_info_save_to_file_not_allowed(self):
        """
        Test that the :meth:`save` method of :class:`VolatileBackupInfo` raises a
        :exc:`ValueError` if attempted to be saved to a file.
        """
        server = build_mocked_server()
        base_directory = "/fake/path/"
        backup_id = "fake_backup_id"
        volatile_backup_info = VolatileBackupInfo(
            server=server,
            base_directory=base_directory,
            backup_id=backup_id,
        )
        # Case 1: without passing any parameter (saves to file by default)
        with pytest.raises(
            ValueError, match="VolatileBackupInfo does not support saving to a file"
        ):
            volatile_backup_info.save()

        # Case 2: explicitly passing filename
        with pytest.raises(
            ValueError, match="VolatileBackupInfo does not support saving to a file"
        ):
            volatile_backup_info.save(filename="/path/to/some/file")

        # Case 3: passing to file-like object works
        volatile_backup_info.save(file_object=io.BytesIO())


class TestCloudLocalBackupInfo:
    """
    Unit tests for the :class:`CloudLocalBackupInfo` class.
    """

    @patch("barman.infofile.os.path.exists", return_value=True)
    @patch(
        "barman.infofile.LocalBackupInfo.get_filename", return_value="/fake/backup.info"
    )
    @patch("barman.infofile.LocalBackupInfo.__init__", return_value=None)
    def test__init__(self, mock_parent_init, mock_get_filename, mock_exists):
        # Mock the server and its methods to return mock cloud interfaces
        backup_cloud_interface, wal_cloud_interface = mock.Mock(), mock.Mock()
        server = mock.Mock(
            get_backup_cloud_interface=lambda: backup_cloud_interface,
            get_wal_cloud_interface=lambda: wal_cloud_interface,
        )
        # WHEN initializing CloudLocalBackupInfo
        backup_info = CloudLocalBackupInfo(server)
        # THEN the backup and wal cloud interfaces are set from the server
        assert backup_info._backup_cloud_interface == backup_cloud_interface
        assert backup_info._wal_cloud_interface == wal_cloud_interface
        # AND the parent __init__ method is called
        mock_parent_init.assert_called_once_with(server)

    @patch("barman.infofile.os.path.exists", return_value=True)
    @patch(
        "barman.infofile.LocalBackupInfo.get_filename", return_value="/fake/backup.info"
    )
    @patch("barman.infofile.LocalBackupInfo.__init__", return_value=None)
    def test_get_base_directory(self, _, mock_get_filename, mock_exists):
        # Initialize CloudLocalBackupInfo with a mock server and backup_id
        backup_info = CloudLocalBackupInfo(server=mock.Mock(), backup_id="fake_id")
        # Set the backup cloud interface path and config name
        backup_info._backup_cloud_interface = mock.Mock(path="barman-backups")
        backup_info.config = mock.Mock()
        backup_info.config.name = "my-server"
        # Assert that the base directory is correctly constructed
        # It should be <cloud_interface_path>/<server_name>/base
        assert backup_info.get_base_directory() == "barman-backups/my-server/base"

    @patch("barman.infofile.os.path.exists", return_value=True)
    @patch(
        "barman.infofile.LocalBackupInfo.get_filename", return_value="/fake/backup.info"
    )
    @patch(
        "barman.infofile.LocalBackupInfo.get_basebackup_directory",
        return_value="/fake/base/directory",
    )
    @patch("barman.infofile.LocalBackupInfo.__init__", return_value=None)
    def test_get_data_directory(self, _, __, mock_get_filename, mock_exists):
        # Initialize CloudLocalBackupInfo with a mock server and backup_id
        backup_info = CloudLocalBackupInfo(server=mock.Mock(), backup_id="fake_id")
        # Assert that the data directory is the same as the base backup directory
        assert backup_info.get_data_directory() == "/fake/base/directory"

    @patch("barman.infofile.os.path.exists", return_value=True)
    @patch(
        "barman.infofile.LocalBackupInfo.get_filename", return_value="/fake/backup.info"
    )
    @patch("barman.infofile.LocalBackupInfo.__init__", return_value=None)
    def test_get_manifest_path(self, _, mock_get_filename, mock_exists):
        # Mock the server and its meta_directory attribute
        server = mock.Mock(meta_directory="/fake/meta/directory")
        # Initialize CloudLocalBackupInfo. We need to set the server and backup_id
        # attributes manually since we mocked the parent __init__ method
        backup_info = CloudLocalBackupInfo(server=server, backup_id="fake_id")
        backup_info.server = server
        backup_info.backup_id = "fake_id"
        # Assert that the manifest path is correctly constructed
        # It should be <meta_directory>/<backup_id>-backup_manifest
        expected_manifest_path = "/fake/meta/directory/fake_id-backup_manifest"
        assert backup_info.get_backup_manifest_path() == expected_manifest_path

    @patch("barman.infofile.os.path.exists", return_value=False)
    @patch("barman.infofile.CloudLocalBackupInfo._load_from_cache")
    def test_init_loads_from_backup_manager_cache_when_file_missing(
        self, load_from_cache_mock, _exists_mock
    ):
        """
        Ensure :meth:`CloudLocalBackupInfo.__init__` falls back to the cached
        backup info in the :class:`BackupManager` when the ``backup.info``
        file is not present on the filesystem, e.g. when a backup info file
        fetched from cloud storage has been cached but not yet persisted
        locally on a new instance.
        """
        # WHEN a new CloudLocalBackupInfo is created for a backup ID with no
        # corresponding backup.info file on disk
        CloudLocalBackupInfo(build_mocked_server(), backup_id="backup_id")

        # THEN the _load_from_cache method is called to load the backup info from the cache
        load_from_cache_mock.assert_called_once_with()

    def test_load_from_cache_with_cached_backup_info(self):
        """
        Ensure :meth:`CloudLocalBackupInfo._load_from_cache` loads the backup
        info from the BackupManager's cache when one is available for the
        current backup ID, by serializing it into an in-memory file and
        loading that file back into ``self``.
        """
        # GIVEN a CloudLocalBackupInfo instance whose BackupManager has a
        # cached backup info for the current backup ID
        backup_info = CloudLocalBackupInfo.__new__(CloudLocalBackupInfo)
        backup_info.backup_id = "backup_id"
        backup_info.backup_manager = mock.Mock()
        cached_backup_info = mock.Mock()
        cached_backup_info.save.side_effect = lambda file_object: file_object.write(
            b"cached content"
        )
        backup_info.backup_manager.get_backup.return_value = cached_backup_info
        backup_info.load = mock.Mock()
        backup_info.get_filename = mock.Mock(return_value="/fake/backup.info")

        # WHEN _load_from_cache is called
        backup_info._load_from_cache()

        # THEN the cache was consulted for the current backup ID
        backup_info.backup_manager.get_backup.assert_called_once_with("backup_id")

        # AND the cached backup info was serialized into an in-memory file
        cached_backup_info.save.assert_called_once()
        fileobj = cached_backup_info.save.call_args.kwargs["file_object"]
        assert isinstance(fileobj, io.BytesIO)
        assert fileobj.getvalue() == b"cached content"

        # AND that same file was rewound and loaded back into self
        backup_info.load.assert_called_once_with(file_object=fileobj)
        assert fileobj.tell() == 0

        # AND the filename was reset to the default backup.info path
        assert backup_info.filename == "/fake/backup.info"

    def test_load_from_cache_without_cached_backup_info(self):
        """
        Ensure :meth:`CloudLocalBackupInfo._load_from_cache` does nothing
        when the BackupManager has no cached backup info for the current
        backup ID.
        """
        # GIVEN a CloudLocalBackupInfo instance whose BackupManager has no
        # cached backup info for the current backup ID
        backup_info = CloudLocalBackupInfo.__new__(CloudLocalBackupInfo)
        backup_info.backup_id = "backup_id"
        backup_info.backup_manager = mock.Mock()
        backup_info.backup_manager.get_backup.return_value = None
        backup_info.load = mock.Mock()
        backup_info.get_filename = mock.Mock(return_value="/fake/backup.info")
        backup_info.filename = "/original/path"

        # WHEN _load_from_cache is called
        backup_info._load_from_cache()

        # THEN the cache was consulted for the current backup ID
        backup_info.backup_manager.get_backup.assert_called_once_with("backup_id")

        # AND nothing was loaded and the filename was left untouched
        backup_info.load.assert_not_called()
        assert backup_info.filename == "/original/path"

    def test_is_orphan_cloud(self, tmpdir):
        """
        Ensure cloud orphan backups are correctly identified.
        """
        server = build_mocked_server(
            main_conf={
                "basebackups_directory": tmpdir.strpath,
                "backup_directory": tmpdir.join("main"),
            },
        )
        server.use_backup_cloud_storage = True
        server.get_backup_cloud_interface = mock.Mock(
            return_value=mock.Mock(path="barman-backups")
        )

        # Case 1: Not orphan (status is empty)
        backup_info = CloudLocalBackupInfo(server, backup_id="not_orphan_backup")
        backup_info.status = BackupInfo.EMPTY
        assert backup_info.is_orphan is False

        # Case 2: Orphan backup (only the backup.info file exists)
        server_dir = tmpdir.mkdir("main")
        meta_dir = server_dir.mkdir("meta")
        backup_info_path = meta_dir.join("orphan_backup-backup.info")
        backup_info_path.write("status = DONE\n")
        backup_info = CloudLocalBackupInfo(server, backup_id="orphan_backup")
        backup_info.status = BackupInfo.DONE
        # Mock the cloud interface to return no file on the backup path
        server.get_backup_cloud_interface.return_value.list_bucket.return_value = []
        assert backup_info.is_orphan is True
        server.get_backup_cloud_interface.return_value.list_bucket.assert_called_with(
            prefix="barman-backups/main/base/orphan_backup/"
        )

        server.get_backup_cloud_interface.reset_mock()

        # Case 3: Not orphan (backup.info and other files exists)
        backup_info = CloudLocalBackupInfo(server, backup_id="not_orphan_backup2")
        backup_info.status = BackupInfo.DONE
        # Mock the cloud interface to return some file on the backup path
        server.get_backup_cloud_interface.return_value.list_bucket.return_value = [
            "barman-backups/fake_backup_id/random_file",
        ]
        assert backup_info.is_orphan is False
        server.get_backup_cloud_interface.return_value.list_bucket.assert_called_with(
            prefix="barman-backups/main/base/not_orphan_backup2/"
        )

    @pytest.mark.parametrize("target", ["full", "standalone", "data", "wal"])
    @patch("barman.infofile.os.path.exists", return_value=True)
    @patch(
        "barman.infofile.LocalBackupInfo.get_filename", return_value="/fake/backup.info"
    )
    @patch("barman.infofile.LocalBackupInfo.__init__", return_value=None)
    def test_get_directory_entries(self, _, mock_get_filename, mock_exists, target):
        """
        Assert that `get_directory_entries` yields the correct files for all targets
        (full, standalone, data, wal).
        """
        # Initialize a CloudLocalBackupInfo
        backup_info = CloudLocalBackupInfo(server=mock.Mock(), backup_id="fake_id")
        # Set a mocked backup cloud interface with a list_bucket method that simulates
        # the presence of backup files in the cloud storage
        backup_path = "barman-backups/my-server/base/fake_id"
        backup_info.get_basebackup_directory = lambda: backup_path
        backup_info._backup_cloud_interface = mock.Mock(
            list_bucket=lambda prefix: [
                f"{backup_path}/data.tar",
                f"{backup_path}/1234.tar",
                f"{backup_path}/backup.info",
            ],
        )
        # Set a mocked server which simulates the presence of WAL files until the next
        # backup (by mocking get_wal_until_next_backup) and wal storage which correctly
        # constructs the full path for a given WAL segment (by mocking wal_storage.get_full_path)
        wal1, wal2, wal3 = mock.Mock(), mock.Mock(), mock.Mock()
        wal1.name, wal2.name, wal3.name = (
            "000000000000000000000001",
            "000000000000000000000002",
            "000000000000000000000003",
        )
        backup_info.server = mock.Mock(
            get_wal_until_next_backup=lambda *args, **kwargs: [wal1, wal2, wal3],
            wal_storage=mock.Mock(
                get_full_path=lambda x: (
                    "barman-backups/my-server/wals/0000000100000001/%s" % x
                )
            ),
        )
        # Mock get_required_wal_segments to return only wal1 and wal2 as required WAL
        # segments for the backup i.e. wal3 is not required and only used for PITR
        backup_info.get_required_wal_segments = lambda: [wal1.name, wal2.name]

        # WHEN get_directory_entries is called with the current target
        entries = list(backup_info.get_directory_entries(target))

        # THEN if
        # the target is "full", all files and WALs should be included
        if target == "full":
            assert entries == [
                "barman-backups/my-server/base/fake_id/data.tar",
                "barman-backups/my-server/base/fake_id/1234.tar",
                "barman-backups/my-server/base/fake_id/backup.info",
                "barman-backups/my-server/wals/0000000100000001/000000000000000000000001",
                "barman-backups/my-server/wals/0000000100000001/000000000000000000000002",
                "barman-backups/my-server/wals/0000000100000001/000000000000000000000003",
            ]
        # the target is "standalone", all files and only required WALs should be included
        elif target == "standalone":
            assert entries == [
                "barman-backups/my-server/base/fake_id/data.tar",
                "barman-backups/my-server/base/fake_id/1234.tar",
                "barman-backups/my-server/base/fake_id/backup.info",
                "barman-backups/my-server/wals/0000000100000001/000000000000000000000001",
                "barman-backups/my-server/wals/0000000100000001/000000000000000000000002",
            ]
        # the target is "data", only backup files should be included, no WALs
        elif target == "data":
            assert entries == [
                "barman-backups/my-server/base/fake_id/data.tar",
                "barman-backups/my-server/base/fake_id/1234.tar",
                "barman-backups/my-server/base/fake_id/backup.info",
            ]
        # the target is "wal", only WALs should be included, no backup files
        elif target == "wal":
            assert entries == [
                "barman-backups/my-server/wals/0000000100000001/000000000000000000000001",
                "barman-backups/my-server/wals/0000000100000001/000000000000000000000002",
                "barman-backups/my-server/wals/0000000100000001/000000000000000000000003",
            ]

    @pytest.mark.parametrize("file_object", [None, io.BytesIO()])
    @pytest.mark.parametrize(
        "filename",
        [None, "/local/backup.info", "/restore/dest/.barman-recover.info"],
    )
    @patch("barman.infofile.open", new_callable=mock.mock_open)
    @patch("barman.infofile.LocalBackupInfo.save")
    @patch("barman.infofile.CloudLocalBackupInfo.__init__", return_value=None)
    def test_save(self, _, mock_parent_save, mock_open, filename, file_object):
        """
        Assert that the cloud backup info is only updated in the cloud storage when
        the catalog backup.info file is the one being written.
        """
        # GIVEN a CloudLocalBackupInfo instance with mocked attributes
        backup_info = CloudLocalBackupInfo(server=mock.Mock(), backup_id="fake_id")
        backup_info.backup_id = "fake_id"
        backup_info.get_filename = lambda: "/local/backup.info"
        backup_info.get_basebackup_directory = lambda: "barman/my-server/base/fake_id"
        backup_info._backup_cloud_interface = mock.Mock(path="barman")

        # WHEN save is called
        backup_info.save(filename=filename, file_object=file_object)

        # THEN the parent save method is always called
        mock_parent_save.assert_called_once_with(
            filename=filename, file_object=file_object
        )

        # AND if the catalog file is written, backup.info is uploaded to cloud
        if file_object is None and filename in (None, "/local/backup.info"):
            mock_open.assert_called_once_with("/local/backup.info", "rb")
            backup_info._backup_cloud_interface.upload_fileobj.assert_called_once_with(
                mock_open.return_value.__enter__.return_value,
                "barman/my-server/base/fake_id/backup.info",
            )
        # AND otherwise (in-memory object or a non-catalog file), no upload occurs
        else:
            mock_open.assert_not_called()
            backup_info._backup_cloud_interface.upload_fileobj.assert_not_called()
