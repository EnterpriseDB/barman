# -*- coding: utf-8 -*-
# © Copyright EnterpriseDB UK Limited 2014-2026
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

import json
import os
import sys
import tarfile
from argparse import ArgumentTypeError

import pytest
from mock import MagicMock, Mock, patch
from testing_helpers import (
    build_config_dictionary,
    build_config_from_dicts,
    build_mocked_server,
    build_real_server,
    build_test_backup_info,
)

import barman.config
from barman import output
from barman.cli import (
    ArgumentParser,
    OrderedHelpFormatter,
    argument,
    backup,
    check,
    check_archived_wal_range,
    check_backup,
    check_target_action,
    check_wal_archive,
    cloud_wal_archive,
    cloud_wal_restore,
    command,
    config_switch,
    cron,
    delete,
    export_backup,
    generate_manifest,
    get_model,
    get_models_list,
    get_server,
    get_server_list,
    import_backup,
    keep,
    list_backups,
    list_files,
    list_processes,
    manage_model_command,
    manage_server_command,
    parse_backup_id,
    receive_wal,
    replication_status,
    restore,
    show_servers,
    status,
    sync_info,
    terminate_process,
)
from barman.exceptions import (
    BadXlogSegmentName,
    WalArchiveContentError,
    WalRangeCheckError,
)
from barman.infofile import BackupInfo
from barman.server import Server


# noinspection PyMethodMayBeStatic
class TestCli(object):
    def test_get_server(self, monkeypatch):
        """
        Test the get_server method, providing a basic configuration

        :param monkeypatch monkeypatch: pytest patcher
        """
        # Mock the args from argparse
        args = Mock()
        args.server_name = "main"
        monkeypatch.setattr(
            barman,
            "__config__",
            build_config_from_dicts(
                main_conf={
                    "archiver": "on",
                }
            ),
        )
        server_main = get_server(args)
        # Expect the server to exists
        assert server_main
        # Expect the name to be the right one
        assert server_main.config.name == "main"

    def test_get_server_with_conflicts(self, monkeypatch, capsys):
        """
        Test get_server method using a configuration containing errors

        :param monkeypatch monkeypatch: pytest patcher
        """
        # Mock the args from argparse
        args = Mock()
        # conflicting directories
        monkeypatch.setattr(
            barman,
            "__config__",
            build_config_from_dicts(
                main_conf={
                    "wals_directory": "/some/barman/home/main/wals",
                    "basebackups_directory": "/some/barman/home/main/wals",
                    "archiver": "on",
                }
            ),
        )
        args.server_name = "main"
        with pytest.raises(SystemExit):
            get_server(args, True)
        out, err = capsys.readouterr()
        assert err
        assert "ERROR: Conflicting path:" in err

        # conflicting directories with on_error_stop=False
        monkeypatch.setattr(
            barman,
            "__config__",
            build_config_from_dicts(
                main_conf={
                    "wals_directory": "/some/barman/home/main/wals",
                    "basebackups_directory": "/some/barman/home/main/wals",
                    "archiver": "on",
                }
            ),
        )
        args.server_name = "main"
        get_server(args, on_error_stop=False)
        # In this case the server is returned and a warning message is emitted
        out, err = capsys.readouterr()
        assert err
        assert "ERROR: Conflicting path:" in err

    def test_get_server_inactive(self, monkeypatch):
        """
        Test that get_server correctly handles inactive servers.
        """
        # GIVEN an inactive server
        args = Mock()
        monkeypatch.setattr(
            barman, "__config__", build_config_from_dicts(main_conf={"active": "false"})
        )

        # WHEN get_server is called with skip_inactive=True
        # THEN a SystemExit is raised
        args.server_name = "main"
        with pytest.raises(SystemExit):
            get_server(args, skip_inactive=True)

        # AND WHEN get_server is called with skip_inactive=False
        # THEN a server is returned
        args.server_name = "main"
        assert get_server(args, skip_inactive=False) is not None

    @pytest.mark.parametrize(
        (
            "with_wal_streaming",
            "wal_streaming_conninfo",
            "wal_conninfo",
            "expected_streaming_conninfo",
            "expected_conninfo",
        ),
        (
            # If wal_streaming = False, regular conninfo and streaming_conninfo
            (False, "ws_conninfo", "w_conninfo", "s_conninfo", "conninfo"),
            # If wal_streaming_conninfo is not set then regular conninfo and
            # streaming_conninfo
            (True, None, None, "s_conninfo", "conninfo"),
            # If wal_streaming_conninfo is set then conninfo and streaming_conninfo
            # are overridden
            (True, "ws_conninfo", "w_conninfo", "ws_conninfo", "w_conninfo"),
            # If wal_streaming_conninfo is set and wal_conninfo is unset then
            # wal_streaming_conninfo is used for conninfo
            (True, "ws_conninfo", None, "ws_conninfo", "ws_conninfo"),
            # If wal_streaming_conninfo is not set then conninfo is overridden and
            # streaming_conninfo is not overridden if wal_conninfo is set
            (True, None, "w_conninfo", "s_conninfo", "w_conninfo"),
        ),
    )
    @patch("barman.cli.manage_server_command")
    def test_get_server_wal_streaming(
        self,
        _manage_server_command,
        with_wal_streaming,
        wal_streaming_conninfo,
        wal_conninfo,
        expected_streaming_conninfo,
        expected_conninfo,
        monkeypatch,
    ):
        """
        Test that get_server will return servers configured for WAL streaming
        purposes, that is the streaming_conninfo and conninfo values are replaced
        with WAL-specifc versions.
        """
        # GIVEN a server with the specified conninfo strings
        monkeypatch.setattr(
            barman,
            "__config__",
            build_config_from_dicts(
                global_conf=None,
                main_conf={
                    "streaming_conninfo": "s_conninfo",
                    "conninfo": "conninfo",
                    "wal_streaming_conninfo": wal_streaming_conninfo,
                    "wal_conninfo": wal_conninfo,
                },
            ),
        )
        # WHEN we create the server via barman.cli.get_server
        server = get_server(Mock(server_name="main"), wal_streaming=with_wal_streaming)
        # THEN the configuration has the expected streaming_conninfo and conninfo values
        assert server.config.streaming_conninfo == expected_streaming_conninfo
        assert server.config.conninfo == expected_conninfo

    def test_manage_server_command(self, monkeypatch, capsys):
        """
        Test manage_server_command method checking
        the various types of error output

        :param monkeypatch monkeypatch: pytest patcher
        """
        # Build a server with a config with path conflicts
        monkeypatch.setattr(
            barman,
            "__config__",
            build_config_from_dicts(
                main_conf=build_config_dictionary(
                    {
                        "wals_directory": "/some/barman/home/main/wals",
                        "basebackups_directory": "/some/barman/home/main/wals",
                        "archiver": "on",
                    }
                )
            ),
        )
        server = Server(barman.__config__.get_server("main"))
        # Test a not blocking WARNING message
        manage_server_command(server)
        out, err = capsys.readouterr()
        # Expect an ERROR message because of conflicting paths
        assert "ERROR: Conflicting path" in err

        # Build a server with a config without path conflicts
        monkeypatch.setattr(barman, "__config__", build_config_from_dicts())
        server = Server(barman.__config__.get_server("main"))
        # Set the server as not active
        server.config.active = False
        # Request to treat inactive as errors
        to_be_executed = manage_server_command(server, inactive_is_error=True)
        out, err = capsys.readouterr()
        # Expect a ERROR message because of a not active server
        assert "ERROR: Inactive server" in err
        assert not to_be_executed

        # Request to treat inactive as warning
        to_be_executed = manage_server_command(server, inactive_is_error=False)
        out, err = capsys.readouterr()
        # Expect no error whatsoever
        assert err == ""
        assert not to_be_executed

    def test_get_server_global_error_list(self, monkeypatch, capsys):
        """
        Test the management of multiple servers and the
        presence of global errors

        :param monkeypatch monkeypatch: pytest patcher
        """
        args = Mock()
        args.server_name = "main"
        # Build 2 servers with shared path.
        monkeypatch.setattr(
            barman,
            "__config__",
            build_config_from_dicts(
                global_conf=None,
                main_conf={
                    "basebackups_directory": "/some/barman/home/main/base",
                    "incoming_wals_directory": "/some/barman/home/main/incoming",
                    "wals_directory": "/some/barman/home/main/wals",
                    "backup_directory": "/some/barman/home/main",
                    "archiver": "on",
                },
                test_conf={
                    "basebackups_directory": "/some/barman/home/test/wals",
                    "incoming_wals_directory": "/some/barman/home/main/incoming",
                    "wals_directory": "/some/barman/home/main/wals",
                    "backup_directory": "/some/barman/home/main",
                    "archiver": "on",
                },
            ),
        )
        # Expect a conflict because of the shared paths
        with pytest.raises(SystemExit):
            get_server(args)
        out, err = capsys.readouterr()
        # Check for the presence of error messages
        assert err
        # Check paths in error messages
        assert (
            "Conflicting path: basebackups_directory=/some/barman/home/main/base" in err
        )
        assert (
            "Conflicting path: "
            "incoming_wals_directory=/some/barman/home/main/incoming" in err
        )
        assert "Conflicting path: wals_directory=/some/barman/home/main/wals" in err
        assert "Conflicting path: backup_directory=/some/barman/home/main" in err

    def test_get_server_list(self, monkeypatch, capsys):
        """
        Test the get_server_list method

        :param monkeypatch monkeypatch: pytest patcher
        """
        monkeypatch.setattr(barman, "__config__", build_config_from_dicts())
        server_dict = get_server_list()
        assert server_dict
        # Expect 2 test servers Main and Test
        assert len(server_dict) == 2
        # Test the method with global errors
        monkeypatch.setattr(
            barman,
            "__config__",
            build_config_from_dicts(
                global_conf=None,
                main_conf={
                    "basebackups_directory": "/some/barman/home/main/base",
                    "incoming_wals_directory": "/some/barman/home/main/incoming",
                    "wals_directory": "/some/barman/home/main/wals",
                    "backup_directory": "/some/barman/home/main",
                    "archiver": "on",
                },
                test_conf={
                    "basebackups_directory": "/some/barman/home/test/wals",
                    "incoming_wals_directory": "/some/barman/home/main/incoming",
                    "wals_directory": "/some/barman/home/main/wals",
                    "backup_directory": "/some/barman/home/main",
                    "archiver": "on",
                },
            ),
        )
        # Expect the method to fail and exit
        with pytest.raises(SystemExit):
            get_server_list()
        out, err = capsys.readouterr()
        # Check for the presence of error messages
        assert err
        # Check paths in error messages
        assert (
            "Conflicting path: basebackups_directory=/some/barman/home/main/base" in err
        )
        assert (
            "Conflicting path: "
            "incoming_wals_directory=/some/barman/home/main/incoming" in err
        )
        assert "Conflicting path: wals_directory=/some/barman/home/main/wals" in err
        assert "Conflicting path: backup_directory=/some/barman/home/main" in err

    def test_get_server_list_global_error_continue(self, monkeypatch):
        """
        Test the population of the list of global errors for diagnostic
        purposes (diagnose invocation)

        :param monkeypatch monkeypatch: pytest patcher
        """
        monkeypatch.setattr(
            barman,
            "__config__",
            build_config_from_dicts(
                global_conf=None,
                main_conf={
                    "backup_directory": "/some/barman/home/main",
                    "archiver": "on",
                },
                test_conf={
                    "backup_directory": "/some/barman/home/main",
                    "archiver": "on",
                },
            ),
        )
        server_dict = get_server_list(on_error_stop=False)
        global_error_list = barman.__config__.servers_msg_list
        # Check for the presence of servers
        assert server_dict
        # Check for the presence of global errors
        assert global_error_list
        assert len(global_error_list) == 6

    @pytest.mark.parametrize(
        (
            "with_wal_streaming",
            "wal_streaming_conninfo",
            "wal_conninfo",
            "expected_streaming_conninfo",
            "expected_conninfo",
        ),
        (
            # If wal_streaming = False, regular conninfo and streaming_conninfo
            (False, "ws_conninfo", "w_conninfo", "s_conninfo", "conninfo"),
            # If wal_streaming_conninfo is not set then regular conninfo and
            # streaming_conninfo
            (True, None, None, "s_conninfo", "conninfo"),
            # If wal_streaming_conninfo is set then conninfo and streaming_conninfo
            # are overridden
            (True, "ws_conninfo", "w_conninfo", "ws_conninfo", "w_conninfo"),
            # If wal_streaming_conninfo is set and wal_conninfo is unset then
            # wal_streaming_conninfo is used for conninfo
            (True, "ws_conninfo", None, "ws_conninfo", "ws_conninfo"),
            # If wal_streaming_conninfo is not set then conninfo is overriden and
            # streaming_conninfo is not overridden if wal_conninfo is set
            (True, None, "w_conninfo", "s_conninfo", "w_conninfo"),
        ),
    )
    def test_get_server_list_wal_streaming(
        self,
        with_wal_streaming,
        wal_streaming_conninfo,
        wal_conninfo,
        expected_streaming_conninfo,
        expected_conninfo,
        monkeypatch,
    ):
        """
        Test that get_server_list will return servers configured for WAL streaming
        purposes, that is the streaming_conninfo and conninfo values are replaced
        with WAL-specifc versions.
        """
        # GIVEN a server with the specified conninfo strings
        monkeypatch.setattr(
            barman,
            "__config__",
            build_config_from_dicts(
                global_conf=None,
                main_conf={
                    "streaming_conninfo": "s_conninfo",
                    "conninfo": "conninfo",
                    "wal_streaming_conninfo": wal_streaming_conninfo,
                    "wal_conninfo": wal_conninfo,
                },
            ),
        )
        # WHEN we create the server via barman.cli.get_server_list
        server_dict = get_server_list(wal_streaming=with_wal_streaming)
        # THEN the configuration has the expected streaming_conninfo and conninfo values
        assert (
            server_dict["main"].config.streaming_conninfo == expected_streaming_conninfo
        )
        assert server_dict["main"].config.conninfo == expected_conninfo

    @pytest.mark.parametrize(
        ("active", "disabled", "command"),
        [
            # Inactive servers should be listed by list_backups
            (False, False, "list_backups"),
            # Disabled servers should be listed by list_backups
            (True, True, "list_backups"),
            # Inactive servers should be listed by status
            (False, False, "status"),
            # Disabled servers should be listed by status
            (True, True, "status"),
        ],
    )
    @patch("barman.server.Server.list_backups")
    @patch("barman.server.Server.status")
    @patch("barman.cli.get_server_list")
    def test_commands_with_inactive_disabled_servers(
        self,
        mock_get_server_list,
        mock_status,
        mock_list_backups,
        active,
        disabled,
        command,
        monkeypatch,
    ):
        """
        Test that list_backups and status commands work with inactive and disabled servers.

        This verifies the fix for allowing these commands to process inactive/disabled
        servers by passing skip_inactive=False and skip_disabled=False.
        """
        # GIVEN a server that is either inactive or disabled
        monkeypatch.setattr(
            barman,
            "__config__",
            build_config_from_dicts(
                main_conf={
                    "active": str(active).lower(),
                    "archiver": "on",
                }
            ),
        )
        server = build_real_server({"main": barman.__config__.get_server("main")})

        # Mock the server to have the expected active/disabled state
        server.config.active = active
        server.config.disabled = disabled
        if disabled:
            server.config.msg_list = ["Test error message"]

        # Mock get_server_list to return our server
        mock_get_server_list.return_value = {"main": server}

        # WHEN the command is called with the server
        args = Mock()
        args.server_name = ["main"]
        args.minimal = False
        if command == "status":
            args.target = "all"
            args.source = "backup-host"

        # Import and call the appropriate command
        if command == "list_backups":
            with pytest.raises(SystemExit):
                list_backups(args)
        else:
            with pytest.raises(SystemExit):
                status(args)

        # THEN get_server_list was called with skip_inactive=False and skip_disabled=False
        mock_get_server_list.assert_called_once()
        call_args = mock_get_server_list.call_args
        assert call_args[0][0] == args  # First positional arg is args
        assert call_args[1].get("skip_inactive") is False
        assert call_args[1].get("skip_disabled") is False

        # AND the appropriate server method was called
        if command == "list_backups":
            mock_list_backups.assert_called_once()
        else:
            mock_status.assert_called_once()

    def test_get_model(self, monkeypatch):
        """
        Test the get_model method, providing a basic configuration

        :param monkeypatch monkeypatch: pytest patcher
        """
        # Mock the args from argparse
        args = Mock()
        args.model_name = "main:model"
        monkeypatch.setattr(
            barman,
            "__config__",
            build_config_from_dicts(
                with_model=True,
            ),
        )
        model_main = get_model(args)
        # Expect the model to exists
        assert model_main
        # Expect the name to be the right one
        assert model_main.name == "main:model"

    @pytest.mark.parametrize("model", [None, MagicMock()])
    @patch("barman.cli.output")
    def test_manage_model_command(self, mock_output, model):
        """Test :func:`manage_model_command`.

        Ensure it returns the expected result and log the expected message.
        """
        expected = model is not None

        assert manage_model_command(model, "SOME_MODEL") == expected

        if model is None:
            mock_output.error.assert_called_once_with(
                "Unknown model '%s'" % "SOME_MODEL"
            )

    def test_get_models_list_invalid_args(self):
        """Test :func:`get_models_list`.

        Ensure an :exc:`AssertionError` is thrown when calling with invalid args.
        """
        mock_args = Mock(model_name="SOME_MODEL")

        with pytest.raises(AssertionError):
            get_models_list(mock_args)

    def test_get_models_list_none_args(self, monkeypatch):
        """Test :func:`get_models_list`.

        Ensure the call brings all models when ``args`` is ``None``.
        """
        monkeypatch.setattr(
            barman, "__config__", build_config_from_dicts(with_model=True)
        )
        # we only have the ``main:model`` model by default
        model_list = get_models_list()
        assert len(model_list) == 1
        assert list(model_list.keys())[0] == "main:model"
        assert isinstance(model_list["main:model"], barman.config.ModelConfig)

    def test_get_models_list_valid_args(self, monkeypatch):
        """Test :func:`get_models_list`.

        Ensure it brings a list with the requested models if ``args`` is given.
        """
        monkeypatch.setattr(
            barman, "__config__", build_config_from_dicts(with_model=True)
        )

        mock_args = Mock(model_name=["main:model", "SOME_MODEL"])
        # we only have the ``main:model`` model by default, so ``SOME_MODEL``
        # should be ``None``
        model_list = get_models_list(mock_args)
        assert len(model_list) == 2
        assert sorted(list(model_list.keys())) == ["SOME_MODEL", "main:model"]
        assert isinstance(model_list["main:model"], barman.config.ModelConfig)
        assert model_list["SOME_MODEL"] is None

    @pytest.fixture
    def mock_backup_info(self):
        backup_info = Mock()
        backup_info.status = BackupInfo.DONE
        backup_info.tablespaces = []
        backup_info.compression = None
        backup_info.parent_backup_id = None
        return backup_info

    @pytest.fixture
    def mock_restore_args(self):
        args = Mock()
        args.backup_id = "20170823T104400"
        args.server_name = "main"
        args.destination_directory = "recovery_dir"
        args.tablespace = None
        args.target_name = None
        args.target_tli = None
        args.target_immediate = None
        args.target_time = None
        args.target_xid = None
        args.target_lsn = None
        args.recovery_staging_path = None
        args.local_staging_path = None
        args.staging_path = None
        args.staging_location = None
        return args

    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_restore_multiple_targets(
        self,
        get_server_mock,
        parse_backup_id_mock,
        mock_backup_info,
        mock_restore_args,
        monkeypatch,
        capsys,
    ):
        get_server_mock.return_value.use_backup_cloud_storage = False
        get_server_mock.return_value.use_wal_cloud_storage = False
        parse_backup_id_mock.return_value = mock_backup_info

        monkeypatch.setattr(
            barman,
            "__config__",
            build_config_from_dicts(
                main_conf={
                    "archiver": "on",
                }
            ),
        )

        # Testing mutual exclusiveness of target options
        args = mock_restore_args
        args.backup_id = "20170823T104400"
        args.server_name = "main"
        args.destination_directory = "recovery_dir"
        args.target_immediate = True
        args.target_time = "2021-01-001 00:00:00.000"

        with pytest.raises(SystemExit):
            restore(args)

        _, err = capsys.readouterr()
        assert (
            "ERROR: You cannot specify multiple targets for the recovery "
            "operation" in err
        )

    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_restore_one_target(
        self,
        get_server_mock,
        parse_backup_id_mock,
        mock_backup_info,
        mock_restore_args,
        monkeypatch,
        capsys,
    ):
        get_server_mock.return_value.use_backup_cloud_storage = False
        get_server_mock.return_value.use_wal_cloud_storage = False
        parse_backup_id_mock.return_value = mock_backup_info

        monkeypatch.setattr(
            barman,
            "__config__",
            build_config_from_dicts(
                main_conf={
                    "archiver": "on",
                }
            ),
        )

        # This parameters are fine
        args = mock_restore_args
        args.backup_id = "20170823T104400"
        args.server_name = "main"
        args.destination_directory = "recovery_dir"
        args.target_action = None

        with pytest.raises(SystemExit):
            restore(args)

        _, err = capsys.readouterr()
        assert "" == err

    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_restore_default_target(
        self,
        get_server_mock,
        parse_backup_id_mock,
        mock_backup_info,
        mock_restore_args,
        monkeypatch,
        capsys,
    ):
        get_server_mock.return_value.use_backup_cloud_storage = False
        get_server_mock.return_value.use_wal_cloud_storage = False
        parse_backup_id_mock.return_value = mock_backup_info

        monkeypatch.setattr(
            barman,
            "__config__",
            build_config_from_dicts(
                main_conf={
                    "archiver": "on",
                }
            ),
        )

        # This parameters are fine
        args = mock_restore_args
        args.backup_id = "20170823T104400"
        args.server_name = "main"
        args.destination_directory = "recovery_dir"
        args.target_action = None

        with pytest.raises(SystemExit):
            restore(args)

        _, err = capsys.readouterr()
        assert "" == err

    @pytest.mark.parametrize(
        (
            "recovery_options",
            "get_wal_arg",
            "no_get_wal_arg",
            "expect_get_wal",
        ),
        [
            # WHEN there are no recovery options set
            # AND neither --get-wal nor --no-get-wal are used
            # THEN no get_wal option is expected
            ("", False, False, False),
            # OR --get-wal is not used and --no-get-wal is used
            # THEN no get_wal option is expected
            ("", False, True, False),
            # OR --get-wal is used and --no-get-wal is not used
            # THEN the get_wal option is expected
            ("", True, False, True),
            # WHEN get-wal is set in recovery options
            # AND neither --get-wal nor --no-get-wal are used
            # THEN the get_wal option is expected
            ("get-wal", False, False, True),
            # OR --get-wal is not used and --no-get-wal is used
            # THEN no get_wal option is expected
            ("get-wal", False, True, False),
            # OR --get-wal is used and --no-get-wal is not used
            # THEN the get_wal option is expected
            ("get-wal", True, False, True),
        ],
    )
    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_restore_get_wal(
        self,
        get_server_mock,
        parse_backup_id_mock,
        mock_backup_info,
        mock_restore_args,
        recovery_options,
        get_wal_arg,
        no_get_wal_arg,
        expect_get_wal,
        monkeypatch,
        capsys,
    ):
        # GIVEN a backup
        parse_backup_id_mock.return_value = mock_backup_info
        mock_backup_info.is_incremental = False
        # AND the backup is not encrypted
        mock_backup_info.encryption = None
        # AND a configuration with the specified recovery options
        config = build_config_from_dicts(
            global_conf={"recovery_options": recovery_options}
        )
        server = config.get_server("main")
        get_server_mock.return_value.config = server
        monkeypatch.setattr(
            barman,
            "__config__",
            (config,),
        )
        # AND the server is NOT configured for cloud storage
        get_server_mock.return_value.use_backup_cloud_storage = False
        get_server_mock.return_value.use_wal_cloud_storage = False

        # WHEN the specified --get-wal / --no-get-wal combinations are used
        if get_wal_arg:
            mock_restore_args.get_wal = True
        elif no_get_wal_arg:
            mock_restore_args.get_wal = False
        else:
            del mock_restore_args.get_wal

        # WITH a barman recover command
        with pytest.raises(SystemExit):
            restore(mock_restore_args)

        # THEN then the presence of the get_wal recovery option matches expectations
        if expect_get_wal:
            assert barman.config.RecoveryOptions.GET_WAL in server.recovery_options
        else:
            assert barman.config.RecoveryOptions.GET_WAL not in server.recovery_options

        # AND there are no errors
        _out, err = capsys.readouterr()
        assert "" == err

    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_restore_no_get_wal_cloud_storage_fallback(
        self,
        get_server_mock,
        parse_backup_id_mock,
        mock_backup_info,
        mock_restore_args,
        capsys,
    ):
        """
        Test that a warning is issued and get-wal is re-enabled when --no-get-wal
        is used with a server that has WALs stored in cloud storage, even when
        GET_WAL was already in recovery_options.
        """
        # GIVEN a backup
        parse_backup_id_mock.return_value = mock_backup_info
        mock_backup_info.is_incremental = False
        mock_backup_info.encryption = None
        # AND a server configured for cloud WAL storage
        get_server_mock.return_value.use_backup_cloud_storage = False
        get_server_mock.return_value.use_wal_cloud_storage = True
        # AND recovery_options already contains GET_WAL
        get_server_mock.return_value.config.recovery_options = {
            barman.config.RecoveryOptions.GET_WAL
        }
        # AND --no-get-wal is passed
        mock_restore_args.get_wal = False
        # WHEN the restore command is run
        with pytest.raises(SystemExit):
            restore(mock_restore_args)
        # THEN a warning is logged
        _out, err = capsys.readouterr()
        assert (
            "get-wal is required for servers with WALs stored in cloud storage. "
            "Automatically enabling --get-wal."
        ) in err
        # AND GET_WAL is re-added to recovery_options
        assert (
            barman.config.RecoveryOptions.GET_WAL
            in get_server_mock.return_value.config.recovery_options
        )

    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_restore_get_wal_enabled_when_no_get_wal_flag_with_cloud_storage(
        self,
        get_server_mock,
        parse_backup_id_mock,
        mock_backup_info,
        mock_restore_args,
        capsys,
    ):
        """
        Test that a warning is issued and get-wal is automatically enabled when
        --no-get-wal is used with a server that has WALs stored in cloud storage.
        """
        # GIVEN a backup
        parse_backup_id_mock.return_value = mock_backup_info
        mock_backup_info.is_incremental = False
        mock_backup_info.encryption = None
        # AND a server configured for cloud WAL storage
        get_server_mock.return_value.use_backup_cloud_storage = False
        get_server_mock.return_value.use_wal_cloud_storage = True
        get_server_mock.return_value.config.recovery_options = set()
        # AND --no-get-wal is passed
        mock_restore_args.get_wal = False
        # WHEN the restore command is run
        with pytest.raises(SystemExit):
            restore(mock_restore_args)
        # THEN a warning is logged
        _out, err = capsys.readouterr()
        assert (
            "get-wal is required for servers with WALs stored in cloud storage. "
            "Automatically enabling --get-wal."
        ) in err
        # AND GET_WAL is added to recovery_options
        assert (
            barman.config.RecoveryOptions.GET_WAL
            in get_server_mock.return_value.config.recovery_options
        )

    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_restore_get_wal_enabled_when_not_in_recovery_options_with_cloud_storage(
        self,
        get_server_mock,
        parse_backup_id_mock,
        mock_backup_info,
        mock_restore_args,
        capsys,
    ):
        """
        Test that a warning is issued and get-wal is automatically enabled when
        recovery_options does not contain get-wal and server has WALs stored in
        cloud storage.
        """
        # GIVEN a backup
        parse_backup_id_mock.return_value = mock_backup_info
        mock_backup_info.is_incremental = False
        mock_backup_info.encryption = None
        # AND a server configured for cloud WAL storage
        get_server_mock.return_value.use_backup_cloud_storage = False
        get_server_mock.return_value.use_wal_cloud_storage = True
        get_server_mock.return_value.config.recovery_options = set()
        # AND no get-wal flag is passed
        del mock_restore_args.get_wal
        # WHEN the restore command is run
        with pytest.raises(SystemExit):
            restore(mock_restore_args)
        # THEN a warning is logged
        _out, err = capsys.readouterr()
        assert (
            "get-wal is required for servers with WALs stored in cloud storage. "
            "Automatically enabling --get-wal."
        ) in err
        # AND GET_WAL is added to recovery_options
        assert (
            barman.config.RecoveryOptions.GET_WAL
            in get_server_mock.return_value.config.recovery_options
        )

    @pytest.mark.parametrize(
        (
            "recovery_options",
            "delta_restore_arg",
            "no_delta_restore_arg",
            "expect_delta_restore",
        ),
        [
            # WHEN there are no recovery options set
            # AND neither --delta-restore nor --no-delta-restore are used
            # THEN no get_wal option is expected
            ("", False, False, False),
            # OR --delta-restore is not used and --no-delta-restore is used
            # THEN no get_wal option is expected
            ("", False, True, False),
            # OR --delta-restore is used and --no-delta-restore is not used
            # THEN the get_wal option is expected
            ("", True, False, True),
            # WHEN --delta-restore is set in recovery options
            # AND neither --delta-restore nor --no-delta-restore are used
            # THEN the get_wal option is expected
            ("delta-restore", False, False, True),
            # OR --delta-restore is not used and --no-delta-restore is used
            # THEN no get_wal option is expected
            ("delta-restore", False, True, False),
            # OR --delta-restore is used and --no-delta-restore is not used
            # THEN the get_wal option is expected
            ("delta-restore", True, False, True),
        ],
    )
    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_restore_delta_restore(
        self,
        get_server_mock,
        parse_backup_id_mock,
        mock_backup_info,
        mock_restore_args,
        recovery_options,
        delta_restore_arg,
        no_delta_restore_arg,
        expect_delta_restore,
        monkeypatch,
        capsys,
    ):
        # GIVEN a backup
        parse_backup_id_mock.return_value = mock_backup_info
        mock_backup_info.is_incremental = False
        # AND the backup is not encrypted
        mock_backup_info.encryption = None
        # AND a configuration with the specified recovery options
        config = build_config_from_dicts(
            global_conf={"recovery_options": recovery_options}
        )
        server = config.get_server("main")
        get_server_mock.return_value.config = server
        monkeypatch.setattr(
            barman,
            "__config__",
            (config,),
        )
        # AND the server is NOT configured for cloud storage
        get_server_mock.return_value.use_backup_cloud_storage = False
        get_server_mock.return_value.use_wal_cloud_storage = False

        # WHEN the specified --delta-restore / --no-delta-restore combinations are used
        if delta_restore_arg:
            mock_restore_args.delta_restore = True
        elif no_delta_restore_arg:
            mock_restore_args.delta_restore = False
        else:
            del mock_restore_args.delta_restore

        # WITH a barman recover command
        with pytest.raises(SystemExit):
            restore(mock_restore_args)

        # THEN then the presence of the delta_restore recovery option matches expectations
        if expect_delta_restore:
            assert (
                barman.config.RecoveryOptions.DELTA_RESTORE in server.recovery_options
            )
        else:
            assert (
                barman.config.RecoveryOptions.DELTA_RESTORE
                not in server.recovery_options
            )

        # AND there are no errors
        _out, err = capsys.readouterr()
        assert "" == err

    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_restore_no_delta_restore_will_error_out(
        self,
        get_server_mock,
        parse_backup_id_mock,
        mock_backup_info,
        mock_restore_args,
        monkeypatch,
        capsys,
    ):
        # GIVEN a backup
        parse_backup_id_mock.return_value = mock_backup_info
        # AND the backup is not encrypted
        mock_backup_info.encryption = None
        # AND a configuration with the specified recovery options
        config = build_config_from_dicts(
            global_conf={"recovery_options": "delta-restore"}
        )
        server = config.get_server("main")
        get_server_mock.return_value.config = server
        monkeypatch.setattr(
            barman,
            "__config__",
            (config,),
        )
        # AND the server is NOT configured for cloud storage
        get_server_mock.return_value.use_backup_cloud_storage = False
        get_server_mock.return_value.use_wal_cloud_storage = False

        # 1. Local restore with incremental backup
        mock_backup_info.is_incremental = True
        mock_restore_args.remote_ssh_command = False
        # WITH a barman recover command
        with pytest.raises(SystemExit):
            restore(mock_restore_args)

        # AND there are no errors
        _out, err = capsys.readouterr()
        assert (
            "Cannot restore a backup locally with delta mode when the backup is not "
            "plain or is stored in the cloud." in err
        )

        # 2. Local restore with compressed backup
        mock_backup_info.is_incremental = False
        mock_backup_info.compression = "gzip"
        # WITH a barman recover command
        with pytest.raises(SystemExit):
            restore(mock_restore_args)

        # AND there are no errors
        _out, err = capsys.readouterr()
        assert (
            "Cannot restore a backup locally with delta mode when the backup is not "
            "plain or is stored in the cloud." in err
        )

        # 3. Local restore with encrypted backup
        mock_backup_info.is_incremental = False
        mock_backup_info.compression = False
        mock_backup_info.encryption = "gpg"
        # WITH a barman recover command
        with pytest.raises(SystemExit):
            restore(mock_restore_args)

        # AND there are no errors
        _out, err = capsys.readouterr()
        assert (
            "Cannot restore a backup locally with delta mode when the backup is not "
            "plain or is stored in the cloud." in err
        )

        # 4. Local restore with a plain backup stored in the cloud
        mock_backup_info.is_incremental = False
        mock_backup_info.compression = False
        mock_backup_info.encryption = None
        get_server_mock.return_value.use_backup_cloud_storage = True
        # WITH a barman recover command
        with pytest.raises(SystemExit):
            restore(mock_restore_args)

        # AND there are no errors
        _out, err = capsys.readouterr()
        assert (
            "Cannot restore a backup locally with delta mode when the backup is not "
            "plain or is stored in the cloud." in err
        )

        # 5. Remote restore with any backup and staging_location="remote"
        get_server_mock.return_value.use_backup_cloud_storage = False
        mock_backup_info.is_incremental = False
        mock_backup_info.compression = False
        mock_backup_info.encryption = "gpg"
        mock_restore_args.remote_ssh_command = "ssh pghost"
        mock_restore_args.staging_location = "remote"
        # WITH a barman recover command
        with pytest.raises(SystemExit):
            restore(mock_restore_args)

        # AND there are no errors
        _out, err = capsys.readouterr()
        assert (
            "Cannot restore a backup remotely with delta mode when "
            "'staging_location=remote" in err
        )

    @patch("barman.cli.get_server")
    @patch("barman.cli.parse_staging_path")
    def test_restore_staging_path(
        self, mock_parser, mock_get_server, mock_restore_args, monkeypatch, capsys
    ):
        """
        Test the restore CLI function with a staging path.
        """
        # GIVEN a server with a configuration
        config = build_config_from_dicts()
        server = config.get_server("main")
        mock_get_server.return_value.config = server
        monkeypatch.setattr(
            barman,
            "__config__",
            (config,),
        )
        # AND the server is NOT configured for cloud storage
        mock_get_server.return_value.use_backup_cloud_storage = False
        mock_get_server.return_value.use_wal_cloud_storage = False

        mock_restore_args.staging_path = "/some/staging/path"

        # Case 1: a parsing error occurs
        mock_parser.side_effect = ValueError("Parse error")
        with pytest.raises(SystemExit):
            restore(mock_restore_args)
        # THEN an error is raised and logged
        _, err = capsys.readouterr()
        assert "ERROR: Cannot parse staging path: Parse error" in err

        # Case 2: a valid staging path is provided
        mock_parser.side_effect = None
        mock_parser.return_value = "/some/staging/path"
        with pytest.raises(SystemExit):
            restore(mock_restore_args)
        # THEN the server's staging path is set correctly
        assert server.staging_path == "/some/staging/path"

    @patch("barman.cli.get_server")
    def test_restore_staging_location(
        self,
        mock_get_server,
        mock_restore_args,
        monkeypatch,
        capsys,
    ):
        """
        Test the restore CLI function with a staging location.
        """
        # GIVEN a server with a configuration
        config = build_config_from_dicts()
        server = config.get_server("main")
        mock_get_server.return_value.config = server
        monkeypatch.setattr(
            barman,
            "__config__",
            (config,),
        )
        # AND the server is NOT configured for cloud storage
        mock_get_server.return_value.use_backup_cloud_storage = False
        mock_get_server.return_value.use_wal_cloud_storage = False

        # Case 1: When remote-ssh-command is not set
        mock_restore_args.staging_location = "remote"
        mock_restore_args.remote_ssh_command = None
        with pytest.raises(SystemExit):
            restore(mock_restore_args)
        # THEN an error is raised and logged
        _, err = capsys.readouterr()
        assert (
            "ERROR: --staging-location as remote requires "
            "--remote-ssh-command to be set"
        ) in err

        # Case 2: When remote-ssh-command is set
        mock_restore_args.remote_ssh_command = "ssh postgres@pg"
        with pytest.raises(SystemExit):
            restore(mock_restore_args)
        # THEN the server's staging path is set correctly
        assert server.staging_location == mock_restore_args.staging_location

    @pytest.mark.parametrize(
        (
            "staging_path, recovery_staging_path, local_staging_path, is_incremental, compression, encryption, should_fail, should_warn"
        ),
        [
            # Case 1: compressed backup, no staging_path, no recovery_staging_path -> should not fail
            (None, None, None, False, "gzip", None, False, False),
            # Case 2: compressed backup, no staging_path, recovery_staging_path set -> should warn, not fail
            (
                None,
                "/path/to/some/recovery/staging",
                None,
                False,
                "gzip",
                None,
                False,
                True,
            ),
            # Case 3: incremental backup, no staging_path, no local_staging_path -> should not fail
            (None, None, None, True, None, None, False, False),
            # Case 4: incremental backup, no staging_path, local_staging_path set -> should warn, not fail
            (None, None, "/path/to/some/local/staging", True, None, None, False, True),
            # Case 5: encrypted backup, no staging_path, no local_staging_path -> should fail
            (None, None, None, False, None, "gpg", False, False),
            # Case 6: encrypted backup, no staging_path, local_staging_path set -> should warn, not fail
            (
                None,
                None,
                "/path/to/some/local/staging",
                False,
                None,
                "gpg",
                False,
                True,
            ),
            # Case 7: compressed backup, staging_path set -> should not fail, no warning
            ("some/staging/path", None, None, False, "gzip", None, False, False),
            # Case 8: incremental backup, staging_path set -> should not fail, no warning
            ("some/staging/path", None, None, True, None, None, False, False),
            # Case 9: encrypted backup, staging_path set -> should not fail, no warning
            ("some/staging/path", None, None, False, None, "gpg", False, False),
        ],
    )
    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_restore_staging_path_supports_deprecated_options(
        self,
        mock_get_server,
        parse_backup_id_mock,
        mock_restore_args,
        mock_backup_info,
        monkeypatch,
        capsys,
        staging_path,
        recovery_staging_path,
        local_staging_path,
        is_incremental,
        compression,
        encryption,
        should_fail,
        should_warn,
    ):
        """
        Test the restore CLI function considers and supports the deprecated
        staging options when validating.
        """
        # GIVEN a server with a configuration
        config = build_config_from_dicts()
        server = config.get_server("main")
        mock_get_server.return_value.config = server
        monkeypatch.setattr(
            barman,
            "__config__",
            (config,),
        )
        # AND the server is NOT configured for cloud storage
        mock_get_server.return_value.use_backup_cloud_storage = False
        mock_get_server.return_value.use_wal_cloud_storage = False

        # Set the staging path options
        mock_restore_args.staging_path = staging_path
        mock_restore_args.recovery_staging_path = recovery_staging_path
        mock_restore_args.local_staging_path = local_staging_path

        # Set relevant backup_info attributes
        parse_backup_id_mock.return_value = mock_backup_info
        mock_backup_info.is_incremental = is_incremental
        mock_backup_info.compression = compression
        mock_backup_info.encryption = encryption
        mock_backup_info.server = server

        # IF it should fail THEN an error is raised and logged
        if should_fail:
            with pytest.raises(SystemExit):
                restore(mock_restore_args)
            _, err = capsys.readouterr()
            assert "ERROR: Cannot restore from backup" in err
            return

        # ELSE it runs successfully
        with pytest.raises(SystemExit):
            restore(mock_restore_args)

        # AND IF it should warn THEN a warning is logged about deprecated options
        if should_warn:
            _, err = capsys.readouterr()
            assert (
                "WARNING: recovery_staging_path and local_staging_path, and their equivalent CLI "
                "options --recovery-staging-path and --local-staging-path, are "
                "deprecated and will be removed in a future release. "
                "Please use staging_path and staging_location, and their equivalent CLI "
                "options --staging-path and --staging-location, instead." in err
            )
        # ELSE no warning is logged
        else:
            _, err = capsys.readouterr()
            assert "WARNING" not in err

    @pytest.mark.parametrize(
        ("status", "should_error"),
        [
            (BackupInfo.DONE, False),
            (BackupInfo.WAITING_FOR_WALS, False),
            (BackupInfo.FAILED, True),
            (BackupInfo.EMPTY, True),
            (BackupInfo.SYNCING, True),
            (BackupInfo.STARTED, True),
        ],
    )
    @patch("barman.output.error")
    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_restore_backup_status(
        self,
        get_server_mock,
        parse_backup_id_mock,
        error_mock,
        status,
        should_error,
        mock_restore_args,
    ):

        server = build_mocked_server(name="test_server")

        get_server_mock.return_value = server
        get_server_mock.return_value.use_backup_cloud_storage = False
        get_server_mock.return_value.use_wal_cloud_storage = False

        backup_info = build_test_backup_info(
            server=server,
            backup_id="test_backup_id",
            status=status,
        )

        parse_backup_id_mock.return_value = backup_info
        mock_restore_args.backup_id = "test_backup_id"
        mock_restore_args.snapshot_recovery_instance = None

        with pytest.raises(
            SystemExit,
        ):
            restore(mock_restore_args)

        if should_error:
            error_mock.assert_called_once_with(
                "Cannot restore from backup '%s' of server "
                "'%s': backup status is not DONE",
                "test_backup_id",
                "test_server",
            )
        else:
            error_mock.assert_not_called()

    @pytest.mark.parametrize(
        (
            "snapshots_info",
            "snapshot_recovery_args",
            "extra_recovery_args",
            "error_message",
        ),
        (
            # If there is no snapshot_info but snapshot args are used then there should
            # be an error
            (
                None,
                {
                    "snapshot_recovery_instance": "test_instance",
                },
                {},
                (
                    "Backup backup_id is not a snapshot backup but the following "
                    "snapshot arguments have been used: --snapshot-recovery-instance"
                ),
            ),
            # If there is snapshot_info but no snapshot args then there should be an
            # error
            (
                Mock(snapshots=[]),
                {},
                {},
                (
                    "Backup backup_id is a snapshot backup and the following required "
                    "arguments have not been provided: --snapshot-recovery-instance"
                ),
            ),
            # If there is snapshot_info, snapshot args and also tablespace mappings
            # then there should be an error
            (
                Mock(snapshots=[]),
                {
                    "snapshot_recovery_instance": "test_instance",
                },
                {"tablespace": ("tbs1:/path/to/tbs1",)},
                (
                    "Backup backup_id is a snapshot backup therefore tablespace "
                    "relocation rules cannot be used"
                ),
            ),
            # If there is snapshot_info and snapshot args then there should not be an
            # error
            (
                Mock(snapshots=[]),
                {
                    "snapshot_recovery_instance": "test_instance",
                },
                {},
                None,
            ),
        ),
    )
    @patch("barman.cli.get_server")
    @patch("barman.cli.parse_backup_id")
    def test_restore_snapshots(
        self,
        parse_backup_id_mock,
        get_server_mock,
        mock_backup_info,
        mock_restore_args,
        snapshots_info,
        snapshot_recovery_args,
        extra_recovery_args,
        error_message,
        capsys,
    ):
        # GIVEN a backup with the specified snapshots_info
        mock_backup_info.snapshots_info = snapshots_info
        mock_backup_info.backup_id = "backup_id"
        mock_backup_info.tablespaces.append(Mock())
        mock_backup_info.tablespaces[-1].name = "tbs1"
        parse_backup_id_mock.return_value = mock_backup_info
        # AND the specified additional recovery args
        mock_restore_args.snapshot_recovery_instance = None
        extra_recovery_args.update(snapshot_recovery_args)
        for k, v in extra_recovery_args.items():
            setattr(mock_restore_args, k, v)
        # AND the server is NOT configured for cloud storage
        get_server_mock.return_value.use_backup_cloud_storage = False
        get_server_mock.return_value.use_wal_cloud_storage = False

        # WHEN barman recover is called
        with pytest.raises(SystemExit):
            restore(mock_restore_args)

        # THEN if we expected an error the error was observed
        server = get_server_mock.return_value
        _, err = capsys.readouterr()
        if error_message:
            assert error_message in err
            # AND recover was not called
            server.recover.assert_not_called()
        else:
            # AND if we expected success, the server's recover method was called
            server.recover.assert_called_once()
            # AND the snapshot arguments were passed
            assert (
                server.recover.call_args_list[0][1]["recovery_instance"]
                == snapshot_recovery_args["snapshot_recovery_instance"]
            )

    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_restore_recovery_instance_kwarg_not_passed(
        self, get_server_mock, parse_backup_id_mock, mock_backup_info, mock_restore_args
    ):
        """
        Verifies that recovery_instance is not passed to server.recover for
        non-snapshot recoveries.
        """
        # GIVEN a regular non-snapshot basebackup
        mock_backup_info.snapshots_info = None
        parse_backup_id_mock.return_value = mock_backup_info
        # AND the args do not specify a recovery instance
        mock_restore_args.snapshot_recovery_instance = None
        # AND the args do not specify any other snapshot provider options
        mock_restore_args.azure_resource_group = None
        mock_restore_args.gcp_zone = None
        # AND the server is NOT configured for cloud storage
        get_server_mock.return_value.use_backup_cloud_storage = False
        get_server_mock.return_value.use_wal_cloud_storage = False

        # WHEN barman recover is called
        with pytest.raises(SystemExit):
            restore(mock_restore_args)

        # THEN recover was called once
        get_server_mock.return_value.recover.assert_called_once()
        # AND recovery_instance was not a keyword argument
        assert (
            "recovery_instance"
            not in get_server_mock.return_value.recover.call_args_list[0][1]
        )

    @pytest.mark.parametrize(
        ("arg", "arg_alias"),
        (
            ("gcp_zone", "snapshot_recovery_zone"),
            ("azure_resource_group", None),
            ("aws_region", None),
        ),
    )
    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_restore_snapshot_provider_args(
        self,
        get_server_mock,
        parse_backup_id_mock,
        mock_backup_info,
        mock_restore_args,
        arg,
        arg_alias,
    ):
        """
        Verifies that snapshot provider args override the server config variables.
        """
        # GIVEN a server config
        config = get_server_mock.return_value.config
        # AND the specified arg is set to an initial value in the config
        initial_value = "initial"
        setattr(config, arg, initial_value)
        # AND the backup being recovered is a snapshot backup
        mock_backup_info.snapshots_info = Mock(snapshots=[])
        parse_backup_id_mock.return_value = mock_backup_info
        # AND the server is NOT configured for cloud storage
        get_server_mock.return_value.use_backup_cloud_storage = False
        get_server_mock.return_value.use_wal_cloud_storage = False

        # WHEN recover is called without overriding the config
        setattr(mock_restore_args, arg, None)
        if arg_alias is not None:
            setattr(mock_restore_args, arg_alias, None)
        with pytest.raises(SystemExit):
            restore(mock_restore_args)
        # THEN the config value is unchanged
        assert getattr(config, arg) == initial_value

        # WHEN recover is called with the override argument
        updated_value = "updated"
        setattr(mock_restore_args, arg, updated_value)
        with pytest.raises(SystemExit):
            restore(mock_restore_args)
        # THEN the config value is updated
        assert getattr(config, arg) == updated_value

        # WHEN recover is called with the alias
        final_value = "final"
        if arg_alias is not None:
            setattr(mock_restore_args, arg_alias, final_value)
            setattr(mock_restore_args, arg, None)
            with pytest.raises(SystemExit):
                restore(mock_restore_args)
            # THEN the config value is updated
            assert getattr(config, arg) == final_value

    @pytest.mark.parametrize(
        ("target_option", "target", "should_error"),
        (  # Test allowed target_options
            ("target_time", "2025-01-07 12:01:00", False),
            ("target_lsn", "3/5F000000", False),
            (None, None, False),
            ("target_immediate", True, True),
            ("target_xid", "12345", True),
            ("target_name", "whatever_name", True),
        ),
    )
    @patch("barman.cli.get_server")
    def test_restore_with_backup_id_auto(
        self,
        mock_get_server,
        target_option,
        target,
        should_error,
        mock_restore_args,
        capsys,
    ):
        """
        Test the function restore will have the correct behaviour when restoring with
        "auto" as the backup_id. The sequence of calls are tested and possible errors
        and messages.
        """
        server = build_mocked_server(name="test_server")
        mock_get_server.return_value = server
        mock_get_server.return_value.use_backup_cloud_storage = False
        mock_get_server.return_value.use_wal_cloud_storage = False
        # Testing mutual exclusiveness of target options
        args = mock_restore_args
        setattr(args, "backup_id", "auto")
        setattr(args, target_option, target) if target_option else None
        with pytest.raises(SystemExit):
            restore(args)

        if should_error:
            _, err = capsys.readouterr()
            error_msg = (
                "For PITR without a backup_id, the only possible recovery targets "
                "are target_time and target_lsn. '%s' recovery target is not "
                "allowed without a backup_id." % target_option
            )
            assert error_msg in err
        else:
            if target_option is None:
                mock = mock_get_server.return_value.get_last_backup_id
                options = []
            elif target_option == "target_time":
                mock = (
                    mock_get_server.return_value.get_closest_backup_id_from_target_time
                )
                options = [target, None]
            elif target_option == "target_lsn":
                mock = (
                    mock_get_server.return_value.get_closest_backup_id_from_target_lsn
                )
                options = [target, None]
            mock.assert_called_once_with(*options)
            backup_id = mock.return_value
            mock_get_server.return_value.get_backup.assert_called_once_with(backup_id)

    @pytest.mark.parametrize(
        ("target_option", "target", "target_tli"),
        (  # Test allowed target_options
            ("target_time", "2025-01-07 12:01:00", 1),
            ("target_time", "2025-01-07 12:01:00", None),
            ("target_lsn", "3/5F000000", 1),
            ("target_lsn", "3/5F000000", None),
            (None, None, 1),
            (None, None, None),
        ),
    )
    @patch("barman.cli.parse_target_tli")
    @patch("barman.cli.get_server")
    def test_restore_with_backup_id_auto_with_target_tli(
        self,
        mock_get_server,
        mock_parse_target_tli,
        target_option,
        target,
        target_tli,
        mock_restore_args,
    ):
        """
        Test the function restore will have the correct behaviour when restoring with
        "auto" as the backup_id. The sequence of calls are tested and possible errors
        and messages.
        """
        server = build_mocked_server(name="test_server")
        mock_get_server.return_value = server
        mock_get_server.return_value.use_backup_cloud_storage = False
        mock_get_server.return_value.use_wal_cloud_storage = False
        # Testing mutual exclusiveness of target options
        args = mock_restore_args
        setattr(args, "backup_id", "auto")
        setattr(args, "target_tli", target_tli)
        setattr(args, target_option, target) if target_option else None
        mock_parse_target_tli.return_value = target_tli
        with pytest.raises(SystemExit):
            restore(args)

        if target_option is None:
            if target_tli is None:
                mock = mock_get_server.return_value.get_last_backup_id
                options = []
            else:
                mock = mock_get_server.return_value.get_last_backup_id_from_target_tli
                options = [target_tli]
        elif target_option == "target_time":
            mock = mock_get_server.return_value.get_closest_backup_id_from_target_time
            options = [target, target_tli]
        elif target_option == "target_lsn":
            mock = mock_get_server.return_value.get_closest_backup_id_from_target_lsn
            options = [target, target_tli]
        mock.assert_called_once_with(*options)
        backup_id = mock.return_value
        mock_get_server.return_value.get_backup.assert_called_once_with(backup_id)

    @patch("barman.cli.get_server")
    def test_restore_with_backup_id_auto_no_candidate_backup_found(
        self, mock_get_server, mock_restore_args, capsys
    ):
        """
        Test the function restore will have the correct behaviour when restoring with
        "auto" as the backup_id and no suitable backup_id is found.
        """
        server = build_mocked_server(name="test_server")
        mock_get_server.return_value = server
        mock_get_server.return_value.use_backup_cloud_storage = False
        mock_get_server.return_value.use_wal_cloud_storage = False
        args = mock_restore_args
        target_option = "target_lsn"
        target = "3/5F000000"
        setattr(args, "backup_id", "auto")
        setattr(args, target_option, target) if target_option else None
        mock_get_server.return_value.get_closest_backup_id_from_target_lsn.return_value = None
        with pytest.raises(SystemExit):
            restore(args)
        _, err = capsys.readouterr()
        error_msg = "Cannot find any candidate backup for recovery."
        assert error_msg in err

    def test_check_target_action(self):
        # The following ones must work
        assert None is check_target_action(None)
        assert "pause" == check_target_action("pause")
        assert "promote" == check_target_action("promote")
        assert "shutdown" == check_target_action("shutdown")

        # Every other value is an error
        with pytest.raises(ArgumentTypeError):
            check_target_action("invalid_target_action")

    @pytest.mark.parametrize(
        ("config_value", "arg_value", "expected_value"),
        [
            # If args is not set then we expect the config value to be set
            (False, None, False),
            (True, None, True),
            # If args is False then it should override the config value
            (False, False, False),
            (True, False, False),
            # If args is True then it should override the config value
            (False, True, True),
            (True, True, True),
        ],
    )
    @patch("barman.server.Server.backup")
    @patch("barman.cli.get_server_list")
    def test_backup_immediate_checkpoint(
        self,
        mock_get_server_list,
        _mock_server_backup,
        config_value,
        arg_value,
        expected_value,
        capsys,
    ):
        """
        Verifies that the immediate_checkpoint flag is set on the postgres
        connection.
        """
        # GIVEN a server with immediate_checkpoint set in the config
        server_name = "test server"
        mock_config = MagicMock(
            name=server_name,
            immediate_checkpoint=config_value,
            retention_policy=None,
            primary_ssh_command=None,
            disabled=False,
            barman_lock_directory="/path/to/lockdir",
            basebackups_directory="/path/to/basebackups",
            wals_directory="/path/to/wals",
            backup_compression=None,
        )
        server = Server(mock_config)
        mock_server_list = {server_name: server}
        mock_get_server_list.return_value = mock_server_list

        # WHEN backup is called with the immediate_checkpoint arg
        mock_args = Mock(server_name=server_name, backup_id=None)
        if arg_value is not None:
            mock_args.immediate_checkpoint = arg_value
        else:
            # OR WHEN backup is called with no immediate_checkpoint arg
            del mock_args.immediate_checkpoint
        with pytest.raises(SystemExit):
            backup(mock_args)

        # THEN the config and the postgres connection have the expected
        # value for the config/arg combination
        assert server.config.immediate_checkpoint is expected_value
        assert server.postgres.immediate_checkpoint is expected_value

    @patch("barman.cli.BackupManifest")
    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_generate_manifest(
        self, mock_get_server, _mock_parse_backup_id, _mock_backup_manifest, capsys
    ):
        """Verify expected log message is received on success."""
        # GIVEN a backup for a server
        args = Mock()
        args.server_name = "test_server"
        args.backup_id = "test_backup_id"
        mock_get_server.return_value = Mock(use_backup_cloud_storage=False)

        # WHEN a backup manifest is successfully created
        with pytest.raises(SystemExit):
            generate_manifest(args)

        # THEN the expected message is in the logs
        out, _err = capsys.readouterr()
        assert (
            "Backup manifest for backup '%s' successfully generated for server %s"
            % (args.backup_id, args.server_name)
            in out
        )

    @patch("barman.cli.output", wraps=output)
    @patch(
        "barman.cli.get_server",
    )
    @patch("barman.cli.parse_backup_id")
    def test_generate_manifest_not_supported_in_cloud(
        self, _, mock_get_server, mock_output
    ):
        """Verify appropriate error is raised when trying to generate a manifest in cloud."""
        # GIVEN a server with a cloud storage as backup
        mock_get_server.return_value = Mock(use_backup_cloud_storage=True)
        # AND the following args
        args = Mock()
        args.server_name = "test_server"
        args.backup_id = "test_backup_id"

        # WHEN generate_manifest is called
        with pytest.raises(SystemExit):
            generate_manifest(args)

        # THEN the expected error message is logged
        mock_output.error.assert_called_once_with(
            "Cannot generate backup manifest for backup '%s' of server '%s' because "
            "a cloud backup storage is configured. The manifest generation is only "
            "supported for local backup storage.",
            args.backup_id,
            args.server_name,
        )

    @pytest.mark.parametrize(
        ("option", "server_fun"),
        (
            # If no options are used then receive-wal should not run.
            (None, "receive_wal"),
            # If any option is set then receive-wal should run.
            ("create_slot", "create_physical_repslot"),
            ("drop_slot", "drop_repslot"),
            ("reset", "receive_wal"),
            ("stop", "kill"),
        ),
    )
    @patch("barman.cli.get_server_list")
    def test_receive_wal_inactive_server(
        self,
        mock_get_server_list,
        option,
        server_fun,
    ):
        """Verify appropriate options work with inactive servers."""
        # GIVEN an inactive server
        test_server_name = "an_arbitrary_server_name"
        config = MagicMock()
        config.active = False
        config.disabled = False
        config.retention_policy = None
        config.last_backup_maximum_age = None
        server = Mock(config=config)
        mock_server_list = {test_server_name: server}
        mock_get_server_list.return_value = mock_server_list

        # AND a set of args with the specified receive-wal option
        args = Mock(
            server_name=test_server_name,
            create_slot=None,
            drop_slot=None,
            reset=None,
            stop=None,
        )
        if option is not None:
            setattr(args, option, True)

        # WHEN receive_wal is called against the inactive server
        with pytest.raises(SystemExit):
            receive_wal(args)

        if option is not None:
            # THEN the expected server function was called
            getattr(server, server_fun).assert_called_once()
        else:
            # OR if there were no options, the expected function was not called
            getattr(server, server_fun).assert_not_called()

    @patch("barman.cli.output.warning")
    @patch("barman.cli.get_server")
    def test_receive_wal_stop_emits_deprecation_warning(
        self, mock_get_server, mock_warning
    ):
        """
        Check that using --stop emits a deprecation warning via output.warning
        directing users to use barman terminate-process instead.
        """
        # GIVEN a server and args with --stop set
        mock_server = build_mocked_server(name="main")
        mock_get_server.return_value = mock_server
        args = Mock(
            server_name="main",
            stop=True,
            reset=False,
            create_slot=False,
            drop_slot=False,
            if_not_exists=False,
        )

        # WHEN receive_wal is called with --stop
        with pytest.raises(SystemExit):
            receive_wal(args)

        # THEN a deprecation warning was emitted via output.warning
        mock_warning.assert_called_once()
        assert "--stop is deprecated" in mock_warning.call_args[0][0]

        # AND the server kill method was still called
        mock_server.kill.assert_called_once_with("receive-wal")

    @patch("barman.cli.barman.__config__")
    @patch("barman.cli.barman.utils.lock_files_cleanup")
    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.ConfigChangesProcessor")
    @patch("barman.cli.ConfigUpdateLock")
    @patch("barman.cli.get_server_list")
    def test_cron_passes_inactive_servers_to_server_cron(
        self,
        mock_get_server_list,
        _mock_config_lock,
        _mock_changes_processor,
        _mock_close,
        _mock_lock_cleanup,
        _mock_config,
    ):
        """
        ``barman cron`` must no longer filter inactive servers out at the
        CLI level: they must be handed off to ``Server.cron()`` so it can
        stop any lingering ``receive-wal`` subprocess.
        """
        # GIVEN a fake server returned by get_server_list
        server = Mock()
        mock_get_server_list.return_value = {"main": server}
        args = Mock(keep_descriptors=False)

        # WHEN cron is invoked
        cron(args)

        # THEN get_server_list is called with skip_inactive=False so that
        # inactive servers reach Server.cron() for cleanup
        mock_get_server_list.assert_called_once_with(
            skip_inactive=False, skip_disabled=True, wal_streaming=True
        )
        # AND Server.cron is invoked on the returned server
        server.cron.assert_called_once_with(keep_descriptors=False)

    @pytest.mark.parametrize(
        ("backup_id", "expected_backup_id"),
        (
            # `latest` and `last` should always return the most recent backup
            ("latest", "20221110T120000"),
            ("last", "20221110T120000"),
            # `oldest` and `first` should always return the earliest backup
            ("oldest", "20221106T120000"),
            ("first", "20221106T120000"),
            # `last-failed` should always return the last backup with FAILED status
            ("last-failed", "20221108T120000"),
            # Backup names should always return the backup with the corresponding ID
            ("named backup", "20221107T120000"),
            # Backup names should resolve regardless of the backup status
            ("failed backup", "20221108T120000"),
            ("started backup", "20221105T120000"),
            # The backup ID should return the backup with that ID
            ("20221109T120000", "20221109T120000"),
        ),
    )
    @patch("barman.backup.BackupManager._load_backup_cache")
    def test_parse_backup_id(
        self, _mock_load_backup_cache, backup_id, expected_backup_id
    ):
        # GIVEN a server with a list of backups
        server = build_real_server()
        backup_infos = {
            "20221110T120000": Mock(
                backup_id="20221110T120000", status="DONE", backup_type="full"
            ),
            "20221109T120000": Mock(
                backup_id="20221109T120000", status="DONE", backup_type="full"
            ),
            "20221108T120000": Mock(
                backup_id="20221108T120000",
                backup_name="failed backup",
                status="FAILED",
                backup_type="full",
            ),
            "20221107T120000": Mock(
                backup_id="20221107T120000",
                backup_name="named backup",
                status="DONE",
                backup_type="full",
            ),
            "20221106T120000": Mock(
                backup_id="20221106T120000", status="DONE", backup_type="full"
            ),
            "20221105T120000": Mock(
                backup_id="20221105T120000",
                backup_name="started backup",
                status="STARTED",
                backup_type="full",
            ),
        }
        server.backup_manager._backup_cache = backup_infos

        # WHEN parse_backup_id is called with a given backup ID
        args = Mock(backup_id=backup_id)
        backup_info = parse_backup_id(server, args)

        # THEN the expected backup_info is returned
        assert backup_info is backup_infos[expected_backup_id]

    @patch("barman.backup.BackupManager._load_backup_cache")
    def test_parse_backup_id_name_shared_by_backups_in_different_status(
        self, _mock_load_backup_cache, capsys
    ):
        """
        Verify that a name shared by backups in different statuses is ambiguous.
        """
        # GIVEN a server with a failed and a done backup sharing the same name
        server = build_real_server()
        server.backup_manager._backup_cache = {
            "20221109T120000": Mock(
                backup_id="20221109T120000",
                backup_name="nightly",
                status="DONE",
                backup_type="full",
            ),
            "20221108T120000": Mock(
                backup_id="20221108T120000",
                backup_name="nightly",
                status="FAILED",
                backup_type="full",
            ),
        }

        # WHEN parse_backup_id is called with that name
        args = Mock(backup_id="nightly")

        # THEN an error is raised
        with pytest.raises(SystemExit):
            parse_backup_id(server, args)

        # AND it lists the matching backups
        _out, err = capsys.readouterr()
        assert "Multiple backups found matching name 'nightly'" in err
        assert "20221109T120000" in err
        assert "20221108T120000" in err

    @pytest.mark.parametrize(
        ("backup_infos", "backup_id"),
        (
            # Cases where backups exist but the requested backup can't be found
            # should raise an error
            (
                {
                    "20221110T120000": Mock(backup_id="20221110T120000", status="DONE"),
                },
                "20221109T120000",
            ),
            (
                {
                    "20221110T120000": Mock(backup_id="20221110T120000", status="DONE"),
                },
                "no-matching name",
            ),
            (
                {
                    "20221110T120000": Mock(backup_id="20221110T120000", status="DONE"),
                },
                "",
            ),
            # Cases where no backups exist so no requested backups can be found
            # should raise the usual "Unknown backup" error
            ({}, "20221109T120000"),
            ({}, "no-matching name"),
            ({}, "latest"),
            ({}, "last"),
            ({}, "oldest"),
            ({}, "first"),
            ({}, "last-failed"),
            ({}, "last-full"),
            ({}, "latest-full"),
        ),
    )
    @patch("barman.backup.BackupManager._load_backup_cache")
    def test_parse_backup_id_no_match(
        self, _mock_load_backup_cache, backup_infos, backup_id, capsys
    ):
        # GIVEN a server with a list of backups
        server = build_real_server()
        server.backup_manager._backup_cache = backup_infos

        # WHEN parse_backup_id is called with a backup ID or name which does not exist
        args = Mock(backup_id=backup_id)

        # THEN an error is raised
        with pytest.raises(SystemExit):
            parse_backup_id(server, args)

        # AND the expected error is returned
        _out, err = capsys.readouterr()
        assert "Unknown backup '%s' for server 'main'" % backup_id in err

    @pytest.mark.parametrize(
        ("backup_id", "expected_backup_id"),
        (
            ("latest-full", "20221110T120000"),
            ("last-full", "20221110T120000"),
        ),
    )
    def test_parse_backup_id_shortcut_full(
        self,
        backup_id,
        expected_backup_id,
    ):
        server = build_mocked_server()
        backup_infos = {
            "20221110T120000": Mock(backup_id="20221110T120000", status="DONE"),
            "20221109T120000": Mock(backup_id="20221109T120000", status="DONE"),
            "20221106T120000": Mock(backup_id="20221106T120000", status="DONE"),
        }
        server.backup_manager._backup_cache = backup_infos

        args = Mock(backup_id=backup_id)
        server.get_backup.return_value = backup_infos[expected_backup_id]
        backup_info = parse_backup_id(server, args)
        server.get_last_full_backup_id.assert_called_once_with()
        server.get_backup.assert_called_once_with(
            server.get_last_full_backup_id.return_value
        )
        assert backup_info is backup_infos[expected_backup_id]

    @patch("barman.server.Server.replication_status")
    def test_replication_status(self, replication_status_mock, monkeypatch, capsys):
        """
        Test the test_replication_status method

        :param MagicMock replication_status_mock: Mock object for the replication_status method of the server
        :param monkeypatch monkeypatch: pytest patcher
        :param capsys: fixture that allow to access stdout/stderr output
        """
        # Simple test case, ensure that passive nodes are skipped
        # Monkeypatch the config and make `main` a passive node
        testing_conf = build_config_from_dicts(
            main_conf={
                "primary_ssh_command": "ssh fakeuser@fakehost",
            }
        )
        monkeypatch.setattr(barman, "__config__", testing_conf)
        # Mock object simulating the args
        args = MagicMock()
        args.server_name = ["all"]
        args.minimal = "minimal"
        # SystemExit exception will be issued even in case of success
        with pytest.raises(SystemExit):
            replication_status(args)
        out, err = capsys.readouterr()
        # Ensure there is an output and main is skipped
        assert out
        assert out.strip() == "Skipping passive server 'main'"

    @pytest.mark.parametrize(
        ("source", "wal_streaming_arg"),
        (
            # If the source is "backup-host" then we expect the server was fetched
            # without wal_streaming
            ("backup-host", False),
            # If the source is "wal-host" then we expect the server was fetched
            # with wal_streaming
            ("wal-host", True),
        ),
    )
    @patch("barman.cli.get_server_list")
    @patch("barman.server.Server.replication_status")
    def test_replication_status_source(
        self, _replication_status_mock, get_server_list_mock, source, wal_streaming_arg
    ):
        """
        Verify that the server is retrieved with either WAL conninfo strings or non-WAL
        conninfo strings depending on the value of the source argument.
        """
        # WHEN replication_status is called with the specified source arg
        args = MagicMock()
        args.server_name = ["main"]
        args.source = source
        with pytest.raises(SystemExit):
            replication_status(args)
        # THEN get_server_list was called with the expected wal_streaming argument
        get_server_list_mock.assert_called_once_with(
            args,
            skip_inactive=True,
            skip_passive=True,
            wal_streaming=wal_streaming_arg,
        )

    @patch("barman.cli.get_server")
    @patch("barman.cli.ProcessManager")
    @patch("barman.cli.output")
    def test_list_processes_empty(
        self, mock_output, mock_process_manager, mock_get_server
    ):
        """
        Verify that the `list-processes` command correctly handles the case
        where there are no active subprocesses.
        """
        # Prepare a dummy server with a config that has a name attribute.
        dummy_server = Mock()
        dummy_server.config.name = "test_server"
        mock_get_server.return_value = dummy_server

        # Simulate an empty processes list
        instance_proc_mgr = mock_process_manager.return_value
        instance_proc_mgr.list.return_value = []

        # Call the command with args
        args = Mock()
        args.server_name = "test_server"
        list_processes(args)

        # Verify that the output.result was called correctly and closed
        mock_output.result.assert_called_once_with("list_processes", [], "test_server")
        mock_output.close_and_exit.assert_called_once()

    @patch("barman.cli.get_server")
    @patch("barman.cli.ProcessManager")
    @patch("barman.cli.output")
    def test_list_processes_non_empty(
        self, mock_output, mock_process_manager, mock_get_server
    ):
        """
        Verify that the `list-processes` command correctly handles a non-empty
        list of active subprocesses.
        """
        # Prepare a dummy server with name attribute in config
        dummy_server = Mock()
        dummy_server.config.name = "test_server"
        mock_get_server.return_value = dummy_server

        # Simulate a non-empty processes list
        processes_list = [
            {"PID": "1234", "Process": "backup"},
            {"PID": "5678", "Process": "restore"},
        ]
        instance_proc_mgr = mock_process_manager.return_value
        instance_proc_mgr.list.return_value = processes_list

        # Call the command with args
        args = Mock()
        args.server_name = "test_server"
        list_processes(args)

        # Verify that the output.result was called correctly and closed
        mock_output.result.assert_called_once_with(
            "list_processes", processes_list, "test_server"
        )
        mock_output.close_and_exit.assert_called_once()

    @patch("barman.cli.get_server")
    @patch("barman.cli.ProcessManager")
    @patch("barman.cli.output")
    def test_list_processes_inactive_server(
        self, mock_output, mock_process_manager, mock_get_server
    ):
        """
        Verify that the `list-processes` command works with an inactive server.

        An inactive server should allow read-only operations like listing
        processes.
        """
        # GIVEN an inactive server
        dummy_server = Mock()
        dummy_server.config.name = "inactive_server"
        dummy_server.config.active = False
        mock_get_server.return_value = dummy_server

        # AND some processes
        processes_list = [{"PID": "9999", "Process": "receive-wal"}]
        instance_proc_mgr = mock_process_manager.return_value
        instance_proc_mgr.list.return_value = processes_list

        # WHEN calling list-processes
        args = Mock()
        args.server_name = "inactive_server"
        list_processes(args)

        # THEN get_server should be called with skip_inactive=False
        mock_get_server.assert_called_once_with(
            args,
            skip_inactive=False,
            inactive_is_error=False,
            skip_disabled=False,
            disabled_is_error=False,
        )

        # AND the output should show the processes
        mock_output.result.assert_called_once_with(
            "list_processes", processes_list, "inactive_server"
        )
        mock_output.close_and_exit.assert_called_once()

    @patch("barman.cli.get_server")
    @patch("barman.cli.output")
    def test_terminate_process(self, mock_output, mock_get_server):
        """
        Test that the terminate_process command performs the expected
        actions.
        """
        args = Mock()
        args.server_name = "test_server"
        args.task = "backup"

        dummy_server = Mock()
        dummy_server.config.name = "test_server"
        dummy_server.kill = MagicMock(return_value=True)
        mock_get_server.return_value = dummy_server

        terminate_process(args)

        dummy_server.kill.assert_called_once_with(args.task)
        mock_output.close_and_exit.assert_called_once()

    @patch("barman.cli.get_server")
    @patch("barman.cli.output")
    def test_terminate_process_inactive_server(self, mock_output, mock_get_server):
        """
        Verify that the `terminate-process` command works with an inactive server.

        An inactive server should allow maintenance operations like terminating
        lingering processes (e.g., orphaned receive-wal).
        """
        # GIVEN an inactive server
        args = Mock()
        args.server_name = "inactive_server"
        args.task = "receive-wal"

        dummy_server = Mock()
        dummy_server.config.name = "inactive_server"
        dummy_server.config.active = False
        dummy_server.kill = MagicMock(return_value=True)
        mock_get_server.return_value = dummy_server

        # WHEN calling terminate-process
        terminate_process(args)

        # THEN get_server should be called with skip_inactive=False
        mock_get_server.assert_called_once_with(
            args,
            skip_inactive=False,
            inactive_is_error=False,
            skip_disabled=False,
            disabled_is_error=False,
        )

        # AND the server's kill method should be called
        dummy_server.kill.assert_called_once_with(args.task)
        mock_output.close_and_exit.assert_called_once()

    @patch("barman.cli.get_server")
    @patch("barman.cli.output")
    def test_sync_info_inactive_server(self, mock_output, mock_get_server):
        """
        Verify that the `sync-info` command works with an inactive server.

        An inactive server should allow read-only operations like sync-info.
        """
        # GIVEN an inactive server
        dummy_server = Mock()
        dummy_server.config.name = "inactive_server"
        dummy_server.config.active = False
        mock_get_server.return_value = dummy_server

        # WHEN calling sync-info without --primary option
        args = Mock()
        args.server_name = "inactive_server"
        args.primary = False
        args.last_wal = None
        args.last_position = None

        sync_info(args)

        # THEN get_server should be called with skip_inactive=False
        mock_get_server.assert_called_once_with(
            args,
            skip_inactive=False,
            inactive_is_error=False,
            skip_disabled=False,
            disabled_is_error=False,
        )

        # AND the server method should be called
        dummy_server.sync_status.assert_called_once_with(None, None)
        mock_output.close_and_exit.assert_called_once()

    @pytest.mark.parametrize(
        "command, command_args",
        [
            (check_backup, {"backup_id": "test_backup_id"}),
            (keep, {"backup_id": "test_backup_id", "release": True}),
            (delete, {"backup_id": "test_backup_id"}),
        ],
    )
    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.Server")
    @patch("barman.cli.output")
    def test_catalog_commands_skip_inactive_server(
        self,
        mock_output,
        mock_server_class,
        mock_parse_backup_id,
        command,
        command_args,
        monkeypatch,
    ):
        """
        Verify that commands which modify the backup catalog are skipped on an
        inactive server.

        An inactive server does not necessarily own its catalog, e.g. when it
        points to a cloud bucket shared with another Barman installation.
        """
        # GIVEN an inactive server
        config = build_config_from_dicts(main_conf={"active": "false"})
        monkeypatch.setattr(barman, "__config__", config)
        dummy_server = Mock()
        dummy_server.config = config.get_server("main")
        mock_server_class.return_value = dummy_server
        mock_output.close_and_exit.side_effect = SystemExit
        args = Mock(server_name="main", **command_args)

        # WHEN calling the command
        with pytest.raises(SystemExit):
            command(args)

        # THEN the server is skipped
        mock_output.info.assert_called_once_with("Skipping inactive server 'main'")
        # AND the backup is never retrieved nor touched
        mock_parse_backup_id.assert_not_called()
        dummy_server.check_backup.assert_not_called()
        dummy_server.delete_backup.assert_not_called()
        dummy_server.backup_manager.keep_backup.assert_not_called()
        dummy_server.backup_manager.release_keep.assert_not_called()

    @pytest.mark.parametrize(
        ("status", "checked", "expect_error"),
        [
            (BackupInfo.DONE, True, False),
            (BackupInfo.FAILED, True, False),
            (BackupInfo.WAITING_FOR_WALS, True, True),
            # The check was skipped, e.g. another process holds the backup lock
            (BackupInfo.WAITING_FOR_WALS, False, True),
            (BackupInfo.DONE, False, True),
        ],
    )
    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    @patch("barman.cli.output")
    def test_check_backup_exit_code(
        self,
        mock_output,
        mock_get_server,
        mock_parse_backup_id,
        status,
        checked,
        expect_error,
    ):
        """
        Verify the exit code reported by `check-backup`.

        An error, which makes the command exit with 1, is emitted for a
        ``WAITING_FOR_WALS`` backup after a check, and when the check was not
        performed. Other results are left to the error set while checking the
        backup.
        """
        # GIVEN a backup with the status left by the check
        args = Mock()
        dummy_server = Mock()
        dummy_server.config.name = "main"
        dummy_server.check_backup.return_value = checked
        mock_get_server.return_value = dummy_server
        mock_backup_info = Mock()
        mock_backup_info.backup_id = "test_backup_id"
        mock_backup_info.status = status
        mock_parse_backup_id.return_value = mock_backup_info

        # WHEN calling check-backup
        check_backup(args)

        # THEN an error is emitted only when expected, without being logged
        if expect_error:
            mock_output.error.assert_called_once()
            kwargs = mock_output.error.call_args.kwargs
            assert "exit_code" not in kwargs
            assert kwargs["log"] is False
        else:
            mock_output.error.assert_not_called()

        # AND the command should exit through the output module
        mock_output.close_and_exit.assert_called_once()

    @pytest.mark.parametrize(
        "arg_timeout, config_timeout, expected_timeout",
        [(None, None, 30), (None, 300, 300), (600, 300, 600)],
    )
    @patch("barman.output.close_and_exit")
    @patch("barman.cli.get_server_list")
    def test_backup_check_timeout_cli_arg_overrides_config_option(
        self,
        mock_get_server_list,
        mock_close_and_exit,
        arg_timeout,
        config_timeout,
        expected_timeout,
    ):
        """
        Verify the check_timeout from args overrides check_timeout from configuration
        option when running a backup command.
        """
        config = {"main_conf": {"check_timeout": config_timeout}}
        server = build_real_server(**config if config_timeout is not None else {})

        mock_server_list = {"main": server}
        mock_get_server_list.return_value = mock_server_list
        mock_close_and_exit.return_value = None

        args = Mock()
        args.sever_name = "main"
        args.check_timeout = arg_timeout
        args.backup_id = "test_backup"
        backup(args)
        assert server.config.check_timeout == expected_timeout

    @pytest.mark.parametrize(
        "arg_timeout, config_timeout, expected_timeout",
        [(None, None, 30), (None, 300, 300), (600, 300, 600)],
    )
    @patch("barman.cli.output")
    @patch("barman.cli.get_server_list")
    def test_check_check_timeout_cli_arg_overrides_config_option(
        self,
        mock_get_server_list,
        mock_output,
        arg_timeout,
        config_timeout,
        expected_timeout,
    ):
        """
        Verify the check_timeout from args overrides check_timeout from configuration
        option when running a backup command.
        """
        config = {"main_conf": {"check_timeout": config_timeout}}
        server = build_mocked_server(**config if config_timeout is not None else {})
        server.config.active = True
        server.config.active = False
        mock_server_list = {"main": server}
        mock_get_server_list.return_value = mock_server_list

        args = Mock()
        args.sever_name = "main"
        args.check_timeout = arg_timeout
        args.backup_id = "test_backup"
        args.nagios = False  # This has to be assigned to `False`, otherwise this is a
        # leaky tests. the `output.set_output_writer` uses a global
        # variable that will impact other tests.
        check(args)
        assert server.config.check_timeout == expected_timeout
        server.check.assert_called_once_with()
        mock_output.init.assert_called_once_with("check", "main", False, False)
        mock_output.close_and_exit.assert_called_once_with()

    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    @patch("barman.cli.output")
    def test_list_files(
        self,
        mock_output,
        mock_get_server,
        mock_parse_backup,
    ):
        """
        Test that `list_files` yields files under the backup directory for
        each target and empty dirs when requested.
        """
        args = Mock()
        args.sever_name = "test_server"
        args.backup_id = "test_backup_id"
        args.target = "data"
        args.list_empty_directories = False
        dummy_server = Mock()
        dummy_server.config.name = "test_server"
        mock_get_server.return_value = dummy_server

        mock_parse_backup.return_value.backup_id = "test_backup_id"

        mock_parse_backup.return_value.get_directory_entries.return_value = [
            "non-empty_dir/file.txt"
        ]

        list_files(args)
        mock_output.info.assert_called_once_with("non-empty_dir/file.txt", log=False)
        mock_parse_backup.return_value.get_directory_entries.assert_called_once_with(
            "data", empty_dirs=False
        )

    @pytest.mark.parametrize(
        ("target", "end_wal", "expect_error"),
        [
            ("standalone", None, True),
            ("standalone", "0000000100000000000000FF", False),
            ("data", None, False),
            ("wal", None, False),
            ("full", None, False),
        ],
    )
    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    @patch("barman.cli.output")
    def test_list_files_without_end_wal(
        self,
        mock_output,
        mock_get_server,
        mock_parse_backup,
        target,
        end_wal,
        expect_error,
    ):
        """
        Test that `list_files` only refuses the ``standalone`` target when the
        backup has no ``end_wal``, as the WAL range is unbounded in that case.
        """
        # GIVEN a backup, possibly without end_wal
        args = Mock()
        args.sever_name = "test_server"
        args.backup_id = "test_backup_id"
        args.target = target
        args.list_empty_directories = False
        dummy_server = Mock()
        dummy_server.config.name = "test_server"
        mock_get_server.return_value = dummy_server
        backup_info = mock_parse_backup.return_value
        backup_info.backup_id = "test_backup_id"
        backup_info.end_wal = end_wal
        backup_info.get_directory_entries.return_value = []
        # The real close_and_exit raises SystemExit: emulate it so the test
        # fails if list_files proceeds past the guard.
        mock_output.close_and_exit.side_effect = SystemExit(0)

        # WHEN list_files is called
        if expect_error:
            with pytest.raises(SystemExit):
                list_files(args)
        else:
            list_files(args)

        # THEN it errors out only for standalone without end_wal
        if expect_error:
            mock_output.error.assert_called_once_with(
                "Cannot list the files of backup '%s' of server '%s' in standalone "
                "mode: the backup has no end_wal. The backup might be incomplete.",
                "test_backup_id",
                "test_server",
            )
            backup_info.get_directory_entries.assert_not_called()
        else:
            mock_output.error.assert_not_called()
            backup_info.get_directory_entries.assert_called_once_with(
                target, empty_dirs=False
            )

    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_list_files_bad_xlog_segment_name(
        self, mock_get_server, mock_parse_backup_id, capsys
    ):
        """
        Test list_files handles BadXlogSegmentName exception.
        """
        mock_server = Mock()
        mock_server.config.name = "main"
        mock_backup_info = Mock()
        mock_backup_info.get_directory_entries.side_effect = BadXlogSegmentName(
            "badseg"
        )
        mock_parse_backup_id.return_value = mock_backup_info
        mock_get_server.return_value = mock_server
        args = Mock()
        args.server_name = "main"
        args.backup_id = "20190101T000000"
        args.target = "standalone"
        args.list_empty_directories = False
        with pytest.raises(SystemExit):
            list_files(args)
        out, err = capsys.readouterr()
        assert "invalid xlog segment name" in err
        assert 'Please run "barman rebuild-xlogdb main"' in err


class TestKeepCli(object):
    @pytest.fixture
    def mock_args(self):
        args = Mock()
        args.sever_name = "test_server"
        args.backup_id = "test_backup_id"
        args.release = None
        args.status = None
        args.target = None
        yield args

    @pytest.fixture
    def monkeypatch_config(self, monkeypatch):
        monkeypatch.setattr(
            barman,
            "__config__",
            build_config_from_dicts(),
        )

    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_barman_keep(
        self,
        mock_get_server,
        mock_parse_backup_id,
        mock_args,
        monkeypatch_config,
    ):
        """Verify barman keep command calls keep_backup"""
        mock_args.target = "standalone"
        mock_parse_backup_id.return_value.backup_id = "test_backup_id"
        mock_parse_backup_id.return_value.status = BackupInfo.DONE
        mock_parse_backup_id.return_value.is_incremental = False
        keep(mock_args)
        mock_get_server.return_value.backup_manager.keep_backup.assert_called_once_with(
            "test_backup_id", "standalone"
        )

    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_barman_keep_fails_if_no_target_release_or_status_provided(
        self,
        mock_get_server,
        mock_parse_backup_id,
        mock_args,
        capsys,
    ):
        """
        Verify barman keep command fails if none of --release, --status or --target
        are provided.
        """
        mock_parse_backup_id.return_value.backup_id = "test_backup_id"
        mock_parse_backup_id.return_value.is_incremental = False
        mock_parse_backup_id.return_value.status = BackupInfo.DONE
        with pytest.raises(SystemExit):
            keep(mock_args)
        _out, err = capsys.readouterr()
        assert (
            "one of the arguments -r/--release -s/--status --target is required" in err
        )
        mock_get_server.return_value.backup_manager.keep_backup.assert_not_called()

    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_barman_keep_backup_not_done(
        self,
        mock_get_server,
        mock_parse_backup_id,
        mock_args,
        capsys,
    ):
        """Verify barman keep command will not add keep if backup is not done"""
        mock_args.target = "standalone"
        mock_parse_backup_id.return_value.backup_id = "test_backup_id"
        mock_parse_backup_id.return_value.is_incremental = False
        mock_parse_backup_id.return_value.status = BackupInfo.WAITING_FOR_WALS
        with pytest.raises(SystemExit):
            keep(mock_args)
        _out, err = capsys.readouterr()
        assert (
            "Cannot add keep to backup test_backup_id because it has status "
            "WAITING_FOR_WALS. Only backups with status DONE can be kept."
        ) in err
        mock_get_server.return_value.backup_manager.keep_backup.assert_not_called()

    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_barman_keep_release(
        self,
        mock_get_server,
        mock_parse_backup_id,
        mock_args,
        monkeypatch_config,
    ):
        """Verify `barman keep --release` command calls release_keep"""
        mock_parse_backup_id.return_value.backup_id = "test_backup_id"
        mock_args.release = True
        keep(mock_args)
        mock_get_server.return_value.backup_manager.release_keep.assert_called_once_with(
            "test_backup_id"
        )

    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_barman_keep_status(
        self,
        mock_get_server,
        mock_parse_backup_id,
        mock_args,
        monkeypatch_config,
        capsys,
    ):
        """Verify `barman keep --status` command prints get_keep_target output"""
        mock_parse_backup_id.return_value.backup_id = "test_backup_id"
        mock_parse_backup_id.return_value.is_incremental = False
        mock_get_server.return_value.backup_manager.get_keep_target.return_value = (
            "standalone"
        )
        mock_args.status = True
        keep(mock_args)
        mock_get_server.return_value.backup_manager.get_keep_target.assert_called_once_with(
            "test_backup_id"
        )
        out, _err = capsys.readouterr()
        assert "standalone" in out

    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_barman_keep_status_nokeep(
        self,
        mock_get_server,
        mock_parse_backup_id,
        mock_args,
        monkeypatch_config,
        capsys,
    ):
        """Verify `barman keep --status` command prints get_keep_target output"""
        mock_parse_backup_id.return_value.backup_id = "test_backup_id"
        mock_parse_backup_id.return_value.is_incremental = False
        mock_get_server.return_value.backup_manager.get_keep_target.return_value = None
        mock_args.status = True
        keep(mock_args)
        mock_get_server.return_value.backup_manager.get_keep_target.assert_called_once_with(
            "test_backup_id"
        )
        out, _err = capsys.readouterr()
        assert "nokeep" in out

    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_barman_keep_incremental_backup(
        self,
        mock_get_server,
        mock_parse_backup_id,
        mock_args,
        capsys,
    ):
        """Verify barman keep command will not add keep if backup is incremental"""
        mock_args.target = "standalone"
        mock_parse_backup_id.return_value.backup_id = "test_backup_id"
        mock_parse_backup_id.return_value.is_incremental = True
        mock_parse_backup_id.return_value.status = BackupInfo.DONE

        with pytest.raises(SystemExit):
            keep(mock_args)
        _out, err = capsys.readouterr()
        assert (
            "Unable to execute the keep command on backup test_backup_id: is an incremental backup.\n"
            "Only full backups are eligible for the use of the keep command."
        ) in err
        mock_get_server.return_value.backup_manager.keep_backup.assert_not_called()

    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_barman_keep_full_backup(
        self, mock_get_server, mock_parse_backup_id, mock_args
    ):
        """Verify barman keep command will add keep if backup is not incremental"""
        mock_parse_backup_id.return_value.backup_id = "test_backup_id"
        mock_parse_backup_id.return_value.is_incremental = False
        mock_parse_backup_id.return_value.status = BackupInfo.DONE
        mock_args.release = True
        keep(mock_args)
        mock_get_server.return_value.backup_manager.release_keep.assert_called_once_with(
            "test_backup_id"
        )


class TestCliHelp(object):
    """
    Verify the help output of the ArgumentParser constructed by cli.py

    Checks that the cli ArgumentParser correctly expands the subcommand help and
    prints the subcommands and positional args in alphabetical order.

    This is achieved by creating a minimal argument parser and checking the
    print_help() output matches our expected output.
    """

    _expected_help_output = """usage: %s [-h] [-t] {{another-test-command,test-command}} ...

positional arguments:
  {{another-test-command,test-command}}
    another-test-command
                        Another test docstring also readable in expanded help
    test-command        Test docstring which should be readable in expanded
                        help

{options_label}:
  -h, --help            show this help message and exit
  -t, --test-arg        Test command arg

test epilog string
""" % os.path.basename(sys.argv[0])

    @pytest.fixture
    def minimal_parser(self):
        parser = ArgumentParser(
            epilog="test epilog string", formatter_class=OrderedHelpFormatter
        )
        parser.add_argument(
            "-t", "--test-arg", help="Test command arg", action="store_true"
        )
        subparsers = parser.add_subparsers(dest="barman.cli.command")

        @command(
            [
                argument(
                    "--test-subcommand-arg", help="subcommand arg", action="store_true"
                )
            ],
            subparsers,
        )
        def test_command(args=None):
            """Test docstring which should be readable in expanded help"""
            pass

        @command([], subparsers)
        def another_test_command(args=None):
            """Another test docstring also readable in expanded help"""
            pass

        yield parser

    def test_help_output(self, minimal_parser, capsys):
        """Check the help output matches the expected help output"""
        # GIVEN a minimal help parser
        # WHEN the help is printed
        minimal_parser.print_help()

        # THEN nothing is printed to stderr
        out, err = capsys.readouterr()
        assert "" == err

        # AND the expected help output is printed to stdout
        options_label = "options"
        # WITH the options being prefixed by 'optional arguments' for older versions of
        # python
        if sys.version_info < (3, 10):
            options_label = "optional arguments"
        expected_output = self._expected_help_output.format(options_label=options_label)
        assert expected_output == out


class TestCheckWalArchiveCli(object):
    @pytest.fixture
    def mock_args(self):
        args = Mock()
        args.sever_name = "test_server"
        args.timeline = None
        yield args

    @patch("barman.cli.check_archive_usable")
    @patch("barman.cli.get_server")
    def test_barman_check_wal_archive_no_args(
        self, mock_get_server, mock_check_archive_usable, mock_args
    ):
        """Verify barman check-wal-archive command calls xlog.check_archive_usable."""
        mock_get_server.return_value.xlogdb.return_value.__enter__.return_value = [
            "000000010000000000000001        0       0       gzip",
            "000000010000000000000002        0       0       gzip",
        ]
        check_wal_archive(mock_args)
        mock_check_archive_usable.assert_called_once_with(
            ["000000010000000000000001", "000000010000000000000002"],
            timeline=None,
        )

    @patch("barman.cli.check_archive_usable")
    @patch("barman.cli.get_server")
    def test_barman_check_wal_archive_args(
        self, mock_get_server, mock_check_archive_usable, mock_args
    ):
        """Verify args passed to xlog.check_archive_usable."""
        mock_get_server.return_value.xlogdb.return_value.__enter__.return_value = [
            "000000010000000000000001        0       0       gzip",
            "000000010000000000000002        0       0       gzip",
        ]
        mock_args.timeline = 2
        check_wal_archive(mock_args)
        mock_check_archive_usable.assert_called_once_with(
            ["000000010000000000000001", "000000010000000000000002"],
            timeline=2,
        )

    @patch("barman.cli.get_server")
    def test_check_wal_archive_inactive_server(self, mock_get_server, mock_args):
        """
        Verify that check-wal-archive works with an inactive server.

        An inactive server should allow read-only operations like
        check-wal-archive.
        """
        # GIVEN an inactive server
        mock_server = MagicMock()
        mock_server.config.name = "inactive_server"
        mock_server.config.active = False
        mock_server.xlogdb.return_value.__enter__.return_value = []
        mock_get_server.return_value = mock_server

        # WHEN check-wal-archive is called
        check_wal_archive(mock_args)

        # THEN get_server should be called with skip_inactive=False
        mock_get_server.assert_called_once_with(
            mock_args,
            skip_inactive=False,
            inactive_is_error=False,
            skip_disabled=False,
            disabled_is_error=False,
        )

    @patch("barman.cli.check_archive_usable")
    @patch("barman.cli.get_server")
    def test_barman_check_wal_archive_content_error(
        self, mock_get_server, mock_check_archive_usable, mock_args, caplog
    ):
        """Verify barman check-wal-archive command calls xlog.check_archive_usable."""
        mock_get_server.return_value.config.name = "test_server"
        mock_get_server.return_value.xlogdb.return_value.__enter__.return_value = []
        mock_check_archive_usable.side_effect = WalArchiveContentError("oh dear")
        with pytest.raises(SystemExit) as exc:
            check_wal_archive(mock_args)
        assert 1 == exc.value.code
        assert "WAL archive check failed for server test_server: oh dear" in caplog.text


class TestShowServersCli(object):
    """Verify output of show-servers command."""

    test_server_name = "test_server"

    @pytest.fixture
    def mock_args(self):
        args = Mock()
        args.server_name = self.test_server_name
        yield args

    @pytest.fixture
    def mock_config(self):
        mock_config = MagicMock()
        mock_config.name = self.test_server_name
        mock_config.retention_policy = None
        mock_config.last_backup_maximum_age = None
        mock_config.basebackups_directory = "/path/to/basebackups"
        mock_config.wals_directory = "/path/to/wals"
        yield mock_config

    @pytest.mark.parametrize(
        ("active", "disabled", "expected_description"),
        [
            # No description for active servers
            (True, False, ""),
            # Inactive servers are described as inactive
            (False, False, " (inactive)"),
            # Disabled servers are described as disabled
            (True, True, " (WARNING: disabled)"),
        ],
    )
    @patch("barman.server.ProcessManager")
    @patch("barman.cli.get_server_list")
    def test_show_servers_plain(
        self,
        mock_get_server_list,
        _mock_process_manager,
        mock_config,
        mock_args,
        active,
        disabled,
        expected_description,
        monkeypatch,
        capsys,
    ):
        # GIVEN a config with the specified active and disabled booleans
        mock_config.active = active
        mock_config.disabled = disabled
        # AND a server using that config
        server = Server(mock_config)
        mock_server_list = {self.test_server_name: server}
        mock_get_server_list.return_value = mock_server_list

        # WHEN the output format is console
        # monkeypatch(output._writer = output.AVAILABLE_WRITERS["console"]()
        monkeypatch.setattr(
            barman.output, "_writer", output.AVAILABLE_WRITERS["console"]()
        )
        with pytest.raises(SystemExit):
            # AND barman show-servers runs
            show_servers(mock_args)

        # THEN nothing is sent to stderr
        out, err = capsys.readouterr()
        assert "" == err

        # AND the command output includes the description and server name
        assert "%s%s:" % (self.test_server_name, expected_description) in out

    @pytest.mark.parametrize(
        ("active", "disabled", "expected_description"),
        [
            # No description for active servers
            (True, False, None),
            # Inactive servers are described as inactive
            (False, False, "(inactive)"),
            # Disabled servers are described as disabled
            (True, True, "(WARNING: disabled)"),
        ],
    )
    @patch("barman.server.ProcessManager")
    @patch("barman.cli.get_server_list")
    def test_show_servers_json(
        self,
        mock_get_server_list,
        _mock_process_manager,
        mock_config,
        mock_args,
        active,
        disabled,
        expected_description,
        monkeypatch,
        capsys,
    ):
        # GIVEN a config with the specified active and disabled booleans
        mock_config.active = active
        mock_config.disabled = disabled
        # AND a server using that config
        server = Server(mock_config)
        mock_server_list = {self.test_server_name: server}
        mock_get_server_list.return_value = mock_server_list

        # WHEN the output format is json
        # output._writer = output.AVAILABLE_WRITERS["json"]()
        monkeypatch.setattr(
            barman.output, "_writer", output.AVAILABLE_WRITERS["json"]()
        )
        with pytest.raises(SystemExit):
            # AND barman show-servers runs
            show_servers(mock_args)

        # THEN nothing is sent to stderr
        out, err = capsys.readouterr()
        assert "" == err

        # AND the description is available in the description field
        json_output = json.loads(out)
        assert [self.test_server_name] == list(json_output.keys())
        assert json_output[self.test_server_name]["description"] == expected_description


class TestConfigSwitchCli:
    """Test ``barman config-switch`` outcomes."""

    @pytest.fixture
    def mock_args(self):
        return MagicMock(
            server_name="SOME_SERVER", model_name="SOME_MODEL", reset=False
        )

    @patch("barman.cli.output")
    def test_config_switch_invalid_args(self, mock_output, mock_args):
        """Test :func:`config_switch`.

        It should error out if neither ``--reset`` nor ``model_name`` are given.
        """
        mock_args.model_name = None

        config_switch(mock_args)

        mock_output.error.assert_called_once_with(
            "Either a model name or '--reset' flag need to be given"
        )

    @patch("barman.cli.get_server")
    def test_config_switch_no_server(self, mock_get_server, mock_args):
        """Test :func:`config_switch`.

        It should do nothing if :func:`get_server` returns nothing.
        """
        mock_get_server.return_value = None

        config_switch(mock_args)

        mock_get_server.assert_called_once_with(
            mock_args,
            skip_inactive=False,
            skip_disabled=False,
            inactive_is_error=False,
            disabled_is_error=False,
        )

    @patch("barman.cli.get_model")
    @patch("barman.cli.get_server")
    def test_config_switch_model_apply_model_no_model(
        self, mock_get_server, mock_get_model, mock_args
    ):
        """Test :func:`config_switch`.

        It should call :meth:`barman.config.ServerConfig.apply_model` when
        a server and a model are given.
        """
        mock_apply_model = mock_get_server.return_value.config.apply_model
        mock_reset_model = mock_get_server.return_value.config.reset_model
        mock_get_model.return_value = None

        config_switch(mock_args)

        mock_get_server.assert_called_once_with(
            mock_args,
            skip_inactive=False,
            skip_disabled=False,
            inactive_is_error=False,
            disabled_is_error=False,
        )
        mock_apply_model.assert_not_called()
        mock_reset_model.assert_not_called()

    @patch("barman.cli.get_model")
    @patch("barman.cli.get_server")
    def test_config_switch_model_apply_model_ok(
        self, mock_get_server, mock_get_model, mock_args
    ):
        """Test :func:`config_switch`.

        It should call :meth:`barman.config.ServerConfig.apply_model` when
        a server and a model are given.
        """
        mock_apply_model = mock_get_server.return_value.config.apply_model
        mock_reset_model = mock_get_server.return_value.config.reset_model

        config_switch(mock_args)

        mock_get_server.assert_called_once_with(
            mock_args,
            skip_inactive=False,
            skip_disabled=False,
            inactive_is_error=False,
            disabled_is_error=False,
        )
        mock_apply_model.assert_called_once_with(mock_get_model.return_value, True)
        mock_reset_model.assert_not_called()

    @patch("barman.cli.get_server")
    def test_config_switch_model_reset_model(self, mock_get_server, mock_args):
        """Test :func:`config_switch`.

        It should call :meth:`barman.config.ServerConfig.reset_model` when
        a server and ``--reset`` flag are given.
        """
        mock_args.model_name = None
        mock_args.reset = True
        mock_apply_model = mock_get_server.return_value.config.apply_model
        mock_reset_model = mock_get_server.return_value.config.reset_model

        config_switch(mock_args)

        mock_get_server.assert_called_once_with(
            mock_args,
            skip_inactive=False,
            skip_disabled=False,
            inactive_is_error=False,
            disabled_is_error=False,
        )
        mock_apply_model.assert_not_called()
        mock_reset_model.assert_called_once_with()


class TestCloudWalArchiveCli:
    """Test ``barman cloud_wal_archive`` outcomes."""

    @pytest.fixture
    def mock_args(self):
        return MagicMock(
            server_name="SOME_SERVER",
            wal_path="/pg_wal/000000010000000000000001",
            parallel=None,
        )

    @patch("barman.cli.output")
    def test_cloud_wal_archive_wal_path_is_dir(self, mock_output, mock_args):
        """
        Test :func:`cloud_wal_archive`.

        It should error out if the provided WAL path is a directory.
        """
        mock_output.close_and_exit.side_effect = SystemExit(1)

        with patch("os.path.isdir", return_value=True):
            with pytest.raises(SystemExit):
                cloud_wal_archive(mock_args)

        mock_output.error.assert_called_once_with(
            "wal_path cannot be a directory: /pg_wal/000000010000000000000001"
        )
        mock_output.close_and_exit.assert_called_once_with()

    @patch("barman.cli.output")
    def test_cloud_wal_archive_wal_path_does_not_exist(self, mock_output, mock_args):
        """
        Test :func:`cloud_wal_archive`.

        It should error out if the provided WAL path does not exist.
        """
        mock_output.close_and_exit.side_effect = SystemExit(1)

        with (
            patch("os.path.isdir", return_value=False),
            patch("os.path.exists", return_value=False),
        ):
            with pytest.raises(SystemExit):
                cloud_wal_archive(mock_args)

        mock_output.error.assert_called_once_with(
            "WAL file does not exist: /pg_wal/000000010000000000000001"
        )
        mock_output.close_and_exit.assert_called_once_with()

    @patch("barman.cli.output")
    def test_cloud_wal_archive_wal_path_not_valid_wal_file(
        self, mock_output, mock_args
    ):
        """
        Test :func:`cloud_wal_archive`.

        It should error out if the provided WAL path is not a valid WAL file.
        """
        mock_output.close_and_exit.side_effect = SystemExit(1)

        with (
            patch("os.path.isdir", return_value=False),
            patch("os.path.exists", return_value=True),
            patch("barman.cli.is_any_xlog_file", return_value=False),
        ):
            with pytest.raises(SystemExit):
                cloud_wal_archive(mock_args)

        mock_output.error.assert_called_once_with(
            "File is not a valid WAL file: /pg_wal/000000010000000000000001"
        )
        mock_output.close_and_exit.assert_called_once_with()

    @patch("barman.cli.get_server")
    def test_cloud_wal_archive_success(self, mock_get_server, mock_args):
        """
        Test :func:`cloud_wal_archive`.

        It should call cloud_wal_archive on the server with the WAL path and the
        configured parallel value when all validations pass.
        """
        mock_server = mock_get_server.return_value
        mock_server.config.cloud_wal_archive_parallel = 0

        with (
            patch("os.path.isdir", return_value=False),
            patch("os.path.exists", return_value=True),
            patch("barman.cli.is_any_xlog_file", return_value=True),
        ):
            with pytest.raises(SystemExit):
                cloud_wal_archive(mock_args)

        mock_server.cloud_wal_archive.assert_called_once_with(
            "/pg_wal/000000010000000000000001", 0
        )

    @patch("barman.cli.get_server")
    def test_cloud_wal_archive_cli_overrides_config(self, mock_get_server, mock_args):
        """
        Test :func:`cloud_wal_archive`.

        The CLI flag --parallel should override the server config value.
        """
        mock_args.parallel = 4
        mock_server = mock_get_server.return_value
        mock_server.config.cloud_wal_archive_parallel = 0

        with (
            patch("os.path.isdir", return_value=False),
            patch("os.path.exists", return_value=True),
            patch("barman.cli.is_any_xlog_file", return_value=True),
        ):
            with pytest.raises(SystemExit):
                cloud_wal_archive(mock_args)

        # THEN the config value should be overridden by the CLI flag
        assert mock_server.config.cloud_wal_archive_parallel == 4
        mock_server.cloud_wal_archive.assert_called_once_with(
            "/pg_wal/000000010000000000000001", 4
        )


class TestCloudWalRestoreCli:
    """Test ``barman cloud-wal-restore`` outcomes."""

    @pytest.fixture
    def mock_args(self):
        return MagicMock(
            server_name="test-server",
            wal_name="0000000100000000000000A1",
            wal_dest="/var/lib/pgsql/17/data/pg_wal/0000000100000000000000A1",
            parallel=2,
            spool_dir="/path/to/spool",
        )

    @patch("barman.cli.get_server")
    def test_cloud_wal_restore_success(self, mock_get_server, mock_args):
        """
        Test :func:`cloud_wal_restore`.

        It should call cloud_wal_restore on the server with the provided WAL path.
        """
        with pytest.raises(SystemExit):
            cloud_wal_restore(mock_args)

        mock_server = mock_get_server.return_value

        assert mock_server.config.cloud_wal_restore_parallel == 2

        mock_server.cloud_wal_restore.assert_called_once_with(
            "0000000100000000000000A1",
            "/var/lib/pgsql/17/data/pg_wal/0000000100000000000000A1",
            "/path/to/spool",
        )

    @patch("barman.cli.output")
    def test_cloud_wal_restore_wal_path_not_valid_wal_file(
        self, mock_output, mock_args
    ):
        """
        Test :func:`cloud_wal_restore`.

        It should error out if the provided WAL name is not valid.
        """
        mock_output.close_and_exit.side_effect = SystemExit(1)

        with patch("barman.cli.is_any_xlog_file", return_value=False):
            with pytest.raises(SystemExit):
                cloud_wal_restore(mock_args)

        mock_output.error.assert_called_once_with(
            "File is not a valid WAL file: 0000000100000000000000A1"
        )
        mock_output.close_and_exit.assert_called_once_with()


class TestExportBackup(object):
    """Test class for export_backup command."""

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.error")
    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_export_backup_invalid_backup_status(
        self, mock_get_server, mock_parse_backup, mock_output_error, mock_close_and_exit
    ):
        """
        Test that export_backup fails when backup status is not DONE.
        """
        # GIVEN a backup with non-DONE status
        args = Mock()
        args.server_name = "test_server"
        args.backup_id = "20240101T120000"
        args.output_directory = "/tmp/export"

        mock_server = Mock()
        mock_server.config.name = "test_server"
        mock_get_server.return_value = mock_server

        mock_backup_info = Mock()
        mock_backup_info.status = BackupInfo.STARTED
        mock_backup_info.is_incremental = False
        mock_parse_backup.return_value = mock_backup_info

        # Mock close_and_exit to actually exit
        mock_close_and_exit.side_effect = SystemExit(1)

        # WHEN export_backup is called
        with pytest.raises(SystemExit):
            export_backup(args)

        # THEN error should be reported and command should exit
        mock_output_error.assert_called_once_with(
            "Cannot export backup '%s' from server '%s': backup status is '%s', expected 'DONE'",
            args.backup_id,
            mock_server.config.name,
            BackupInfo.STARTED,
        )
        mock_close_and_exit.assert_called_once_with()

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.error")
    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_export_backup_incremental_refused(
        self,
        mock_get_server,
        mock_parse_backup,
        mock_output_error,
        mock_close_and_exit,
    ):
        """
        Test that export_backup refuses block-level incremental backups,
        before any tarball output is produced.
        """
        # GIVEN a backup that is a PostgreSQL block-level incremental backup
        args = Mock()
        args.server_name = "test_server"
        args.backup_id = "20240101T120000"
        args.output_directory = "/tmp/export"

        mock_server = Mock()
        mock_server.config.name = "test_server"
        mock_get_server.return_value = mock_server

        mock_backup_info = Mock()
        mock_backup_info.backup_id = args.backup_id
        mock_backup_info.status = BackupInfo.DONE
        mock_backup_info.is_incremental = True
        mock_parse_backup.return_value = mock_backup_info

        # AND close_and_exit actually exits
        mock_close_and_exit.side_effect = SystemExit(1)

        # WHEN export_backup is called
        with pytest.raises(SystemExit):
            export_backup(args)

        # THEN an error naming the operation and the parent-chain reason
        # is reported and the command exits
        mock_output_error.assert_called_once_with(
            "Cannot export backup %s from server %s: it is an incremental backup.\n"
            "Only full backups are eligible for exporting."
            % (args.backup_id, mock_server.config.name)
        )
        mock_close_and_exit.assert_called_once_with()
        # AND the server-level export is never invoked
        mock_server.export_backup.assert_not_called()

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.error")
    @patch("barman.cli.os.path.exists", return_value=False)
    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_export_backup_output_directory_not_exists(
        self,
        mock_get_server,
        mock_parse_backup,
        mock_exists,
        mock_output_error,
        mock_close_and_exit,
    ):
        """
        Test that export_backup fails when output directory doesn't exist.
        """
        # GIVEN a valid backup but non-existent output directory
        args = Mock()
        args.server_name = "test_server"
        args.backup_id = "20240101T120000"
        args.output_directory = "/nonexistent/path"

        mock_server = Mock()
        mock_server.config.name = "test_server"
        mock_get_server.return_value = mock_server

        mock_backup_info = Mock()
        mock_backup_info.status = BackupInfo.DONE
        mock_backup_info.is_incremental = False
        mock_parse_backup.return_value = mock_backup_info

        # Mock close_and_exit to actually exit
        mock_close_and_exit.side_effect = SystemExit(1)

        # WHEN export_backup is called
        with pytest.raises(SystemExit):
            export_backup(args)

        # THEN error should be reported and command should exit
        mock_output_error.assert_called_once_with(
            "Output directory '%s' does not exist",
            args.output_directory,
        )
        mock_close_and_exit.assert_called_once_with()

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.error")
    @patch("barman.cli.os.path.isdir", return_value=False)
    @patch("barman.cli.os.path.exists", return_value=True)
    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_export_backup_output_directory_not_directory(
        self,
        mock_get_server,
        mock_parse_backup,
        mock_exists,
        mock_isdir,
        mock_output_error,
        mock_close_and_exit,
    ):
        """
        Test that export_backup fails when output directory is not a directory.
        """
        # GIVEN a valid backup but output directory that exists but is not a directory
        args = Mock()
        args.server_name = "test_server"
        args.backup_id = "20240101T120000"
        args.output_directory = "/path/to/file.txt"

        mock_server = Mock()
        mock_server.config.name = "test_server"
        mock_get_server.return_value = mock_server

        mock_backup_info = Mock()
        mock_backup_info.status = BackupInfo.DONE
        mock_backup_info.is_incremental = False
        mock_parse_backup.return_value = mock_backup_info

        # Mock close_and_exit to actually exit
        mock_close_and_exit.side_effect = SystemExit(1)

        # WHEN export_backup is called
        with pytest.raises(SystemExit):
            export_backup(args)

        # THEN error should be reported and command should exit
        mock_output_error.assert_called_once_with(
            "Output directory '%s' is not a directory",
            args.output_directory,
        )
        mock_close_and_exit.assert_called_once_with()

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.error")
    @patch("barman.cli.os.access", return_value=False)
    @patch("barman.cli.os.path.isdir", return_value=True)
    @patch("barman.cli.os.path.exists", return_value=True)
    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_export_backup_output_directory_not_writable(
        self,
        mock_get_server,
        mock_parse_backup,
        mock_exists,
        mock_isdir,
        mock_access,
        mock_output_error,
        mock_close_and_exit,
    ):
        """
        Test that export_backup fails when output directory doesn't have write/execute
        permissions.
        """
        # GIVEN a valid backup but output directory without write/execute permissions
        args = Mock()
        args.server_name = "test_server"
        args.backup_id = "20240101T120000"
        args.output_directory = "/readonly/path"

        mock_server = Mock()
        mock_server.config.name = "test_server"
        mock_get_server.return_value = mock_server

        mock_backup_info = Mock()
        mock_backup_info.status = BackupInfo.DONE
        mock_backup_info.is_incremental = False
        mock_parse_backup.return_value = mock_backup_info

        # Mock close_and_exit to actually exit
        mock_close_and_exit.side_effect = SystemExit(1)

        # WHEN export_backup is called
        with pytest.raises(SystemExit):
            export_backup(args)

        # THEN error should be reported and command should exit
        mock_output_error.assert_called_once_with(
            "Output directory '%s' does not have the required write and execute permissions",
            args.output_directory,
        )
        mock_close_and_exit.assert_called_once_with()

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.os.access", return_value=True)
    @patch("barman.cli.os.path.isdir", return_value=True)
    @patch("barman.cli.os.path.exists", return_value=True)
    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_export_backup_success(
        self,
        mock_get_server,
        mock_parse_backup,
        mock_exists,
        mock_isdir,
        mock_access,
        mock_close_and_exit,
    ):
        """
        Test that export_backup delegates to server.export_backup when all
        validations pass.
        """
        # GIVEN a valid backup with DONE status
        args = Mock()
        args.server_name = "test_server"
        args.backup_id = "20240101T120000"
        args.output_directory = "/tmp/export"
        args.compression = None
        args.compression_level = None

        mock_server = Mock()
        mock_server.config.name = "test_server"
        mock_get_server.return_value = mock_server

        mock_backup_info = Mock()
        mock_backup_info.status = BackupInfo.DONE
        mock_backup_info.is_incremental = False
        mock_parse_backup.return_value = mock_backup_info

        # WHEN export_backup is called
        export_backup(args)

        # THEN server.export_backup is called with the correct arguments
        mock_server.export_backup.assert_called_once_with(
            mock_backup_info,
            args.output_directory,
            compression=None,
            compression_level=None,
        )
        # AND close_and_exit is called
        mock_close_and_exit.assert_called_once_with()

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.os.access", return_value=True)
    @patch("barman.cli.os.path.isdir", return_value=True)
    @patch("barman.cli.os.path.exists", return_value=True)
    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_export_backup_compression_forwarded(
        self,
        mock_get_server,
        mock_parse_backup,
        mock_exists,
        mock_isdir,
        mock_access,
        mock_close_and_exit,
    ):
        """
        Test that --compression and --compression-level are forwarded to
        server.export_backup.
        """
        # GIVEN a valid backup with gzip compression and level 6
        args = Mock()
        args.server_name = "test_server"
        args.backup_id = "20240101T120000"
        args.output_directory = "/tmp/export"
        args.compression = "gzip"
        args.compression_level = 6

        mock_server = Mock()
        mock_server.config.name = "test_server"
        mock_get_server.return_value = mock_server

        mock_backup_info = Mock()
        mock_backup_info.status = BackupInfo.DONE
        mock_parse_backup.return_value = mock_backup_info

        # WHEN export_backup is called
        export_backup(args)

        # THEN server.export_backup is called with the compression arguments
        mock_server.export_backup.assert_called_once_with(
            mock_backup_info,
            args.output_directory,
            compression="gzip",
            compression_level=6,
        )

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.error")
    @patch("barman.cli.os.access", return_value=True)
    @patch("barman.cli.os.path.isdir", return_value=True)
    @patch("barman.cli.os.path.exists", return_value=True)
    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    def test_export_backup_compression_level_without_compression_errors(
        self,
        mock_get_server,
        mock_parse_backup,
        mock_exists,
        mock_isdir,
        mock_access,
        mock_output_error,
        mock_close_and_exit,
    ):
        """
        Test that --compression-level without --compression produces an error.
        """
        # GIVEN a valid backup but compression level set without compression
        args = Mock()
        args.server_name = "test_server"
        args.backup_id = "20240101T120000"
        args.output_directory = "/tmp/export"
        args.compression = None
        args.compression_level = 5

        mock_server = Mock()
        mock_server.config.name = "test_server"
        mock_get_server.return_value = mock_server

        mock_backup_info = Mock()
        mock_backup_info.status = BackupInfo.DONE
        mock_backup_info.is_incremental = False
        mock_parse_backup.return_value = mock_backup_info

        # Mock close_and_exit to actually exit
        mock_close_and_exit.side_effect = SystemExit(1)

        # WHEN export_backup is called
        with pytest.raises(SystemExit):
            export_backup(args)

        # THEN an error is reported
        mock_output_error.assert_called_once_with(
            "--compression-level requires --compression to be set"
        )

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.error")
    @patch("barman.cli.os.access", return_value=True)
    @patch("barman.cli.os.path.isdir", return_value=True)
    @patch("barman.cli.os.path.exists", return_value=True)
    @patch("barman.cli.parse_backup_id")
    @patch("barman.cli.get_server")
    @pytest.mark.parametrize(
        "compression,compression_level,expected_valid_levels",
        [
            # gzip and bzip2 share the same valid range (1-9): reject negatives,
            # zero, and out-of-range values
            ("gzip", -1, "1, 2, 3, 4, 5, 6, 7, 8, 9"),
            ("gzip", 0, "1, 2, 3, 4, 5, 6, 7, 8, 9"),
            ("gzip", 10, "1, 2, 3, 4, 5, 6, 7, 8, 9"),
            ("bzip2", 0, "1, 2, 3, 4, 5, 6, 7, 8, 9"),
            ("bzip2", 10, "1, 2, 3, 4, 5, 6, 7, 8, 9"),
            # xz allows 0 but otherwise has the same range
            ("xz", -1, "0, 1, 2, 3, 4, 5, 6, 7, 8, 9"),
            ("xz", 10, "0, 1, 2, 3, 4, 5, 6, 7, 8, 9"),
        ],
    )
    def test_export_backup_invalid_compression_level_errors(
        self,
        mock_get_server,
        mock_parse_backup,
        mock_exists,
        mock_isdir,
        mock_access,
        mock_output_error,
        mock_close_and_exit,
        compression,
        compression_level,
        expected_valid_levels,
    ):
        """
        Test that a --compression-level outside the valid range for the chosen
        algorithm produces an error.
        """
        # GIVEN a valid backup but an out-of-range compression level for the
        # chosen algorithm
        args = Mock()
        args.server_name = "test_server"
        args.backup_id = "20240101T120000"
        args.output_directory = "/tmp/export"
        args.compression = compression
        args.compression_level = compression_level

        mock_server = Mock()
        mock_server.config.name = "test_server"
        mock_get_server.return_value = mock_server

        mock_backup_info = Mock()
        mock_backup_info.status = BackupInfo.DONE
        mock_backup_info.is_incremental = False
        mock_parse_backup.return_value = mock_backup_info

        # Mock close_and_exit to actually exit
        mock_close_and_exit.side_effect = SystemExit(1)

        # WHEN export_backup is called
        with pytest.raises(SystemExit):
            export_backup(args)

        # THEN an error is reported, naming the invalid level, the algorithm,
        # and the valid range
        mock_output_error.assert_called_once_with(
            "Invalid compression level '%s' for algorithm '%s'. Valid levels are: %s",
            compression_level,
            compression,
            expected_valid_levels,
        )


class TestImportBackup(object):
    """Test class for import_backup command."""

    @pytest.fixture
    def args(self):
        """Build a mock argparse Namespace for import_backup tests."""
        args = Mock()
        args.server_name = "test_server"
        return args

    @pytest.fixture
    def mock_server(self):
        """Build a mock server for import_backup tests."""
        mock_server = Mock()
        mock_server.config.name = "test_server"
        return mock_server

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.error")
    @patch("barman.cli.get_server")
    def test_import_backup_tarball_unexisting(
        self,
        mock_get_server,
        mock_output_error,
        mock_close_and_exit,
        args,
        mock_server,
        tmpdir,
    ):
        """
        Test that import_backup fails when tarball file doesn't exist.
        """
        # GIVEN a valid server and a path to a file that doesn't exist
        mock_get_server.return_value = mock_server
        args.input_tarball = tmpdir.join("nonexistent.tar").strpath
        mock_close_and_exit.side_effect = SystemExit(1)

        # WHEN import_backup is called
        # THEN the command exits with an error about the missing file
        with pytest.raises(SystemExit):
            import_backup(args)

        mock_output_error.assert_called_once_with(
            "Tarball file '%s' does not exist",
            args.input_tarball,
        )
        mock_close_and_exit.assert_called_once_with()

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.error")
    @patch("barman.cli.get_server")
    def test_import_backup_tarball_not_a_file(
        self,
        mock_get_server,
        mock_output_error,
        mock_close_and_exit,
        args,
        mock_server,
        tmpdir,
    ):
        """
        Test that import_backup fails when tarball path is not a file.
        """
        # GIVEN a path that points to a directory instead of a file
        mock_get_server.return_value = mock_server
        args.input_tarball = tmpdir.mkdir("some_directory").strpath
        mock_close_and_exit.side_effect = SystemExit(1)

        # WHEN import_backup is called
        # THEN the command exits with an error about the path not being a file
        with pytest.raises(SystemExit):
            import_backup(args)

        mock_output_error.assert_called_once_with(
            "Tarball path '%s' is not a file",
            args.input_tarball,
        )
        mock_close_and_exit.assert_called_once_with()

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.error")
    @patch("barman.cli.os.access", return_value=False)
    @patch("barman.cli.get_server")
    def test_import_backup_tarball_not_readable(
        self,
        mock_get_server,
        mock_access,
        mock_output_error,
        mock_close_and_exit,
        args,
        mock_server,
        tmpdir,
    ):
        """
        Test that import_backup fails when tarball file is not readable.
        """
        # GIVEN a real file that is reported as not readable by os.access
        mock_get_server.return_value = mock_server
        tar_path = tmpdir.join("unreadable.tar")
        tar_path.write_binary(b"")
        args.input_tarball = tar_path.strpath
        mock_close_and_exit.side_effect = SystemExit(1)

        # WHEN import_backup is called
        # THEN the command exits with an error about readability
        with pytest.raises(SystemExit):
            import_backup(args)

        mock_output_error.assert_called_once_with(
            "Tarball file '%s' is not readable",
            args.input_tarball,
        )
        mock_close_and_exit.assert_called_once_with()

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.error")
    @patch("barman.cli.get_server")
    def test_import_backup_invalid_tarfile(
        self,
        mock_get_server,
        mock_output_error,
        mock_close_and_exit,
        args,
        mock_server,
        tmpdir,
    ):
        """
        Test that import_backup fails when file is not a valid tar file.
        """
        # GIVEN a real file that is not a valid tarball
        mock_get_server.return_value = mock_server
        tar_path = tmpdir.join("invalid.txt")
        tar_path.write("not a tar file")
        args.input_tarball = tar_path.strpath
        mock_close_and_exit.side_effect = SystemExit(1)

        # WHEN import_backup is called
        # THEN the command exits with an error about the tar file being invalid
        with pytest.raises(SystemExit):
            import_backup(args)

        mock_output_error.assert_called_once_with(
            "File '%s' is not a valid tar file",
            args.input_tarball,
        )
        mock_close_and_exit.assert_called_once_with()

    @pytest.mark.parametrize(
        "filename, mode",
        [
            ("backup.tar", "w"),
            ("backup.tar.gz", "w:gz"),
            ("backup.tar.bz2", "w:bz2"),
            ("backup.tar.xz", "w:xz"),
        ],
    )
    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.info")
    @patch("barman.cli.get_server")
    def test_import_backup_success(
        self,
        mock_get_server,
        mock_output_info,
        mock_close_and_exit,
        filename,
        mode,
        args,
        mock_server,
        tmpdir,
    ):
        """
        Test that import_backup logs info message and exits when all
        validations pass, for each supported tarball format (including the
        compressed variants produced by ``export-backup``).
        """
        # GIVEN a valid (empty) tarball file using the given compression
        mock_get_server.return_value = mock_server
        tar_path = tmpdir.join(filename).strpath
        with tarfile.open(tar_path, mode):
            pass
        args.input_tarball = tar_path

        # WHEN import_backup is called
        import_backup(args)

        # THEN an info message is logged with tarball path and server name
        mock_output_info.assert_called_once_with(
            "Importing backup from '%s' to server '%s'",
            args.input_tarball,
            mock_server.config.name,
        )
        # AND close_and_exit is called
        mock_close_and_exit.assert_called_once_with()


class TestCheckArchivedWalRangeCli(object):
    """Tests for the check-archived-wal-range CLI command."""

    _BEGIN_WAL = "000000010000000100000001"
    _END_WAL = "000000010000000100000003"

    @pytest.fixture
    def mock_args(self):
        args = Mock()
        args.server_name = "main"
        args.begin_wal = self._BEGIN_WAL
        args.end_wal = self._END_WAL
        return args

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.result")
    @patch("barman.cli.output.init")
    @patch("barman.cli.get_server")
    def test_complete_sequence_succeeds(
        self,
        mock_get_server,
        mock_output_init,
        mock_output_result,
        mock_close_and_exit,
        mock_args,
    ):
        """
        When all WAL segments are present, output.result is called with an
        empty missing list and the command does not call output.error.
        """
        # GIVEN a server with a complete WAL archive
        mock_server = build_mocked_server(name="main")
        mock_server.check_archived_wal_range.return_value = []
        mock_get_server.return_value = mock_server

        # WHEN check_archived_wal_range is invoked
        check_archived_wal_range(mock_args)

        # THEN output.init is called with the correct arguments
        mock_output_init.assert_called_once_with(
            "check_archived_wal_range",
            mock_server.config.name,
            self._BEGIN_WAL,
            self._END_WAL,
        )
        # AND output.result is called with an empty list
        mock_output_result.assert_called_once_with(
            "check_archived_wal_range", mock_server.config.name, []
        )
        # AND close_and_exit is called once
        mock_close_and_exit.assert_called_once_with()

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.error")
    @patch("barman.cli.output.result")
    @patch("barman.cli.output.init")
    @patch("barman.cli.get_server")
    def test_missing_wals_triggers_error(
        self,
        mock_get_server,
        mock_output_init,
        mock_output_result,
        mock_output_error,
        mock_close_and_exit,
        mock_args,
    ):
        """
        When WAL segments are missing, output.error is called and the command
        passes the missing list to output.result.
        """
        # GIVEN a server whose archive is missing the middle segment
        missing = ["000000010000000100000002"]
        mock_server = build_mocked_server(name="main")
        mock_server.check_archived_wal_range.return_value = missing
        mock_get_server.return_value = mock_server

        # WHEN check_archived_wal_range is invoked
        check_archived_wal_range(mock_args)

        # THEN output.result is called with the list of missing WALs
        mock_output_result.assert_called_once_with(
            "check_archived_wal_range", mock_server.config.name, missing
        )
        # AND output.error is called with the missing-segments message
        mock_output_error.assert_called_once_with(
            "WAL sequence check failed for server '%s': "
            "%d missing segment(s) in range %s..%s",
            mock_server.config.name,
            len(missing),
            self._BEGIN_WAL,
            self._END_WAL,
        )
        # AND close_and_exit is called once
        mock_close_and_exit.assert_called_once_with()

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.error")
    @patch("barman.cli.output.init")
    @patch("barman.cli.get_server")
    def test_invalid_begin_wal_name_triggers_error(
        self,
        mock_get_server,
        mock_output_init,
        mock_output_error,
        mock_close_and_exit,
        mock_args,
    ):
        """
        When begin_wal is not a valid WAL segment name, output.error is called
        and the command exits immediately.
        """
        # GIVEN an invalid begin_wal value
        mock_args.begin_wal = "not-a-wal-name"
        mock_get_server.return_value = build_mocked_server(name="main")

        # WHEN check_archived_wal_range is invoked
        check_archived_wal_range(mock_args)

        # THEN output.error is called with the expected message
        mock_output_error.assert_called_once_with(
            "Invalid WAL segment name: %s", mock_args.begin_wal
        )
        # AND close_and_exit is called
        mock_close_and_exit.assert_called_once_with()

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.error")
    @patch("barman.cli.output.init")
    @patch("barman.cli.get_server")
    def test_invalid_end_wal_name_triggers_error(
        self,
        mock_get_server,
        mock_output_init,
        mock_output_error,
        mock_close_and_exit,
        mock_args,
    ):
        """
        When end_wal is not a valid WAL segment name, output.error is called
        and the command exits immediately.
        """
        # GIVEN an invalid end_wal value
        mock_args.end_wal = "not-a-wal-name"
        mock_get_server.return_value = build_mocked_server(name="main")

        # WHEN check_archived_wal_range is invoked
        check_archived_wal_range(mock_args)

        # THEN output.error is called with the expected message
        mock_output_error.assert_called_once_with(
            "Invalid WAL segment name: %s", mock_args.end_wal
        )
        # AND close_and_exit is called
        mock_close_and_exit.assert_called_once_with()

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.error")
    @patch("barman.cli.output.init")
    @patch("barman.cli.get_server")
    def test_begin_wal_after_end_wal_triggers_error(
        self,
        mock_get_server,
        mock_output_init,
        mock_output_error,
        mock_close_and_exit,
        mock_args,
    ):
        """
        When begin_wal is lexicographically greater than end_wal (arguments
        are swapped), output.error is called and the command exits immediately
        without checking the archive.
        """
        # GIVEN begin_wal and end_wal are swapped
        mock_args.begin_wal = self._END_WAL
        mock_args.end_wal = self._BEGIN_WAL
        mock_get_server.return_value = build_mocked_server(name="main")

        # WHEN check_archived_wal_range is invoked
        check_archived_wal_range(mock_args)

        # THEN output.error is called with the expected message
        mock_output_error.assert_called_once_with(
            "begin_wal (%s) must not be greater than end_wal (%s)",
            self._END_WAL,
            self._BEGIN_WAL,
        )
        # AND close_and_exit is called once
        mock_close_and_exit.assert_called_once_with()
        # AND output.init is never reached
        mock_output_init.assert_not_called()

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.error")
    @patch("barman.cli.output.init")
    @patch("barman.cli.get_server")
    def test_different_timelines_triggers_error(
        self,
        mock_get_server,
        mock_output_init,
        mock_output_error,
        mock_close_and_exit,
        mock_args,
    ):
        """
        When begin_wal and end_wal are on different timelines, output.error is
        called and the command exits before reaching output.init or server logic.
        """
        # GIVEN begin_wal and end_wal are on different timelines
        mock_args.begin_wal = "000000020000000100000001"
        mock_args.end_wal = "000000010000000100000003"
        mock_get_server.return_value = build_mocked_server(name="main")

        # WHEN check_archived_wal_range is invoked
        check_archived_wal_range(mock_args)

        # THEN output.error is called with the expected message
        mock_output_error.assert_called_once_with(
            "begin_wal (%s) and end_wal (%s) must be on the same timeline",
            mock_args.begin_wal,
            mock_args.end_wal,
        )
        # AND close_and_exit is called once
        mock_close_and_exit.assert_called_once_with()
        # AND output.init is never reached
        mock_output_init.assert_not_called()

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.error")
    @patch("barman.cli.output.init")
    @patch("barman.cli.get_server")
    def test_no_backup_raises_wal_range_check_error(
        self,
        mock_get_server,
        mock_output_init,
        mock_output_error,
        mock_close_and_exit,
        mock_args,
    ):
        """
        When the server raises WalRangeCheckError (e.g. no backup in catalog),
        output.error is called with the exception message and the command exits.
        """
        # GIVEN a server whose check_archived_wal_range raises WalRangeCheckError
        mock_server = build_mocked_server(name="main")
        mock_server.check_archived_wal_range.side_effect = WalRangeCheckError(
            "No backup found for server 'main': cannot determine WAL segment size"
        )
        mock_server.use_wal_cloud_storage = False
        mock_get_server.return_value = mock_server

        # WHEN check_archived_wal_range is invoked
        check_archived_wal_range(mock_args)

        # THEN output.error is called with the exception message
        mock_output_error.assert_called_once_with(
            "No backup found for server 'main': cannot determine WAL segment size"
        )
        # AND close_and_exit is called
        mock_close_and_exit.assert_called_once_with()

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.output.result")
    @patch("barman.cli.output.init")
    @patch("barman.cli.get_server")
    def test_get_server_allows_inactive_and_disabled(
        self,
        mock_get_server,
        mock_output_init,
        mock_output_result,
        mock_close_and_exit,
        mock_args,
    ):
        """
        Verify that check_archived_wal_range calls get_server with flags that
        allow both inactive and disabled servers, since the command is read-only
        and does not require an active PostgreSQL connection.
        """
        # GIVEN a (possibly inactive or disabled) server
        mock_server = build_mocked_server(name="main")
        mock_server.check_archived_wal_range.return_value = []
        mock_get_server.return_value = mock_server

        # WHEN check_archived_wal_range is invoked
        check_archived_wal_range(mock_args)

        # THEN get_server was called with the correct flags
        mock_get_server.assert_called_once_with(
            mock_args,
            skip_inactive=False,
            inactive_is_error=False,
            skip_disabled=False,
            disabled_is_error=False,
        )

    @patch("barman.cli.output.close_and_exit")
    @patch("barman.cli.get_server")
    def test_import_backup_inactive_server(
        self, mock_get_server, mock_close_and_exit, mock_args
    ):
        """
        Verify that import-backup is rejected on an inactive server.

        An inactive server should NOT allow write operations that ingest new
        data into the catalog, such as import-backup.
        """
        # GIVEN an inactive server
        # When get_server is called with default parameters (skip_inactive=True),
        # it will exit if the server is inactive
        mock_get_server.side_effect = SystemExit(1)

        # WHEN import_backup is called with an inactive server
        # THEN get_server is called with default parameters (skip_inactive=True)
        # and raises SystemExit, preventing import-backup from proceeding
        with pytest.raises(SystemExit) as exc:
            import_backup(mock_args)
        assert exc.value.code == 1

        # AND get_server was called treating inactive servers as an error
        mock_get_server.assert_called_once_with(mock_args, inactive_is_error=True)
