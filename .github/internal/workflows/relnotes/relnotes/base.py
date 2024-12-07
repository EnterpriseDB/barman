# -*- coding: utf-8 -*-
#
# barman - Backup and Recovery Manager for PostgreSQL
#
# © Copyright EnterpriseDB UK Limited 2011-2023
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.

"""Define base classes for dealing with release notes."""

import os
from datetime import date
from enum import Enum
from shutil import copyfile
from tempfile import NamedTemporaryFile
from textwrap import indent
from typing import Any, Callable, Dict, Iterator, List, Optional

import yaml

from .exceptions import RelNoteInvalidType, RelNoteNoTicket


class RelNoteType(Enum):
    """Represent available types for a :class:`RelNote`.

    Can be one among:

        * ``NOTABLE_CHANGE``: a bigger impact change;
        * ``MINOR_CHANGE``: some punctual change;
        * ``BUGFIX``: bugfix patch;
        * ``BREAKING_CHANGE``: a change which breaks backward compatibility.
    """

    NOTABLE_CHANGE = 1
    MINOR_CHANGE = 2
    BUGFIX = 3
    BREAKING_CHANGE = 4

    def to_markdown(self) -> str:
        """Generate markdown string corresponding to *self*.

        Create a level 3 header with type name in plural.

        :returns: markdown string representation of *self*.
        """
        plural = f"{self.name}{'' if self.name.endswith('E') else 'e'}s"
        return f"### {plural.replace('_', ' ').capitalize()}\n"


class RelNote:
    """Represent a release note parsed from a YAML file.

    :ivar summary: brief summary of the release note.
    :ivar description: broader description of the release note.
    :ivar type: type of the release note -- an instance of :class:`RelNoteType`.
    :ivar jira_tickets: a list of Jira tickets that are related with this release note.
    :ivar support_tickets: a list of Support tickets that are related with this release
        note.
    """

    def __init__(
        self,
        *,
        summary: str,
        description: str = "",
        type: str,
        jira_tickets: List[str] = [],
        support_tickets: List[str] = [],
    ) -> None:
        """Instantiate a new :class:`RelNote` object with the given params.

        .. note::
            At least one item should exist from the union of *jira_tickets* and
            *support_tickets*.

        :param summary: brief summary of the release note.
        :param description: broader description of the release note, if any.
        :param type: type of the release note. Can be one among:

            * ``notable_change``: a bigger impact change;
            * ``minor_change``: some punctual change;
            * ``bugfix``: bugfix patch;
            * ``breaking_change``: a change which breaks backward
                compatibility.

        :param jira_tickets: a list of 0 or more Jira tickets related to this
            release note.
        :param support_tickets: a list of 0 or more Support tickets related to
            this release note.

        :raises:
            :exc:`RelNoteInvalidType`: if *type* is invalid.
            :exc:`RelNoteNoTicket`: if concatenation of *jira_tickets* and
                *support_tickets* is an empty list.
        """
        self.summary = summary.strip()
        self.description = description.strip()
        self.jira_tickets = jira_tickets
        self.support_tickets = support_tickets
        try:
            self.type = RelNoteType.__members__[type.strip().upper()]
        except KeyError:
            raise RelNoteInvalidType(
                f"Type `{type}` is invalid. Use one among"
                " `notable_change`, `minor_change`, "
                "`bugfix` or `breaking_change`."
            )
        if len(self.tickets) == 0:
            raise RelNoteNoTicket(
                "Concatenation of Jira tickets and Support "
                "tickets resulted into an empty list. At "
                "least one ticket is required."
            )

    @property
    def tickets(self) -> List[str]:
        """
        A list of Support and/or Jira tickets that are related with this release note.
        """
        return self.jira_tickets + self.support_tickets

    def to_markdown(self, with_header: bool = False) -> str:
        """Generate markdown string corresponding to *self*.

        Creates an item for the release note.

        :param with_header: if we should also include the ``type`` header. Only
            call this with ``True`` if this release note is the first one in
            the list for a given ``type``.

        :returns: markdown string representation of *self*, optionally
            *with_header*.
        """
        return "{0}{1}{2}{3}\n".format(
            # 0
            f"{self.type.to_markdown()}\n" if with_header else "",
            # 1
            f"- {self.summary}",
            # 2
            f"\n\n{indent(self.description, '  ')}" if self.description else "",
            # 3
            f"\n\n  References: {', '.join(self.tickets)}.\n",
        )

    def to_dict(self) -> Dict:
        """Generate a :class:`dict` from the class attributes.

        :returns: a dictionary representing the spec of this instance. Can be used
            to recreate the instance, for example.
        """
        data = dict()
        for k, v in self.__dict__.items():
            if k == "type":
                v = v.name.lower()
            data[k] = v
        return data


class RelNotesHandler:
    """Handle release notes for a new version of a software.

    Provide means of reading and parsing release notes specs in YAML format,
    and use that to update the release notes file maintained by the project.

    In order to use this class:

        * Create an object of this class;
        * Call its :meth:`merge_release_notes`.
        * Call its :meth:`update_release_notes`.

    :ivar directory: path to a directory containing YAML files with relnote
        specs.
    :ivar file: path to release notes markdown file that is going be managed.
        Its encoding should be ``UTF-8``.
    :ivar version: the version that is being released.
    :ivar date: the release date.
    """

    def __init__(
        self,
        directory: str,
        error: Callable[[str], None],
        file: str = None,
        version: str = None,
        date: date = None,
    ) -> None:
        """Create a new instance of :class:`RelNotesHandler`.

        :param directory: path to a directory containing YAML files with
            release notes specs.
        :param error: an error callback to be used when exceptions are faced
            on internal methods execution. It receives a single argument which
            is the error message, and should return ``None``. See
            :meth:`_get_relnotes_specs` and :meth:`_gather_relnotes`.
        :param file: path to release notes markdown file that is going be
            managed. Its encoding should be ``UTF-8``.
        :param version: the version that is being released.
        :param date: the release date.
        """
        self.directory = directory
        self.file = file
        self.version = version
        self.date = date
        self._error = error

    @property
    def release_file_path(self) -> str:
        """
        Get path to the release YAML file, which contains all info about the release.
        """
        return os.path.join(self.directory, f"release-{self.version}.yml")

    def _get_relnotes_specs(self) -> Iterator[Dict[str, Any]]:
        """Read all YAML files that are found and return the relnotes.

        .. note::
            Each YAML file is expected to contain a list of one or more release
            note specs.

        .. note::
            Execute the error callback if any issue is faced when reading the
            source directory or when parsing YAML files, and stop looping over
            files.

        :yields: relnote specs found in each file.
        """
        directory = self.directory
        try:
            for file in os.listdir(directory):
                if not file.lower().endswith((".yml", ".yaml")):
                    continue
                file_path = os.path.join(directory, file)
                with open(file_path, "r") as yml:
                    # This loop is able to deal with 2 different YAML specs:
                    # * The usual YAML files that represent one or more
                    #   release notes. These we can parse directly.
                    # * The new YAML file that represents a new software
                    #   release, including all of the release notes. This spec
                    #   contains the version, the date, and all release notes.
                    #   When parsing this spec, we need to remove the first
                    #   3 lines, so we are able to parse the relnotes specs,
                    #   for example, take this out:
                    #
                    #   version: 3.12.1
                    #   date: 2024-12-09
                    #   relnotes:
                    if file.startswith("release"):
                        lines = yml.readlines()[3:]
                        yml = "".join(lines)
                    for spec in yaml.safe_load(yml):
                        yield spec
        except FileNotFoundError:
            self._error(f"Source directory does not exist: `{directory}`.")
        except NotADirectoryError:
            self._error(
                "Source directory is not a directory, but a file: " f"`{directory}`."
            )
        except Exception as exc:
            self._error(
                "An unknown exception occurred while reading the "
                f"source directory: {str(exc)}."
            )

    def _gather_relnotes(self) -> Dict[RelNoteType, List[RelNote]]:
        """Gather all release notes found in YAML files.

        .. note::
            Execute the error callback if any issue is faced when parsing specs
            from YAML files.

        :returns: a dictionary. The keys are the release note types, and the
            values are list of release notes of the given type.
        """
        relnote_mapping = {type_: [] for type_ in RelNoteType.__members__.values()}

        # parse and group the relnotes by type
        for relnote_spec in self._get_relnotes_specs():
            relnote: Optional[RelNote] = None
            try:
                relnote = RelNote(**relnote_spec)
            except (RelNoteInvalidType, RelNoteNoTicket) as exc:
                self._error(
                    f"Faced an issue while parsing `{relnote_spec}`: " f"{str(exc)}."
                )
            if relnote:
                relnote_mapping[relnote.type].append(relnote)

        return relnote_mapping

    def update_release_notes(self) -> None:
        """Update the release notes file based on found YAML files.

        .. note::
            Exceptions faced when processing might cause this method to quit
            the script execution with a error message.
        """
        file = self.file
        version = self.version
        date = self.date

        temp_file = NamedTemporaryFile("w", encoding="UTF-8")
        tf = temp_file.file

        with open(file, "r", encoding="UTF-8") as f:
            # Write all existing lines up to the first release notes line --
            # release notes of a version are expected to be inside level 2
            # headers in the release notes file
            backup_line = None

            for line in f:
                if line.startswith("##"):
                    backup_line = line
                    break

                tf.writelines([line])

            # Write the new version and date
            tf.writelines([f"## {version} ({date.strftime('%Y-%m-%d')})\n\n"])

            # Write relnotes of the new version classified by type, with a
            # header at the beginning of each type
            for relnotes in self._gather_relnotes().values():
                for i, relnote in enumerate(relnotes):
                    tf.writelines([relnote.to_markdown(i == 0)])

            if backup_line:
                # Write the first version line that had been found before
                tf.writelines(
                    [
                        backup_line,
                    ]
                )

                # Write all the remaining lines that already existed
                for line in f:
                    tf.writelines([line])

        # Copy the new file content from temporary file to the actual release
        # notes file. ``flush`` takes care of making the content available for
        # copying, and ``close`` to get rid of the temporary file.
        tf.flush()
        copyfile(temp_file.name, file)
        tf.close()

    def merge_release_notes(self):
        """
        Merge all YAML files of release notes into a single release spec YAML file.

        Each source YAML file follows this template:

        ```yaml
        - summary: Some short description to be used as the first line
          description: |
            A longer description which will explain in details what the change is and
            why it has been introduced
          # Possible types: notable_change, minor_change, bugfix or breaking_change
          type: notable_change
          # At least one between jira_tickets or support_tickets must be defined. You
          # can define both if you want
          # You must have at least one list item in each *_tickets section that is
          # defined
          jira_tickets:
            - BAR-123
            - BAR-456
            - BAR-789
          support_tickets:
            - RT12345
            - RT67890
        ```

        They are merged into a YAML file that has the following spec:

        ```yaml
        version: x.y.z
        date: yyyy-mm-dd
        relnotes:
          - LIST_OF_RELNOTES_SPECS
        ```

        .. note::
            Exceptions faced when processing might cause this method to quit
            the script execution with a error message.
        """
        release_file = self.release_file_path

        # This function ensures that multi-line strings are serialized with the '|'
        # style in YAML, which keeps their formatting (including newlines) intact when
        # loaded back. It does so by checking if the string contains multiple lines, and
        # if so, it uses the block style for string representation. Single-line strings
        # are represented normally. Additionally, the function disables aliases to
        # prevent YAML's default behavior of reusing string values.
        def str_representer(dumper, data):
            dumper.ignore_aliases = lambda _: True
            if len(data.splitlines()) > 1:  # check for multiline string
                return dumper.represent_scalar("tag:yaml.org,2002:str", data, style="|")
            return dumper.represent_scalar("tag:yaml.org,2002:str", data)

        yaml.add_representer(str, str_representer)

        data = dict()
        data["version"] = self.version
        data["date"] = self.date
        data["relnotes"] = []
        for relnotes in self._gather_relnotes().values():
            for relnote in relnotes:
                rl = relnote.to_dict()
                data["relnotes"].append(rl)
        if not data["relnotes"]:
            self._error("Relnotes list is empty. Merge failed!")
        with open(release_file, "w", encoding="utf-8") as file:
            yaml.dump(
                data,
                file,
                allow_unicode=True,
                encoding="utf-8",
                sort_keys=False,
            )
        print("YAML file created successfully!")
