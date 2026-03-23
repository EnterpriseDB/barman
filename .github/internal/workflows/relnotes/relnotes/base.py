# -*- coding: utf-8 -*-
#
# barman - Backup and Recovery Manager for PostgreSQL
#
# © Copyright EnterpriseDB UK Limited 2011-2025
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

import itertools
import os
from datetime import date, datetime, timezone
from enum import Enum
from shutil import copyfile
from tempfile import NamedTemporaryFile
from textwrap import indent
from typing import IO, Any, Callable, Dict, Iterator, List, Optional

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

    def to_deb(self) -> str:
        """Generate string corresponding to *self*.

        Creates an item for the deb changelog.

        :returns: string representation of *self*
        """
        return "{0}{1}{2}\n".format(
            # 0
            indent(f"* {self.summary}\n\n", "  "),
            # 1
            indent(f"{self.description}\n\n", "    ") if self.description else "",
            # 2
            indent(f"References: {', '.join(self.tickets)}.\n", "    "),
        )

    def to_rpm(self) -> str:
        """Generate string corresponding to *self*.

        Creates an item for the changelog of rpm spec templates.

        :returns: string representation of *self*
        """
        description = "\n".join(
            [line for line in self.description.splitlines() if line.strip()]
        )

        return "{0}{1}{2}\n".format(
            # 0
            f"- {self.summary}\n",
            # 1
            indent(f"{description}\n", "  ") if description else "",
            # 2
            indent(f"References: {', '.join(self.tickets)}.", "  "),
        )


class _IndentedDumper(yaml.Dumper):
    """Custom YAML dumper that forces indentation of list items.

    By default, PyYAML writes list items at the same indentation level as
    their parent key (indentless mode), which causes CI YAML linters to
    fail. This dumper overrides ``increase_indent`` to always use indented
    mode, ensuring list items are indented relative to their parent key.

    Example of default PyYAML output (fails linting)::

        relnotes:
        - summary: foo
          jira_tickets:
          - BAR-123

    Expected output with this dumper (passes linting)::

        relnotes:
          - summary: foo
            jira_tickets:
              - BAR-123
    """

    def increase_indent(self, flow=False, indentless=False):
        return super().increase_indent(flow=flow, indentless=False)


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
            :meth:`_get_relnotes_specs` and :meth:`gather_relnotes`.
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

    def gather_relnotes(self) -> Dict[RelNoteType, List[RelNote]]:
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
        """Update the release notes file based on a single YAML file.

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
            for relnotes in self.gather_relnotes().values():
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
        print(f"{file} file updated successfully!")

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

        _IndentedDumper.add_representer(str, str_representer)

        data = dict()
        data["version"] = self.version
        data["date"] = self.date
        data["relnotes"] = []
        for relnotes in self.gather_relnotes().values():
            for relnote in relnotes:
                rl = relnote.to_dict()
                data["relnotes"].append(rl)
        if not data["relnotes"]:
            self._error("Relnotes list is empty. Merge failed!")
        with open(release_file, "w", encoding="utf-8") as file:
            yaml.dump(
                data,
                file,
                Dumper=_IndentedDumper,
                allow_unicode=True,
                encoding="utf-8",
                sort_keys=False,
                indent=2,
            )
        print("YAML file created successfully!")


class ChangelogHandler:
    """Handle package changelogs for a new version of a software.

    Reading and parsing release notes specs in YAML format,
    and use that to update the changelogs file maintained by the project.

    In order to use this class:

        * Create an object of this class;
        * Call its :meth:`update_changelogs`.

    :ivar directory: path to a directory containing YAML files with relnote
        specs.
    :ivar output_files: Output files where release notes information will be written to.
    :ivar version: the version that is being released.
    :ivar date: the release date.
    :ivar user: the user signing the changes and release.
    :ivar date: the email signing the changes and release.
    :param error: an error callback to be used when exceptions are faced
        on internal methods execution. It receives a single argument which
        is the error message, and should return ``None``. See
        :meth:`_get_relnotes_specs` and :meth:`gather_relnotes`.
    """

    def __init__(
        self,
        directory: str,
        output_files: str,
        version: str,
        date: date,
        user: str,
        email: str,
        error: Callable[[str], None],
        *args,
        **kwargs,
    ) -> None:
        super().__init__(*args, **kwargs)
        self.directory = directory
        self.version = version
        self.date = date
        self.output_files = output_files
        self.user = user
        self.email = email
        self._error = error
        self._release_notes = None

    @property
    def release_notes(self) -> List[RelNote]:
        """
        Release notes property that creates a list with all release notes values.
        """
        if self._release_notes is None:

            self._release_notes = (
                RelNotesHandler(
                    directory=self.directory,
                    version=self.version,
                    date=self.date,
                    error=self._error,
                )
                .gather_relnotes()
                .values()
            )

        return list(itertools.chain(*self._release_notes))

    def _write_deb_changelog(self, file: str, temp_file: IO[str]) -> None:
        """
        Update the debian changelog notes based on a single YAML release note file.

        :param file: file path to be read and used as the input for modification.
        :param temp_file: file path of a temporary file that will be written into.
        """
        # Define header, datetime and footer for deb changelog structure.
        header = f"barman ({self.version}-1) unstable; urgency=low\n\n"

        # Because we do not know the time of the release (this is a pre-release step),
        # We use the time.now() and combine with the date of the release.
        # This will make the time in the changelog random between versions.
        time_obj = datetime.now().time()
        _datetime = datetime.combine(self.date, time_obj).replace(tzinfo=timezone.utc)

        _date = _datetime.strftime("%a, %d %b %Y %H:%M:%S")
        footer = indent(f"-- {self.user} <{self.email}> {_date} +0000\n\n", " ")

        # Start writing the header into the temp file - `deb` changelogs for new release
        # versions start right at the beginnig of the file.
        temp_file.writelines([header])

        for relnote in self.release_notes:
            # Write each relnote into temp_file respecting the `deb` changelog
            # structure.
            temp_file.writelines([relnote.to_deb()])

        # Write the footer at the end of this release version block.
        temp_file.writelines([footer])

        # Open existing changelog file and write its content after the new version.
        with open(file, "r", encoding="UTF-8") as f:
            # Write all the remaining lines that already existed
            for line in f:
                temp_file.writelines([line])

    def _write_rpm_changelog(self, file: str, temp_file: IO[str]) -> None:
        """
        Update the rpm changelog notes based on a single YAML release note file.

        :param file: file path to be read and used as the input for modification.
        :param temp_file: file path of a temporary file that will be written into.
        """

        # Define header, date and footer for `rpm` specs structure.
        _date = self.date.strftime("%a %b %d %Y")
        header = f"* {_date} - {self.user} <{self.email}> {self.version}-1\n"
        footer = "\n"

        # Start by opening the existing spec file and write all the content up until
        # the next line that starts with `%changelog`.
        # End iteration on the existing file and save the backup_line where it stopped.
        with open(file, "r", encoding="UTF-8") as f:
            backup_line = None

            for line in f:
                temp_file.writelines([line])

                if line.startswith(r"%changelog"):
                    backup_line = next(f)
                    break

            # Write the header just after the line that starts with `%changelog`.
            temp_file.writelines([header])
            for relnote in self.release_notes:
                # Write each relnote into temp_file respecting the `rpm` changelog
                # structure.
                temp_file.writelines([relnote.to_rpm()])

            # Write the footer at the end of this release version block.
            temp_file.writelines([footer])

            if backup_line:
                # Write the first version line that had been found before.
                temp_file.writelines(
                    [
                        backup_line,
                    ]
                )
                # Write all the remaining lines that already existed
                for line in f:
                    temp_file.writelines([line])

    def update_changelogs(self):
        """
        Update the debian and rpm changelogs.
        """
        output_files = self.output_files
        for file in output_files:
            temp_file = NamedTemporaryFile("w", encoding="UTF-8")
            tf = temp_file.file

            if "deb" in file.split(os.path.sep):
                self._write_deb_changelog(file, tf)
            elif "rpm" in file.split(os.path.sep):
                self._write_rpm_changelog(file, tf)
            else:
                raise ValueError("'deb' nor 'rpm' found in file path.")

            # Copy the new file content from temporary file to the actual changelog
            # file. ``flush`` takes care of making the content available for copying,
            # and ``close`` to get rid of the temporary file.
            tf.flush()
            copyfile(temp_file.name, file)
            tf.close()
            print(f"{file} file updated successfully!")
