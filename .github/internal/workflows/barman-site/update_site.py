# -*- coding: utf-8 -*-
#
# barman - Backup and Recovery Manager for PostgreSQL
#
# © Copyright EnterpriseDB UK Limited 2011-2024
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

import os
from argparse import ArgumentParser, Namespace
from datetime import date, datetime

from jinja2 import Template


def parse_args() -> Namespace:
    """Parse command-line options."""
    parser = ArgumentParser(description="Generates the Barman site index page.")
    parser.add_argument(
        "-r",
        "--release-version",
        type=str,
        required=True,
        help="Release version",
    )
    parser.add_argument(
        "-d",
        "--release-date",
        type=str,
        required=False,
        help="Release date in the format YYYY-MM-DD, if not specified the current date is used",
    )
    parser.add_argument(
        "-p",
        "--path",
        type=str,
        required=True,
        help="Path to the root directory of barman.github.io repository",
    )
    return parser.parse_args()


def main() -> None:
    """
    Perform main logic of the script.

    Parse command-line arguments and execute the page generator.
    """
    args = parse_args()
    if args.release_date is not None:
        release_date = datetime.strptime(args.release_date, "%Y-%m-%d")
    else:
        release_date = datetime.now().date()

    generator = PagesGenerator(
        release_version=args.release_version,
        release_date=release_date,
        path=args.path,
    )
    generator.generate_pages()


class PagesGenerator:
    """Generates the Barman site page."""

    def __init__(self, release_version: str, release_date: date, path: str) -> None:
        """
        Constructor.

        :param release_version: new version being released, e.g. ``3.13.0``.
        :param release_date: date when the new version is being released.
        :param path: path to the root directory of the ``barman.github.io``
            repository.
        """
        self.release_version = release_version
        self.release_date = release_date
        self.path = path

    def _replace_file_content(self, filepath: str, content: str) -> None:
        """
        Override/create the given file with the given *content*.

        :param filepath: path to the file to be created/updated.
        :param content: (new) content of the file.
        """
        with open(filepath, mode="w", encoding="utf-8") as writer:
            writer.write(content)

    def _generate_index(self) -> None:
        """Updates the Barman site index page"""
        script_dir = os.path.dirname(os.path.abspath(__file__))
        template_file = os.path.join(script_dir, "index.j2")
        with open(template_file, mode="rt") as file:
            template = Template(file.read())
        template_vars = dict(version=self.release_version, date=self.release_date)
        page_content = template.render(template_vars)
        index_file = os.path.join(self.path, "index.html")
        self._replace_file_content(index_file, page_content)

    def generate_pages(self) -> None:
        """
        Update pages from the Barman site with content for a new version.
        """
        self._generate_index()


if __name__ == "__main__":
    main()
