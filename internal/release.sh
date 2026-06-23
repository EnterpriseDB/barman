#!/bin/sh

# © Copyright EnterpriseDB UK Limited 2011-2026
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

set -e

# shellcheck disable=SC2046
BASE="$(dirname $(cd $(dirname "$0"); pwd))"
cd "$BASE"

# Use --locked to avoid unexpected changes in the uv.lock file, which should be updated
# manually by developers, when in need.
VERSION="$(uv version --locked --short)"
# Require hashes to match what is in the uv.lock file, to ensure the release is built
# with the exact same dependencies as tested.
uv build --sdist --require-hashes
if ! git tag -s -m "Release ${VERSION}" release-internal/"${VERSION}"
then
  echo "Cannot tag the release as the private key is missing"
fi
