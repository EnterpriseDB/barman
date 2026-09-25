#!/bin/sh

# © Copyright EnterpriseDB UK Limited 2019-2026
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

set -eu

DOCKER=false
# shellcheck disable=SC2046
BASE="$(dirname $(cd $(dirname "$0"); pwd))"

RELEASE_DATE=""

usage()
{
    echo "Usage: set-version.sh  [ -r ] Release version to create in X.Y.Z format.
               [ -d ] Date of the release in the format '%b %d, %Y'.s
               [ -D ] Use docker image to generate the documentation (must exist to run).
               [ -h | --help  ] Displays usage."
    exit 1
}

validate_date() {
    DATE_TO_VALIDATE=$1
    if ! date -d "$DATE_TO_VALIDATE" "+%b %d, %Y" > /dev/null 2>&1; then
        echo "Error: Invalid date format. Valid format is '%b %d, %Y' (e.g., Nov 26, 2024)."
        exit 1
    fi
}

while getopts ":r:d:D" opt; do
  case $opt in
     r)
       RELEASE=${OPTARG}
       echo "Release version to create in X.Y.Z format: $OPTARG" >&2
       ;;
     d)
       RELEASE_DATE=${OPTARG}
       validate_date "$RELEASE_DATE"
       echo "Release date set to: $RELEASE_DATE" >&2
       ;;
     D)
       DOCKER=true
       echo "Use docker image to generate the documentation (must exist to run). \
       The image must be specified using the DIMAGE environment variable." >&2
       ;;
     *)
       echo "invalid command: no parameter included with argument -$OPTARG"
       usage
       ;;
  esac
done


cd "$BASE"
release_version=$RELEASE
release_date=$RELEASE_DATE


require_clean_work_tree () {
    git rev-parse --verify HEAD >/dev/null || exit 1
    git update-index -q --ignore-submodules --refresh
    err=0

    if ! git diff-files --quiet --ignore-submodules
    then
        echo >&2 "Cannot $1: You have unstaged changes."
        err=1
    fi

    if ! git diff-index --cached --quiet --ignore-submodules HEAD --
    then
        if [ $err = 0 ]
        then
            echo >&2 "Cannot $1: Your index contains uncommitted changes."
        else
            echo >&2 "Additionally, your index contains uncommitted changes."
        fi
        err=1
    fi

    if [ $err = 1 ]
    then
        # if there is a 2nd argument print it
        test -n "${2+1}" && echo >&2 "$2"
        exit 1
    fi
}

require_clean_work_tree "set version"

# Check if the branch name matches the pattern "prepare-release/${release_version}"
if branch=$(git symbolic-ref --short -q HEAD) && \
    [ "$branch" = "prepare-release/${release_version}" ]; then

    # Get tip of current branch and REL_3_X_internal branch
    current_commit=$(git rev-parse "$branch")
    internal_commit=$(git rev-parse "REL_3_X_internal")
    # Check if the tip of the current branch matches the tip of the 'REL_3_X_internal' branch
    if [ "$current_commit" = "$internal_commit" ]; then
        echo "The tip of '$branch' is the same as the tip of 'REL_3_X_internal'. Setting version ${release_version}"
    else
        echo >&2 "The tip of '$branch' is not the same as the tip of 'REL_3_X_internal'."
        exit 1
    fi
else
    echo >&2 "Release is not possible because you are not on the 'prepare-release/${release_version}' branch ($branch)"
    exit 1
fi

# uv version updates the version field in pyproject.toml, which is the
# canonical source of truth since the migration to uv_build. We use
# --locked to ensure no unexpected changes occur in the uv.lock file,
# which should be updated manually by developers, when in need.
uv version --locked "${release_version}"

# shellcheck disable=SC3014
if [ "$DOCKER" = true ]
  then
    docker run --rm --volume "$(pwd)":/data --env SPHINX_BUILD_DATE="$release_date" -w="/data" "$DIMAGE" bash -c "git config --global --add safe.directory /data && uv run --locked --all-extras--no-dev --group docs make -C docs man"
else
    SPHINX_BUILD_DATE="$release_date" uv run --locked --all-extras --no-dev --group docs make -C docs man
fi

git add docs/_build/man \
    pyproject.toml
git commit -sm "Version set to ${release_version}"

echo "Version set to ${release_version}"

if [ -n "$release_date" ]; then
    echo "Release date: ${release_date}"
fi
