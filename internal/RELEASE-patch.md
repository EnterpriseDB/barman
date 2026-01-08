# Barman release process (patch)

## Overview

This document describes the release process for patch releases of Barman.

This document assumes you have the `origin` remote pointing to the
[barman-internal](https://github.com/EnterpriseDB/barman-internal) repository, and a
`public` remote pointing to [barman](https://github.com/EnterpriseDB/barman). The code
examples will use `origin` and `public` when needed to distinguish between pulls and
pushes to one repository or the other.

Assuming you want to release Barman on a date `T`, this is the timeline of the process,
using number of days relative to `T`:

* `T - 4`:
  * Code freeze on the `internal` branch of the `barman-internal` repository.
  * Create and merge the release notes.
  * Create a tag and produce release packages and artifacts. These will live in the
    staging repositories.
  * Make the tag available for the InfoSec team through an entry in the release schedule
    of Lantern.
  * Ask for approval of the release packaging run to Tom Kincaid.
* `T`:
  * Promote the EDB packages to the production repositories.
  * Push the documentation to the `docs.pgbarman.org` website.
  * Push all the commits to the public repository.
  * Create the release in the public GitHub repository.
  * Request PGDG to create their packages.
  * Push the Barman wheels to PyPI.

For the detailed steps please refer to the next sections, which will describe how to
handle the release in each piece that is involved:

* [Pre-release work - prepare branches](#pre-release-work---prepare-branches): steps to
  be conducted on `T - 4`. Refers to preparing the branches for the release.
* [Pre-release work - release notes](#pre-release-work---release-notes): steps to be
  conducted on `T - 4`. Refers to producing the release notes.
* [Pre-release work - artifacts](#pre-release-work---artifacts): steps to be conducted
  on `T - 4`. Refers to producing all the artifacts related with the release, and
  getting everything ready for the release itself.
* [Pre-release work - InfoSec](#pre-release-work---infosec): steps to be conducted on
  `T - 4`. Refers to compliance with security policies and getting approval by the
  InfoSec team.
* [Cloudsmith/PyPI/GitHub release process](#cloudsmithpypigithub-release-process): steps
  to be conducted on `T`. Covers the release on Cloudsmith, PyPI and GitHub, which takes
  care of making new packages and wheels available to users.
* [Documentation release process](#documentation-release-process): steps to be conducted
  on `T`. Covers how to update and release a new version of the Barman documentation on
  the Barman website.
* [BlackDuck release process](#blackduck-release-process): steps to be conducted on `T`.
   Covers the version management in BlackDuck.
* [Jira release process](#jira-release-process): steps to be conducted on `T`. Covers
  the release in Jira, which makes sure our project management tool is aligned with what
  is available to users.

Note: this document assumes you have a local checkout of the [barman-internal repo](https://github.com/EnterpriseDB/barman-internal).
Also, it assumes your local checkout has a custom git remote called `public`, which
points to the [barman repo](https://github.com/EnterpriseDB/barman).

## Pre-release work - prepare branches

1. Create a release in [Lantern's release schedule](https://lantern.edb.dev/release/foundation/release-scheduling).
   Refer to the steps in [their docs](https://enterprisedb.atlassian.net/wiki/spaces/PD/pages/4148658204/Working+with+Scheduled+Releases+in+Lantern).
   You can use [this release](https://lantern.edb.dev/release/foundation/release-scheduling?r=700)
   as an example of how to fill the info, in short:

   * `Foundation Packaging Repo / Product Name`: `barman-internal`.
   * `Version Number`: the version being released, e.g. `3.12.1`.
   * `Release Date`: the `T` date.
   * `This is an open-source project`: checked.
   * `Release Leader`: select `tom.kincaid@enterprisedb.com`.
   * `git Source Repo`: fill with `https://github.com/EnterpriseDB/barman-internal`.
   * `git Release branch`: the release branch being used, e.g. `REL_3_12_STABLE`.
   * `git Tag`: empty for now.

2. Check that there are no issues related with the `auto-port` workflow reported in
   [barman-internal issues](https://github.com/EnterpriseDB/barman-internal/issues).

3. Check that all the relevant [barman-internal PRs](https://github.com/EnterpriseDB/barman-internal/pulls)
   are merged.

4. Create the release branch, if it does not exist:

   ```bash
   # create and push the release branch, e.g. REL_3_12_STABLE for 3.12.x
   git checkout release/3.12.0
   git checkout -b REL_3_12_STABLE
   git push origin REL_3_12_STABLE
   ```

5. Update the release branch, and create a new temporary branch:

   ```bash
   # checkout and update the release branch
   git checkout REL_3_12_STABLE
   git pull

   # create a branch for cherry-picking commits for the release
   # here we use 3.12.1 as an example.
   # It should always follow the pattern format 'cherrypick-commits/${release_version}'.
   git checkout -b cherrypick-commits/3.12.1
   ```

6. Cherry-pick commits from `master` into the temporary branch:

   ```bash
   # checkout and update the master branch
   git checkout master
   git pull

   # checkout back to the temporary branch
   git checkout cherrypick-commits/3.12.1

   # get list of commits present in master but not in the temporary branch,
   # e.g. cherrypick-commits/3.12.1
   git log --format="%h %s" --cherry-pick --oneline --left-only --no-merges origin/master...cherrypick-commits/3.12.1

   # for each relevant commit, cherry-pick into the temporary branch
   git cherry-pick COMMIT_HASH_1 COMMIT_HASH_2 ...

   # push the commits to the remote temporary branch, e.g. cherrypick-commits/3.12.1
   git push origin cherrypick-commits/3.12.1
   ```

   Note: we should only bring commits related with bug fixes and their unit tests, doc
   changes and release notes.

7. Create a PR from the temporary branch, e.g. `cherrypick-commits/3.12.1` into the
   release branch, e.g. `REL_3_12_STABLE`.

8. Once approved, merged the previous PR into the release branch, e.g.
   `REL_3_12_STABLE`.

## Pre-release work - release notes

1. Check that release_notes folder of barman-internal's release branch, e.g.
   [REL_3_12_STABLE](https://github.com/EnterpriseDB/barman-internal/tree/REL_3_12_STABLE/release_notes)
   is not missing YAML files, i.e. that all changes introduced by the release have a
   corresponding release note. If any is missing, create it (using [this template](https://github.com/EnterpriseDB/barman-internal/blob/internal/release_notes/relnote.yml.template)).

2. Run the [merge release notes workflow](https://github.com/EnterpriseDB/barman-internal/actions/workflows/merge-relnotes-internal.yml).
   Fill in the following parameters:

   * `Version that is being released`: the Barman version, e.g. `3.12.1`.
   * `Release date in the format 'yyyy-mm-dd'`: the Barman release date, e.g.
     `2024-11-20`.
   * `Base branch from repository`: the release branch, e.g. `REL_3_12_STABLE`.

3. Remove the `port-to-master` label from the PR created by the previous workflow.

4. Ask for approval by the key people (Martín Marqués and/or David Wagoner) on the PR
   created by the release notes workflow. If they are ok about the release notes, merge
   it into the `REL_3_12_STABLE` branch.

5. Once the previous PR is merged, manually run the [post-release notes workflow](https://github.com/EnterpriseDB/barman-internal/actions/workflows/post-relnotes-internal.yml)
   with the following parameters:

   * `Use workflow from`: `internal`.
   * `Base branch from internal repository`: with the release branch, e.g.
     `REL_3_12_STABLE`.
   * `Base branch from packaging repository`: `master`

   That run will:

   * Create a PR in [barman-internal](https://github.com/EnterpriseDB/barman-internal)
     repo to update the `RELNOTES.md` file and removed the merged YAML file.
   * Create a PR in [barman-packaging](https://github.com/EnterpriseDB/barman-packaging)
     repo to update the DEB and RPM changelogs.
   * Create a PR in [barman.github.io](https://github.com/EnterpriseDB/barman.github.io)
     repo to update the index of the Barman website.

6. In the PR created against `barman-internal`, change the base branch from `internal`
   to the release branch, e.g. `REL_3_12_STABLE`. Also, remove the `port-to-master`
   label from that PR.

7. Ask for approval by the key people (Martín Marqués, Israel Barth, Giulio Calacoci).
   On the first couple of PRs. Once they approve the PRs, merge only those two PRs for
   now.

8. Create a temporary branch, e.g. `sync-release-notes/3.12.1`. Cherry-pick the commits
   related with release notes from the release branch, e.g. `REL_3_12_STABLE` to the
   temporary branch (this includes the commits regarding the removal of yaml files and
   the changes to the `RELNOTES.md` file).

9. Open a PR from `sync-release-notes/3.12.1` to `master`. Ask for approval by the key
   people (Martín Marqués, Israel Barth, Giulio Calacoci). Once approved, merge it
   into `master`.

## Pre-release work - artifacts

1. Run the workflows below and make sure they are green on the release branch, e.g.
   `REL_3_12_STABLE`:

   * [Foundation packaging](https://github.com/EnterpriseDB/barman-internal/actions/workflows/packaging-internal.yml)
   * [Unit tests](https://github.com/EnterpriseDB/barman-internal/actions/workflows/main-internal.yml)
   * [Linters](https://github.com/EnterpriseDB/barman-internal/actions/workflows/linter-internal.yml)
   * [SonarQube scan](https://github.com/EnterpriseDB/barman-internal/actions/workflows/sonarqube-scan-internal.yml)
   * [Black Duck scan](https://github.com/EnterpriseDB/barman-internal/actions/workflows/blackduck-scan-internal.yml)
   * [Trufflehog scan](https://github.com/EnterpriseDB/barman-internal/actions/workflows/trufflehog-scan-internal.yml)

   Note: fill `Use workflow from` as `internal`, so it uses the workflow code from the
   `internal` branch, and set the source code checkout in the workflow parameters as the
   release branch, e.g. `REL_3_12_STABLE`, so the workflow uses the source code of Barman
   from that branch.

2. Check that all the relevant [barman-packaging PRs](https://github.com/EnterpriseDB/barman-packaging/pulls)
    are merged.

3. Prepare the changes for the release:

   1. Create a branch:

      ```bash
      # checkout and update the release branch, e.g. REL_3_12_STABLE for 3.12.1
      git checkout REL_3_12_STABLE
      git pull

      # create a branch for preparing the release
      # here we use 3.12.1 as an example.
      # It should always follow the pattern format 'prepare-release/${release_version}'.
      git checkout -b prepare-release/3.12.1
      ```

   2. Update the version, date and docs in the repo. This step performs the actions
      taken by the `internal/set-version.sh` script, which is not available in the
      release branch:

      ```bash
      # adjust the version in the version module, e.g. 3.12.1
      sed -i -e "s/__version__ = .*/__version__ = \"3.12.1\"/" barman/version.py

      # build the man pages
      # adjust the date as needed
      docker run --rm --volume "$(pwd)":/data --env SPHINX_BUILD_DATE="Mar 17, 2025" \
          -w="/data" "ghcr.io/enterprisedb/barman/barman-sphinx:latest" \
          bash -c "git config --global --add safe.directory /data && tox -e docs -- man"

      # stage changes
      git add docs/_build/man barman/version.py

      # commit changes
      # adjust version as needed
      git commit -sm "Version set to 3.12.1"
      ```

   3. Update the following files, if necessary:

      * `AUTHORS`.
      * `README.rst`.
      * Metadata in `setup.py`

   4. Commit changes and push to `origin prepare-release/3.12.1`

      ```bash
      # push the release preparation branch, e.g. for 3.12.1
      git push origin prepare-release/3.12.1
      ```

   5. Create a PR from `prepare-release/3.12.1` to the release branch, e.g.
      `REL_3_12_STABLE`.

4. Review the PR created in the previous step and merge it into the release branch,
   e.g. `REL_3_12_STABLE` branch, if it looks fine.

   Note: this commit should not be cherry-picked into `internal` nor `master`. This is
   a patch-only release, so its version won't appear in the main branches.

5. Tag the `master` branch of the [barman-packaging](https://github.com/EnterpriseDB/barman-packaging)
   repo:

   ```bash
   # checkout and update the master branch
   git checkout master
   git pull

   # create and push the tag
   # here we use 3.12.1 as an example
   # you may want to modify the revision if releasing the same version again
   # but with differences only in the packaging logic
   git tag -sam 'Release 3.12.1' release/3.12.1-1
   git push origin release/3.12.1-1
   ```

6. Tag the `internal` branch of the [barman-internal](https://github.com/EnterpriseDB/barman-internal)
   repo:

   ```bash
   # checkout and update the internal branch
   git checkout internal
   git pull

   # create and push the tag
   # here we use 3.12.1 as an example
   git tag -sam 'Release 3.12.1' release-internal/3.12.1
   git push origin release-internal/3.12.1
   ```

   This tag on the `internal` branch is required because the Foundation Packaging
   framework requires a tagged workflow in order to run with the `release` maturity.
   In any case, although the packaging logic is from this tag on the `internal` branch,
   it will use the source code from a tag in the `master` branch when packaging.

7. Tag the release branch of the [barman-internal](https://github.com/EnterpriseDB/barman-internal)
   repo:

   ```bash
   # checkout and update the release branch, e.g. REL_3_12_STABLE
   git checkout REL_3_12_STABLE
   git pull

   # create and push the tag
   # here we use 3.12.1 as an example
   git tag -sam 'Release 3.12.1' release/3.12.1
   git push origin release/3.12.1
   ```

8. Run the [Foundation packaging workflow](https://github.com/EnterpriseDB/barman-internal/actions/workflows/packaging-internal.yml).
   Fill the following parameters:

   * `Use workflow from`: with the workflow tag, e.g. `release-internal/3.12.1`.
   * `Barman branch/ref name`: with the release branch tag, e.g. `release/3.12.1`.
   * `Barman packaging branch/ref name`: with the [barman-packaging](https://github.com/EnterpriseDB/barman-packaging)
     tag, e.g. `release/3.12.1-1`.
   * `Maturity level of the package`: select the `release` option.
   * `Distribution family`: `ALL`.
   * `Distribution version`: `ALL`.
   * `CPU Architecture`: `ALL`.
   * `Level of smoke testing to be carried out`: `minimal`.

   This workflow will:

   * Build packages, perform smoke tests, and push packages to Cloudsmith.
   * Build the HTML documentation and create a new PR in [barman-docs.github.io](https://github.com/EnterpriseDB/barman-docs.github.io/pulls).
   * Build wheels so we can later push them to [Barman PyPI](https://pypi.org/project/barman/).
   * Build and upload several artifacts to GitHub, including the PDF documentation and
     the Barman dist files.

9. Monitor the [Foundation packaging workflow run](https://github.com/EnterpriseDB/barman-internal/actions/workflows/packaging-internal.yml).
   Once all jobs in the run, including `Publish packages`, have green flags, check if
   the packages reached the `staging_community360`, `staging_standard`, and
   `staging_enterprise` Cloudsmith repos. You can do that using either of the following
   approaches:

   * Using the Cloudsmith web interface:

     * `staging_community360` repo: [3.12.1 query](https://cloudsmith.io/~enterprisedb/repos/staging_community360/packages/?q=name%3Abarman+version%3A3.12.1*).
     * `staging_standard` repo: [3.12.1 query](https://cloudsmith.io/~enterprisedb/repos/staging_standard/packages/?q=name%3Abarman+version%3A3.12.1*).
     * `staging_enterprise` repo: [3.12.1 query](https://cloudsmith.io/~enterprisedb/repos/staging_enterprise/packages/?q=name%3Abarman+version%3A3.12.1*).

   * Using the Cloudsmith CLI – you need the [cloudsmith-cli](https://help.cloudsmith.io/docs/cli)
     Python module installed and configured:

     ```bash
     # for Barman 3.12.1 e.g.
     # check staging_community360 repo packages
     cloudsmith ls pkgs enterprisedb/staging_community360 -q 'name:barman version:3.12.1*'

     # check staging_standard repo packages
     cloudsmith ls pkgs enterprisedb/staging_standard -q 'name:barman version:3.12.1*'

     # check staging_enterprise repo packages
     cloudsmith ls pkgs enterprisedb/staging_enterprise -q 'name:barman version:3.12.1*'
     ```

10. Last but not least, download the following artifacts from the workflow run, as we
    need to attach them to the GitHub release and push to PyPI later:

      * `manual.pdf`.
      * `dist`.

      TODO: study writing an automation for this step.

## Pre-release work - InfoSec

1. Manually run the [BlackDuck](https://github.com/EnterpriseDB/barman-internal/actions/workflows/blackduck-scan-internal.yml) and [SonarQube](https://github.com/EnterpriseDB/barman-internal/actions/workflows/sonarqube-scan-internal.yml) workflows on the release tag, e.g. `release/3.12.1`.

   Note: Remember to select `Intelligent` in `BlackDuck Scan mode` when running the
   BlackDuck workflow, so that it appears in the Lantern for the following step.

2. Update the release in [Lantern's release schedule](https://lantern.edb.dev/release/foundation/release-scheduling).
   Add the tag:

   * `git Tag of Source Code`: with the release branch tag, e.g. `release/3.12.1`.
   * `git Tag of Packaging Workflow`: with the [barman-internal internal](https://github.com/EnterpriseDB/barman-internal) tag, e.g. `release-internal/3.12.1`.

3. Review and acknowledge the component list reported by Black Duck, if it looks fine.

4. Wait for InfoSec approval of security workflow runs.

5. In the [Lantern's release schedule](https://lantern.edb.dev/release/foundation/release-scheduling),
   update the schedule to associate it with the run ID of the packaging workflow run.

6. Ask for approval of the run by the release leader (Tom Kincaid).

## Cloudsmith/PyPI/GitHub release process

1. Promote the packages from staging to production Cloudsmith repos:

   1. Log into [EDB Lantern Release Promoter](https://lantern.edb.dev/release/foundation/releases).

      Note: to access the promoter page, you need the "promoter" privilege in Lantern.
      If you don't have such privilege, you will be redirected to the dashboard, and you
      won't be able to proceed with the next 4 steps in this sub-list.

   2. Locate `barman-internal` in the list of products on the left and click on it.

   3. At the top of the page a list of recent workflow runs should be visible. The left
      column should show the git tag with the version number for this release. Follow
      the `details` link in the right most column.

   4. A new page will show the packages that were uploaded by the conveyor and are
      available for promotion. Select all packages and verify that all the packages are
      present for supported operating systems and versions, and system architectures:

      | OS           | OS versions   | Architectures |
      | ------ | ------------ | ------------- |
      | Debian       | 11, 12                   | amd64                        |
      | Debian       | 12                       | arm64                        |
      | RedHat       | 8                        | amd64, ppc64le               |
      | RedHat       | 9                        | amd64, ppc64le, s390x, arm64 |
      | SLES         | 15 SP5                   | amd64, ppc64le               |
      | Ubuntu       | 20.04, 22.04             | amd64                        |

   5. Click on the `promote` button top right to perform the copy of packages to the
      production repositories. You will be asked to confirm the list of packages to
      promote, check these and click `Yes`.

2. Check that packages reached the `community360`, `standard` and `enterprise` repos in
   Cloudsmith. Refer to the instructions in the previous section and adapt the URLs or
   commands to use `community360`, `standard` and `enterprise` instead of
   `staging_community360`, `staging_standard` and `staging_enterprise`.

3. Rebase [barman master](https://github.com/EnterpriseDB/barman/tree/master)
   on top of [barman-internal master](https://github.com/EnterpriseDB/barman-internal/tree/master),
   so the public repo receives the internal repo commits:

   ```bash
   # fetch both public and internal (origin) remote
   git fetch public
   git fetch origin

   # create a local branch pointing to the public master
   git checkout public/master
   git checkout -b public-master

   # rebase on top of (barman-internal) master
   git rebase origin/master

   # push the rebased public/master to the public repo
   git push public master
   ```

   Note: the `master` branch is protected and requires and admin or code owner to accept
   a push.

4. Rebase [barman-internal internal](https://github.com/EnterpriseDB/barman-internal/tree/internal)
   on top of [barman-internal master](https://github.com/EnterpriseDB/barman-internal/tree/master),
   so the internal branches are aligned:

   ```bash
   # checkout and update the internal branch
   git checkout internal
   git pull

   # rebase internal on master
   git rebase origin/master

   # update the remote refs
   git push origin internal --force-with-lease
   ```

   Note: the forced-push requires an admin or code owner.

5. Rebase the release branch of the `barman` repo on top of the release branch of the
   `barman-internal` repo, so the public repo receives the internal repo commits.

   1. Apply the following steps if the release branch already exists in the public barman
      repository:

      ```bash
      # fetch both public and internal (origin) remote
      git fetch public
      git fetch origin

      # create a local branch pointing to the public release branch, e.g. REL_3_12_STABLE
      git checkout public/REL_3_12_STABLE
      git checkout -b public-REL_3_12_STABLE

      # rebase on top of (barman-internal) release branch, e.g. REL_3_12_STABLE
      git rebase origin/REL_3_12_STABLE

      # push the rebased public release branch, e.g. REL_3_12_STABLE to the public repo
      git push public REL_3_12_STABLE
      ```

   2. On the other hand, if the release branch doesn't exist yet in the public repo,
      which usually occurs when you are releasing the first patch version of a minor
      (e.g. 3.12.1), then you should instead use the following steps:

      ```bash
      # fetch public remote
      git fetch public

      # Checkout the release branch and pull changes
      git checkout REL_3_12_STABLE
      git pull

      # Push the release branch from the internal to the public repo
      git push public REL_3_12_STABLE
      ```

6. Push the tag of the release to the `public` remote at
   [barman](https://github.com/EnterpriseDB/barman). The tag will have the same hash on
   the public and internal repositories, so we push the tag created and pushed to the
   `origin` remote to the `public` remote:

   ```bash
   git push public release/3.12.1
   ```

7. Make the release official in the [barman](https://github.com/EnterpriseDB/barman)
   repo:

   * Go to [barman tags](https://github.com/EnterpriseDB/barman/tags).
   * Click on the tag of the just released version, e.g. `3.12.1`.
   * Click on `Create release from tag` button.
   * Fill the following fields:

     * `Release title`: with a message like `Release 3.12.1` e.g., for `3.12.1` release.
     * `Describe this release`: with a copy of the release notes of this version which
       were previously written to the [RELNOTES.md](https://github.com/EnterpriseDB/barman-internal/blob/internal/RELNOTES.md?plain=1)
       file.

   * Attach these files (using `3.12.1` release as an example):

     * `manual.pdf` as `barman-3.12.1-manual.pdf`.
     * `barman-3.12.1.tar.gz`.
     * `barman-3.12.1.tar.gz.md5`.
     * `barman-3.12.1-py2.py3-none-any.whl`.

   Note: These are the artifacts downloaded from the packaging run explained earlier in
   "Pre-release work - artifacts" step 10.

   * Click on `Publish release` button.

   TODO: study writing an automation for this step.

8. Warn PGDG pacakgers about the new version of Barman, so they can build DEB and RPM
   packages for Barman and upload to PGDG repositories:

   * Send an e-mail to [pgsql-pkg-debian@lists.postgresql.org](https://www.postgresql.org/list/pgsql-pkg-debian/)
     for the DEB package request.
   * Create a new issue in [pgdg-rpms](https://github.com/pgdg-packaging/pgdg-rpms/issues/new)
     GitHub repository for the RPM package request.

   Packages should be available in the `pgdg` repositories in a couple of days.

   Note: unless you have your e-mail associated with a Postgres account which is
   subscribed to the PGDG mailing list, you won't be able to send e-mails to the
   PGDG mailing list. Access the following link to create your account and
   subscribe to the mailing list, if you have not yet done that:
   [PostgreSQL mailing lists](https://lists.postgresql.org/)

9. Remove the `.md5` file from the downloaded `dist` artifact. Upload the remaining
   contents of the `dist` artifact (the wheel and the tarball files) to PyPI, making the
   new version available on PyPI:

   ```bash
   # Run this command once for each file.
   # Replace "FILE" with the path of the file to be uploaded.
   python3 -m twine upload --repository barman FILE
   ```

   Note: this step requires a couple of things:

   * That you have installed the `twine` pip module.
   * That you have a configuration for `twine`. Essentially, a file `~/.pypirc` with a
     content like this, replacing `YOUR_PYPI_TOKEN` with your PyPI token for the Barman
     project in PyPI:

     ```ini
     [distutils]
       index-servers =
         pypi
         barman

     [pypi]
       username = __token__
       password = YOUR_PYPI_TOKEN

     [barman]
       repository = https://upload.pypi.org/legacy/
       username = __token__
       password = YOUR_PYPI_TOKEN
     ```

## Documentation release process

1. Get the key people (Martín Marqués and/or David Wagoner) to review these PRs:

   * The PR created by [post-release notes workflow](https://github.com/EnterpriseDB/barman-internal/actions/workflows/post-relnotes-internal.yml)
     in the [barman.github.io main](https://github.com/EnterpriseDB/barman.github.io/tree/main)
     repo.
   * The PR created by the [Foundation packaging workflow](https://github.com/EnterpriseDB/barman-internal/actions/workflows/packaging-internal.yml)
     in the [barman-docs.github.io PRs](https://github.com/EnterpriseDB/barman-docs.github.io/pulls).

   Note: if it's a patch release on top of an older minor version, remove the `latest`
   redirection to this patch release in the PRs.

2. Once the key people is ok about the changes introduced by both PRs, merge them, so
   the changes become available to the public.

## BlackDuck release process

1. Open the `barman-internal` project in BlackDuck
2. Delete the version related with the internal tag, e.g. `release-internal/3.12.1`.
   This tag is used only for being able to track the release in Lantern.
3. Convert the public tag, e.g. `release/3.12.1`, as an LTS version.

## Jira release process

1. Review the Jira tickets in the [Barman project board](https://enterprisedb.atlassian.net/jira/software/c/projects/BAR/boards/564)

2. Check that all the relevant tickets for the release have:

   * Status set to `Ready for release`.
   * `Fix versions` field set to the actual release (in this example, `3.12.1`).

3. Once the release is complete on the code side, in the [release page](https://enterprisedb.atlassian.net/projects/Barman?selectedItem=com.atlassian.jira.jira-projects-plugin%3Arelease-page)
   an admin of the Jira project should mark the correct version (e.g. `3.12.1`) as
   "released". This will trigger an automation that will move all the completed tickets
   from `READY FOR RELEASE` to `DONE` status.

   * In the [Barman project board](https://enterprisedb.atlassian.net/jira/software/c/projects/BAR/boards/564),
     check that all the tickets relevant to the release have been moved by the Jira
     automation from the `READY FOR RELEASE` column into the `DONE` column.
   * If something has not been moved check that the `Fix versions` field is correctly
     associated in the ticket and then move it into the `DONE` column manually.
