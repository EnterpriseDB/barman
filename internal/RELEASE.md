# Barman release process

## Overview

This document describes the release process for Barman. For the detailed steps please
refer to the next sections, which will describe how to handle the release in each piece
that is involved:

* [Pre-release work](#pre-release-work): steps that should be conducted before
  proceeding with the actual release
* [Cloudsmith/PyPI/GitHub release process](#cloudsmithpypigithub-release-process):
  covers the release on Cloudsmith, PyPI and GitHub, which takes care of making new
  packages and wheels available to users.
* [Documentation release process](#documentation-release-process): cover how to update
  and release a new version of the Barman documentation to the Barman website.
* [Jira release process](#jira-release-process): covers the release in Jira, which makes
  sure our project management tool is aligned with what is available to users.

Note: this document assumes you have a local checkout of the [barman-internal repo](https://github.com/EnterpriseDB/barman-internal).
Also, it assumes your local checkout has a custom git remote called `public`, which
points to the [barman repo](https://github.com/EnterpriseDB/barman).

## Pre-release work

1. Freeze the changes in [barman](https://github.com/EnterpriseDB/barman) at least 10
   days before the planned release date.

2. Check that all the relevant [barman-internal PRs](https://github.com/EnterpriseDB/barman-internal/pulls)
   are merged.

3. Check that [barman-internal master](https://github.com/EnterpriseDB/barman-internal/tree/master)
   is in synch with [barman master](https://github.com/EnterpriseDB/barman/tree/master)

   ```bash
   # fetch the public remote
   git fetch public

   # checkout and update the master branch
   git checkout master
   git pull

   # compare the branches
   git show-branch public/master master
   ```

   If it's not in synch, do so:

   ```bash
   # rebase master on public master
   git rebase public/master

   # update the remote refs
   git push origin master --force-with-lease
   ```

4. Check that [barman-internal internal](https://github.com/EnterpriseDB/barman-internal/tree/internal)
   is in synch with [barman-internal master](https://github.com/EnterpriseDB/barman-internal/tree/master)

   ```bash
   # checkout and update the internal branch
   git checkout internal
   git pull

   # compare the branches
   git show-branch master internal
   ```

   If it's not rebased, do so:

   ```bash
   # rebase internal on master
   git rebase master

   # update the remote refs
   git push origin internal --force-with-lease
   ```

5. Check that all the workflows are green on branch `internal`:

   * [Foundation packaging](https://github.com/EnterpriseDB/barman-internal/actions/workflows/packaging-internal.yml)
   * [Unit tests](https://github.com/EnterpriseDB/barman-internal/actions/workflows/main-internal.yml)
   * [Linters](https://github.com/EnterpriseDB/barman-internal/actions/workflows/linter-internal.yml)
   * [SonarQube scan](https://github.com/EnterpriseDB/barman-internal/actions/workflows/sonarqube-scan-internal.yml)
   * [Black Duck scan](https://github.com/EnterpriseDB/barman-internal/actions/workflows/blackduck-scan-internal.yml)
   * [Trufflehog scan](https://github.com/EnterpriseDB/barman-internal/actions/workflows/trufflehog-scan-internal.yml)

6. Check that all the relevant [barman-packaging PRs](https://github.com/EnterpriseDB/barman-internal-packaging/pulls)
   are merged.

7. Check that [release_notes folder of barman-internal's internal branch](https://github.com/EnterpriseDB/barman-internal/tree/internal/release_notes)
   is not missing YAML files, i.e. that all changes introduced by the release have a
   corresponding release note. If any is missing, create it (using [this template](https://github.com/EnterpriseDB/barman-internal/blob/internal/release_notes/relnote.yml.template)).

8. Create a release candidate tag in the `master` branch of `barman-internal`, so the
   InfoSec team is able to verify our release.

   ```bash
   # create and push the release candidate tag
   # here we use 3.12.0-rc as an example
   git tag -sam 'Release candidate 3.12.0' release/3.12.0-rc
   git push origin release/3.12.0-rc
   ```

9. Create a release in [Lantern's release schedule](https://lantern.edb.dev/release/foundation/release-scheduling).
   Refer to the steps in [their docs](https://enterprisedb.atlassian.net/wiki/spaces/PD/pages/4148658204/Working+with+Scheduled+Releases+in+Lantern).
   You can use [this release](https://lantern.edb.dev/release/foundation/release-scheduling?r=176)
   as an example of how to fill the info.

10. Wait for InfoSec approval of security workflow runs.

## Cloudsmith/PyPI/GitHub release process

You can find the entire and detailed release process below.

1. Run the [release notes workflow](https://github.com/EnterpriseDB/barman-internal/actions/workflows/generate-relnotes-internal.yml).
   Fill in the following parameters:

   * `Version that is being released`: the Barman version, e.g. `3.12.0`.
   * `Release date in the format 'yyyy-mm-dd'`: the Barman release date, e.g.
     `2024-11-20`.
   * `Base branch from repository`: `internal`.

2. Get the key people (at least the PM of the Barman project plus the manager of the
   team) to review the PR created by the release notes workflow. If they are ok about
   the release notes, add the `port-to-master` label, and merge it into the `internal`
   branch.

3. Once a new PR is created by the [Auto port PR to master](https://github.com/EnterpriseDB/barman-internal/actions/workflows/auto-port-internal.yml)
   workflow, review and merge it into `master`.

4. Create a PR to update the DEB and RPM changelogs in the [barman-packaging](https://github.com/EnterpriseDB/barman-packaging)
   repo. You should use the `RELNOTES.md` from the [barman-internal](https://github.com/EnterpriseDB/barman-internal)
   repo as the source of the information, and use [this barman-packaging PR](https://github.com/EnterpriseDB/barman-packaging/pull/104/files)
   as a template of how to apply the changes. Review the PR and merge it.

   TODO: write an automation for this step. This step used to be done by the
   `barman-deliver` repo.

5. Prepare the changes for the release:

   1. Create a branch:

      ```bash
      # checkout and update the internal branch
      git checkout internal
      git pull

      # create a branch for preparing the release
      # here we use 3.12.0 as an example.
      # It should always follow the pattern format 'prepare-release/${release_version}'.
      git checkout -b prepare-release/3.12.0
      ```

   2. Update the version, date and docs in the repo:

      ```bash
      # If the -D option is used, you need access to the Docker image which contains the
      # environment to build the docs with Sphinx. The DIMAGE env variable specifies
      # the image, and you need to be logged into GHCR before running the set-version.sh
      # script (AKA run 'docker login ghcr.io').
      # If you don't want to build the docs through Docker, but rather build it locally,
      # omit the -D flag and the DIMAGE env variable in the command.
      DIMAGE=ghcr.io/enterprisedb/barman/barman-sphinx:latest internal/set-version.sh -r 3.12.0 -D
      ```

   3. Update the following files, if necessary:

      * `AUTHORS`.
      * `README.rst`.
      * Metadata in `setup.py`

   4. Commit changes and push to `origin prepare-release/3.12.0`

   5. Create a PR from `prepare-release/3.12.0` to `internal`.

6. Review the PR created in the previous step, add the `port-to-master` label, and
   merge it into the `internal` branch, if it looks fine.

7. Once a new PR is created by the [Auto port PR to master](https://github.com/EnterpriseDB/barman-internal/actions/workflows/auto-port-internal.yml)
   workflow, review and merge it into `master`.

8. Tag the `master` branch of the [barman-packaging](https://github.com/EnterpriseDB/barman-packaging)
   repo:

   ```bash
   # checkout and update the master branch
   git checkout master
   git pull
    
   # create and push the tag
   # here we use 3.12.0 as an example
   # you may want to modify the revision if releasing the same version again
   # but with differences only in the packaging logic
   git tag -sam 'Release 3.12.0' release/3.12.0-1
   git push origin release/3.12.0-1
   ```

9. Tag the `internal` branch of the [barman-internal](https://github.com/EnterpriseDB/barman-internal)
   repo:

   ```bash
   # checkout and update the internal branch
   git checkout internal
   git pull
   
   # create and push the tag
   # here we use 3.12.0 as an example
   git tag -sam 'Release 3.12.0' release-internal/3.12.0
   git push origin release-internal/3.12.0
   ```

   This is only used to have tracking. The actual packaging will use the `master`
   branch.

10. Tag the `master` branch of the [barman-internal](https://github.com/EnterpriseDB/barman-internal)
    repo:

    ```bash
    # checkout and update the master branch
    git checkout master
    git pull
    
    # create and push the tag
    ./internal/release.sh
    # In this example the script created a tag named release/3.12.0. Update accordingly
    git push origin release/3.12.0
    ```

11. Update the tag in [Lantern's release schedule](https://lantern.edb.dev/release/foundation/release-scheduling),
    so it uses the final tag on the `master` branch of `barman-internal instead of the
    release candidate tag.

12. Run the [Foundation packaging workflow](https://github.com/EnterpriseDB/barman-internal/actions/workflows/packaging-internal.yml).
    Fill the following parameters:

    * `Barman branch/ref name`: with the [barman-internal master](https://github.com/EnterpriseDB/barman-internal)
      tag, e.g. `release/3.12.0`.
    * `Barman packaging branch/ref name`: with the [barman-packaging](https://github.com/EnterpriseDB/barman-packaging)
      tag, e.g. `release/3.12.0-1`.
    * `Maturity level of the package`: select the `release` option.
    * `Distribution family`: `ALL`.
    * `Distribution version`: `ALL`.
    * `CPU Architecture`: `ALL`.
    * `Level of smoke testing to be carried out`: `minimal`.

    This workflow will:

    * Build packages, perform smoke tests, and push packages to Cloudsmith.
    * Build the HTML documentation and create a new PR in [barman-docs.github.io](https://github.com/EnterpriseDB/barman-docs.github.io/pulls).
    * Build wheels and push them to [Barman PyPI](https://pypi.org/project/barman/).
    * Build and upload several artifacts to GitHub, including the PDF documentation and
      the Barman dist files.

13. Monitor the [Foundation packaging workflow run](https://github.com/EnterpriseDB/barman-internal/actions/workflows/packaging-internal.yml).
    Once all jobs in the run, including `Publish packages`, have green flags, check if
    the packages reached the `staging_community360`, `staging_standard`, and
    `staging_enterprise` Cloudsmith repos. You can do that using either of the following
    approaches:

    * Using the Cloudsmith web interface:

      * `staging_community360` repo: [3.12.0 query](https://cloudsmith.io/~enterprisedb/repos/staging_community360/packages/?q=name%3Abarman+version%3A3.12.0*).
      * `staging_standard` repo: [3.12.0 query](https://cloudsmith.io/~enterprisedb/repos/staging_standard/packages/?q=name%3Abarman+version%3A3.12.0*).
      * `staging_enterprise` repo: [3.12.0 query](https://cloudsmith.io/~enterprisedb/repos/staging_enterprise/packages/?q=name%3Abarman+version%3A3.12.0*).

    * Using the Cloudsmith CLI – you need the [cloudsmith-cli](https://help.cloudsmith.io/docs/cli)
      Python module installed and configured:

      ```bash
      # for Barman 3.12.0 e.g.
      # check staging_community360 repo packages
      cloudsmith ls pkgs enterprisedb/staging_community360 -q 'name:barman version:3.12.0*'
      
      # check staging_standard repo packages
      cloudsmith ls pkgs enterprisedb/staging_standard -q 'name:barman version:3.12.0*'
      
      # check staging_enterprise repo packages
      cloudsmith ls pkgs enterprisedb/staging_enterprise -q 'name:barman version:3.12.0*'
      ```

      Also, make sure the new release is available in [Barman PyPI](https://pypi.org/project/barman/).

      Last but not least, download the following artifacts from the workflow run, as we
      need to attach them to the GitHub release later:

      * `manual.pdf`.
      * `dist`.

      TODO: study writing an automation for this step.

14. Promote the packages from staging to production Cloudsmith repos:

    1. Log into [EDB Lantern Release Promoter](https://lantern.edb.dev/release/foundation/releases).

    2. Locate `Barman` in the list of products on the left and click on it.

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

15. Check that packages reached the `community360`, `standard` and `enterprise` repos in
    Cloudsmith. Refer to the instructions in step `21.` and adapt the URLs or commands
    to use `community360`, `standard` and `enterprise` instead of `staging_community360`,
    `staging_standard` and `staging_enterprise`.

16. Pick all commits from [barman-internal master](https://github.com/EnterpriseDB/barman-internal/tree/master)
    into [barman master](https://github.com/EnterpriseDB/barman/tree/master):

    ```bash
    # fetch the public remote
    git fetch public

    # checkout and update the master branch
    git checkout master
    git pull

    # push master as a branch of the public repo
    # here we are using 3.12.0 as an example
    git push public sync/release-3.12.0
    ```

17. Create a PR from `sync/release-3.12.0` to [barman master](https://github.com/EnterpriseDB/barman/tree/master).

18. Review and merge the previous PR.

19. Tag the `master` branch of the [barman](https://github.com/EnterpriseDB/barman)
    repo:

    ```bash
    # checkout and update the master branch
    git checkout master
    git pull
    
    # create and push the tag
    # here we use 3.12.0 as an example
    git tag -sam 'Release 3.12.0' release/3.12.0
    git push origin release/3.12.0
    ```

20. Make the release official in the [barman](https://github.com/EnterpriseDB/barman)
    repo:

    * Go to [barman tags](https://github.com/EnterpriseDB/barman/tags).
    * Click on the tag of the just released version, e.g. `3.12.0`.
    * Click on `Create release from tag` button.
    * Fill the following fields:

      * `Release title`: with a message like `Release 3.12.0` e.g., for `3.12.0` release.
      * `Describe this release`: with a copy of the release notes of this version which
         were previously written to the [RELNOTES.md](https://github.com/EnterpriseDB/barman-internal/blob/internal/RELNOTES.md?plain=1)
         file.

    * Attach these files (using `3.12.0` release as an example):

      * `manual.pdf` as `barman-3.12.0-manual.pdf`.
      * `barman-3.12.0.tar.gz`.
      * `barman-3.12.0.tar.gz.md5`.
      * `barman-3.12.0-py2.py3-none-any.whl`.

    * Click on `Publish release` button.

    TODO: study writing an automation for this step.

## Documentation release process

1. Create a PR against [barman.github.io main](https://github.com/EnterpriseDB/barman.github.io/tree/main)
   to update the index of [pgbarman](https://pgbarman.org/). You can use [this PR](https://github.com/EnterpriseDB/barman.github.io/pull/37/files)
   as a template.

    TODO: write an automation for this step. This step used to be done by the
    `barman-deliver` repo.

2. Get the key people (at least the PM of the Barman project plus the manager of the
   team) to review the PR created in the previous step plus the PR created by the
   [Foundation packaging workflow](https://github.com/EnterpriseDB/barman-internal/actions/workflows/packaging-internal.yml)
   on [barman-docs.github.io PRs](https://github.com/EnterpriseDB/barman-docs.github.io/pulls).

3. Once the key people is ok about the changes introduced by both PRs, merge them, so
   the changes become available to the public.

## Jira release process

1. Review the Jira tickets in the [Barman project board](https://enterprisedb.atlassian.net/jira/software/c/projects/BAR/boards/564)

2. Check that all the relevant tickets for the release have:

   * Status set to `Ready for release`.
   * `Fix versions` field set to the actual release (in this example, `3.12.0`).

3. Once the release is complete on the code side, in the [release page](https://enterprisedb.atlassian.net/projects/Barman?selectedItem=com.atlassian.jira.jira-projects-plugin%3Arelease-page)
   an admin of the Jira project should mark the correct version (e.g. `3.12.0`) as
   "released". This will trigger an automation that will move all the completed tickets
   from `READY FOR RELEASE` to `DONE` status.

   * In the [Barman project board](https://enterprisedb.atlassian.net/jira/software/c/projects/BAR/boards/564),
     check that all the tickets relevant to the release have been moved by the Jira
     automation from the `READY FOR RELEASE` column into the `DONE` column.
   * If something has not been moved check that the `Fix versions` field is correctly
     associated in the ticket and then move it into the `DONE` column manually.
