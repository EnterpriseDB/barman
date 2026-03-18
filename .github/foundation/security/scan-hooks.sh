#!/bin/bash

set -e

if [ "${FS_SCANNER}" = "blackduck" ]; then
    case "${FS_SCANNER_STAGE}" in
    "pre")
        echo "Setup for BlackDuck pre stage"
        python -m venv .venv
        # shellcheck disable=SC1091
        source .venv/bin/activate
        pip install --upgrade pip
        # TODO: Replace the setuptools pin with an '--upgrade' once the incompatibility
        # issue of BlackDuck with the latest version is resolved.
        # TODO: Stop installing setuptools once Barman no longer depends on setuptools
        # for building its Python package.
        pip install "setuptools==80.10.1" wheel
        pip install pipdeptree
        # configure synopsys detect to use the virtualenv
        py_v=$(which python)
        pip_v=$(which pip)
        echo "DETECT_PYTHON_PATH=$py_v" >>"$GITHUB_ENV"
        echo "DETECT_PIP_PATH=$pip_v" >>"$GITHUB_ENV"
        echo "DETECT_EXCLUDED_DIRECTORIES=**/.venv" >>"$GITHUB_ENV"
        echo "DETECT_PIP_REQUIREMENTS_PATH=$(pwd)/requirements.txt" >> "$GITHUB_ENV"

        # Install barman with all optional dependencies for comprehensive security scanning
        pip install ".[all]"
        
        # Generate requirements.txt from installed packages for BlackDuck
        pipdeptree --freeze > requirements.txt
        pipdeptree
        ;;

    "post")
        echo "Running BlackDuck post stage"
        ;;
    *)
        echo "Stage not found"
        exit 1
        ;;
    esac
fi


if [ "${FS_SCANNER}" = "sonarqube" ]; then
    case "${FS_SCANNER_STAGE}" in
        "pre")
            # foundation-security SQ scanner expects the sonar-project.properties file
            # to live in the root of the repository. As we maintain that file in a
            # separate directory, we make this copy here to the expected location.
            echo "Copy sonar-project.properties"
            cp .github/foundation/security/sonar-project.properties sonar-project.properties

            echo "Create coverage report"
            mkdir -p coverage-reports
            python -m pip install -r tests/requirements_dev.txt
            python -m pip install pytest-cov
            python -m py.test --cov barman \
                --cov-report xml:coverage-reports/coverage.xml \
                --junitxml=coverage-reports/results.xml
            ;;
        "post")
            echo "Nothing to do for SQ post stage"
            ;;
        *)
            echo "Stage not found"
            exit 1
    esac
fi
