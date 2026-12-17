#!/bin/bash

set -eo pipefail

SCRIPT_LOCATION=$(dirname "$0")
source "$SCRIPT_LOCATION"/utils.sh

optparse.define short=c long=container-name desc="Name of the Docker container where mtr tests will run" variable=CONTAINER_NAME
optparse.define short=r long=result-path desc="Path for logs and results" variable=RESULT
optparse.define short=s long=stage desc="Test stage name" variable=STAGE
source $(optparse.build)

echo "Arguments received: $@"


cleanup() {
    if [[ -n $(docker ps -q --filter "name=${CONTAINER_NAME}") ]]; then
        echo "Cleaning up container ${CONTAINER_NAME}..."
        docker rm -f "${CONTAINER_NAME}" || echo "Can't remove container ${CONTAINER_NAME}!"
    fi
}
#Remove the container on exit
trap cleanup EXIT

for flag in CONTAINER_NAME RESULT STAGE; do
  if [[ -z "${!flag}" ]]; then
    error "Missing required flag: -${flag:0:1} / --${flag,,}"
    exit 1
  fi
done

if [[ "$EUID" -ne 0 ]]; then
    error "Please run script as root"
    exit 1
fi

if [[ -z $(docker ps -q --filter "name=${CONTAINER_NAME}") ]]; then
    error "Container '${CONTAINER_NAME}' is not running."
    exit 1
fi

select_pkg_format ${RESULT}

# Detect MTR path - try mariadb path first (11.4+), fallback to mysql path
if [[ "$PKG_FORMAT" == "rpm" ]]; then
    SYSTEMD_PATH="/usr/lib/systemd/systemd"
    if execInnerDocker "${CONTAINER_NAME}" "test -d /usr/share/mariadb-test" 2>/dev/null; then
        MTR_PATH="/usr/share/mariadb-test"
    else
        MTR_PATH="/usr/share/mysql-test"
    fi
else
    SYSTEMD_PATH="systemd"
    if execInnerDocker "${CONTAINER_NAME}" "test -d /usr/share/mariadb/mariadb-test" 2>/dev/null; then
        MTR_PATH="/usr/share/mariadb/mariadb-test"
    else
        MTR_PATH="/usr/share/mysql/mysql-test"
    fi
fi

echo "Reporting test stage: ${STAGE} executed in ${CONTAINER_NAME} container"

if [[ "${CONTAINER_NAME}" == *smoke* ]] || [[ "${CONTAINER_NAME}" == *mtr* ]] || [[ "${CONTAINER_NAME}" == *cmapi* ]]; then
    # common logs for smoke, mtr, cmapi
    echo "---------- start mariadb service logs ----------"
    execInnerDocker "$CONTAINER_NAME" 'journalctl -u mariadb --no-pager || echo "mariadb service failure"'
    echo "---------- end mariadb service logs ----------"
    echo
    echo "---------- start columnstore debug log ----------"
    execInnerDocker "$CONTAINER_NAME" 'cat /var/log/mariadb/columnstore/debug.log || echo "missing columnstore debug.log"'
    echo "---------- end columnstore debug log ----------"

    if [[ "${CONTAINER_NAME}" == *mtr* ]]; then
        echo
        docker cp "${CONTAINER_NAME}:${MTR_PATH}/var/log" "/drone/src/${RESULT}/mtr-logs" || echo "missing ${MTR_PATH}/var/log"
        docker cp "${CONTAINER_NAME}:/var/log/syslog" "/drone/src/${RESULT}/mtr-logs" || echo "missing syslog"
        docker cp "${CONTAINER_NAME}:/var/log/messages" "/drone/src/${RESULT}/mtr-logs" || echo "missing messages"
    fi

    if [[ "${CONTAINER_NAME}" == *cmapi* ]]; then
        echo
        echo "---------- start cmapi log ----------"
        execInnerDocker "$CONTAINER_NAME" 'cat /var/log/mariadb/columnstore/cmapi_server.log || echo "missing cmapi_server.log"'
        echo "---------- end cmapi log ----------"
    fi

elif [[ "${CONTAINER_NAME}" == *upgrade* ]]; then
    upgrade_dest="/drone/src/${RESULT}/${CONTAINER_NAME}"
    mkdir -p "${upgrade_dest}/mariadb"
    docker cp "${CONTAINER_NAME}:/var/log/mariadb/." "${upgrade_dest}/mariadb/" 2>/dev/null || echo "missing /var/log/mariadb"
    docker cp "${CONTAINER_NAME}:/var/log/syslog" "${upgrade_dest}/" 2>/dev/null || echo "missing syslog"
    docker cp "${CONTAINER_NAME}:/var/log/messages" "${upgrade_dest}/" 2>/dev/null || echo "missing messages"

elif [[ "${CONTAINER_NAME}" == *regression* ]]; then
    echo "---------- start columnstore regression short report ----------"
    execInnerDocker "$CONTAINER_NAME" 'cd /mariadb-columnstore-regression-test/mysql/queries/nightly/alltest; cat go.log' || echo "missing go.log"
    echo "---------- end columnstore regression short report ----------"
    echo
    docker cp "${CONTAINER_NAME}:/mariadb-columnstore-regression-test/mysql/queries/nightly/alltest/reg-logs/" "/drone/src/${RESULT}/" || echo "missing regression logs"
    docker cp "${CONTAINER_NAME}:/mariadb-columnstore-regression-test/mysql/queries/nightly/alltest/testErrorLogs.tgz" "/drone/src/${RESULT}/" || echo "missing testErrorLogs.tgz"
    
    # Copy memory-monitor logs into alltest for archive
    execInnerDocker "$CONTAINER_NAME" 'cp /regression-results/memory-monitor-* /mariadb-columnstore-regression-test/mysql/queries/nightly/alltest/ 2>/dev/null' || echo "no memory-monitor logs"
    
    execInnerDocker "$CONTAINER_NAME" 'tar czf regressionQueries.tgz /mariadb-columnstore-regression-test/mysql/queries/'
    execInnerDocker "$CONTAINER_NAME" 'cd /mariadb-columnstore-regression-test/mysql/queries/nightly/alltest && tar czf testErrorLogs2.tgz *.log memory-monitor-* /var/log/mariadb/columnstore 2>/dev/null' || echo "failed to grab regression results"
    docker cp "${CONTAINER_NAME}:/mariadb-columnstore-regression-test/mysql/queries/nightly/alltest/testErrorLogs2.tgz" "/drone/src/${RESULT}/" || echo "missing testErrorLogs2.tgz"
    docker cp "${CONTAINER_NAME}:regressionQueries.tgz" "/drone/src/${RESULT}/" || echo "missing regressionQueries.tgz"

else
    echo "Unknown stage's container provided: ${CONTAINER_NAME}"
    exit 1
fi

execInnerDocker "$CONTAINER_NAME" "/logs.sh ${STAGE}"
execInnerDocker "$CONTAINER_NAME" "/core_dump_check.sh core /core/ ${STAGE}"

# Check for sanitizer reports
if ! execInnerDocker "$CONTAINER_NAME" "/check_sanitizer_reports.sh core ${STAGE}"; then
    SANITIZER_FAILED=1
fi

docker cp "${CONTAINER_NAME}:/core/" "/drone/src/${RESULT}/"
docker cp "${CONTAINER_NAME}:/unit_logs/" "/drone/src/${RESULT}/"

execInnerDocker "$CONTAINER_NAME" "/core_dump_drop.sh core"
echo "Saved artifacts:"
ls -R "/drone/src/${RESULT}/"
echo "Done reporting ${STAGE}"

# Exit with error if sanitizer issues found
if [[ "${SANITIZER_FAILED:-0}" -eq 1 ]]; then
    exit 1
fi

