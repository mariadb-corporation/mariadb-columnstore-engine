"""Module with MariaDB replication related helpers."""
import logging
from typing import Any, Dict, List

from cmapi_server.constants import DEFAULT_MCS_CONF_PATH
from cmapi_server.exceptions import CEJError, CMAPIBasicError
from cmapi_server.helpers import run_cej_query, run_local_root_query


class ReplicationManager:
    """MariaDB replication status of the local node."""

    @staticmethod
    def get_replica_status(
        config: str = DEFAULT_MCS_CONF_PATH,
    ) -> Dict[str, Any]:
        """Get MariaDB replication status of the local node.

        Runs SHOW REPLICA STATUS locally on this node (has to run on each
        node itself: neither root socket auth nor the CEJ user, which is
        usually allowed from the local host only, work remotely). Tries
        root via local unix socket first, then CrossEngineSupport user.

        :return: dict with keys ``configured`` (bool), ``io_running``,
                 ``sql_running`` and ``issues`` (list of problem strings,
                 empty if replication is healthy or not configured)
        :raises CMAPIBasicError: if the query cannot be executed
        """
        # Batch output with column names: header line + values line, both
        # tab-separated. Doesn't depend on vertical (\G) format.
        query = 'SHOW REPLICA STATUS'
        # SHOW REPLICA STATUS needs SLAVE MONITOR (or SUPER) privilege, which
        # the CEJ user usually doesn't have. So first try root via local
        # unix socket (CMAPI runs as OS root), then fall back to CEJ user.
        success, output = run_local_root_query(query, column_names=True)
        if not success:
            errors = [f'root via local socket: {output.strip()}']
            logging.debug(
                'SHOW REPLICA STATUS as root via socket failed: %s, falling '
                'back to CrossEngineSupport credentials.', output.strip()
            )
            try:
                success, output = run_cej_query(
                    query, config, column_names=True
                )
            except CEJError as exc:
                errors.append(f'CrossEngineSupport user: {exc}')
            else:
                if not success:
                    errors.append(
                        f'CrossEngineSupport user: {output.strip()}'
                    )
            if not success:
                raise CMAPIBasicError(
                    'Failed to run SHOW REPLICA STATUS on this node. Enable '
                    'unix_socket authentication for root@localhost or '
                    'grant SLAVE MONITOR (REPLICATION CLIENT before MariaDB '
                    '10.5) to the CrossEngineSupport user. Details: '
                    + '; '.join(errors)
                )

        # No rows (replication not configured) -> no output at all.
        lines = [line for line in output.splitlines() if line.strip()]
        result: Dict[str, Any] = {
            'configured': len(lines) >= 2,
            'io_running': '',
            'sql_running': '',
            'issues': [],
        }
        if not result['configured']:
            return result

        # Newer servers may use Replica_*/Source_* column names, older ones
        # Slave_*/Master_*. Both are handled below.
        fields: Dict[str, str] = {
            name.strip(): value.strip()
            for name, value in zip(lines[0].split('\t'), lines[1].split('\t'))
        }

        io_running = (
            fields.get('Replica_IO_Running')
            or fields.get('Slave_IO_Running', '')
        )
        sql_running = (
            fields.get('Replica_SQL_Running')
            or fields.get('Slave_SQL_Running', '')
        )
        last_io_error = fields.get('Last_IO_Error', '')
        last_sql_error = fields.get('Last_SQL_Error', '')
        seconds_behind = (
            fields.get('Seconds_Behind_Master')
            or fields.get('Seconds_Behind_Source', '')
        )

        issues: List[str] = []
        if io_running.lower() != 'yes':
            issues.append(f'IO thread not running (status: {io_running!r})')
        if sql_running.lower() != 'yes':
            issues.append(f'SQL thread not running (status: {sql_running!r})')
        if last_io_error:
            issues.append(f'IO error: {last_io_error}')
        if last_sql_error:
            issues.append(f'SQL error: {last_sql_error}')
        if seconds_behind and seconds_behind not in ('NULL', '0'):
            issues.append(
                f'Replication lag: {seconds_behind}s behind source'
            )
        result.update(
            io_running=io_running, sql_running=sql_running, issues=issues
        )
        return result
