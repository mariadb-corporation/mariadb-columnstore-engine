import logging
import re
from typing import Any, Dict, List, Optional, Tuple

from cmapi_server.constants import DEFAULT_MCS_CONF_PATH
from cmapi_server.exceptions import CEJError, CMAPIBasicError
from cmapi_server.helpers import run_cej_query, run_local_root_query
from cmapi_server.process_dispatchers.base import BaseDispatcher


# Seconds to wait for the local MariaDB connection in the plugin precheck.
PLUGINS_QUERY_CONNECT_TIMEOUT = 10

# Registry of MariaDB plugins that the install_es auto-upgrader does NOT
# handle. If any of these are ACTIVE on the local node the precheck aborts
# the upgrade and instructs the operator how to proceed manually.
#
# Keys are compared case-insensitively against PLUGIN_NAME as reported by
# information_schema.PLUGINS. Values are (package name, plugin library).
# Currently focused on external storage engines shipped as separate
# mariadb-plugin-* packages; extend as needed.
UNSUPPORTED_PLUGINS_AUTOUPGRADE: Dict[str, Tuple[str, str]] = {
    'SPIDER': ('mariadb-plugin-spider', 'ha_spider.so'),
    'CONNECT': ('mariadb-plugin-connect', 'ha_connect.so'),
    'SPHINX': ('mariadb-plugin-sphinx', 'ha_sphinx.so'),
    'OQGRAPH': ('mariadb-plugin-oqgraph', 'ha_oqgraph.so'),
    'MROONGA': ('mariadb-plugin-mroonga', 'ha_mroonga.so'),
    'ROCKSDB': ('mariadb-plugin-rocksdb', 'ha_rocksdb.so'),
    'S3': ('mariadb-plugin-s3', 'ha_s3.so'),
}


def get_plugin_upgrade_instructions(plugin_name: str) -> Optional[str]:
    """Return manual upgrade instructions for an unsupported plugin.

    :param plugin_name: PLUGIN_NAME from information_schema.PLUGINS
    :return: instructions string or None if the plugin is not in
             UNSUPPORTED_PLUGINS_AUTOUPGRADE
    """
    entry = UNSUPPORTED_PLUGINS_AUTOUPGRADE.get(plugin_name.upper())
    if entry is None:
        return None
    package, soname = entry
    return (
        f"UNINSTALL SONAME '{soname}'; stop MariaDB; upgrade the {package} "
        "package to a version matching the target ES release; start "
        f"MariaDB; INSTALL SONAME '{soname}'."
    )


class PreInstallManager:

    @staticmethod
    def check_gtid_strict_mode():
        """
        Check if gtid_strict_mode is enabled in MariaDB/MySQL configuration.
        Throw an error if gtid_strict_mode=1 is found.

        TODO: seems to be useless if set dynamically using
              SET GLOBAL gtid_strict_mode = 1;
              Better solution is to use query SELECT @@global.gtid_strict_mode;
              But need to investigate how to implement it if no crossengine
              user set, may be check it and fallback or just throw an error.
        """
        cmd: str = 'my_print_defaults --mysqld'
        success, cmd_output = BaseDispatcher.exec_command(cmd)
        if not success:
            if not cmd_output:
                logging.debug(
                    'my_print_defaults not found. Ensure gtid_strict_mode=0.'
                )
            else:
                logging.debug(
                    'my_print_defaults --mysqld command call returns an '
                    f'error: {cmd_output}. Ensure gtid_strict_mode=0.'
                )
        else:
            # Search for gtid_strict_mode or gtid-strict-mode patterns
            gtid_pattern = re.compile(r"gtid[-_]strict[-_]mode")
            strict_mode_lines = [
                line for line in cmd_output.splitlines()
                if gtid_pattern.search(line)
            ]
            if strict_mode_lines:
                # Check if any line shows gtid_strict_mode=1
                for line in strict_mode_lines:
                    line = line.strip()
                    if (
                        line == '--gtid_strict_mode=1' or
                        line == '--gtid_strict_mode=ON'
                    ):
                        message = (
                            'gtid strick mode is ON, need to be off before '
                            'upgrade/downgrade.'
                        )
                        logging.error(message)
                        raise CMAPIBasicError(message)

    @staticmethod
    def _get_active_plugins(
        config: str = DEFAULT_MCS_CONF_PATH,
    ) -> List[Tuple[str, str]]:
        """Return list of ACTIVE plugins on the local MariaDB node.

        Uses CrossEngineSupport credentials from Columnstore.xml (validated
        by the CEJ precheck that runs before this one). Only the local node
        is queried: Columnstore cluster nodes are expected to have an
        identical set of MariaDB plugins installed.

        :return: list of (PLUGIN_NAME, PLUGIN_TYPE) tuples
        :raises CMAPIBasicError: if the query cannot be executed
        """
        query = (
            "SELECT PLUGIN_NAME, PLUGIN_TYPE "
            "FROM information_schema.PLUGINS "
            "WHERE PLUGIN_STATUS='ACTIVE';"
        )
        try:
            success, output = run_cej_query(
                query, config, connect_timeout=PLUGINS_QUERY_CONNECT_TIMEOUT
            )
        except CEJError as exc:
            raise CMAPIBasicError(
                'Cannot detect installed MariaDB plugins: '
                'CrossEngineSupport credentials are missing or invalid. '
                f'Details: {exc}'
            ) from exc
        if not success:
            logging.error('Plugin precheck query failed: %s', output.strip())
            raise CMAPIBasicError(
                'Failed to query information_schema.PLUGINS on local '
                'MariaDB node. Ensure MariaDB is running and '
                'CrossEngineSupport credentials are valid before running '
                f'install_es. Details: {output.strip()}'
            )

        plugins: List[Tuple[str, str]] = []
        for line in output.splitlines():
            parts = line.split('\t')
            if len(parts) >= 2 and parts[0]:
                plugins.append((parts[0].strip(), parts[1].strip()))
        return plugins

    @staticmethod
    def check_installed_plugins(
        config: str = DEFAULT_MCS_CONF_PATH,
    ) -> None:
        """Detect ACTIVE plugins not supported by install_es auto-upgrade.

        Raises CMAPIBasicError listing every unsupported plugin along
        with per-plugin manual upgrade instructions. Bundled MariaDB
        engines (InnoDB, Aria, MyISAM, Columnstore, standard auth
        plugins, etc.) are ignored — only plugins present in
        UNSUPPORTED_PLUGINS_AUTOUPGRADE are reported.
        """
        active = PreInstallManager._get_active_plugins(config)
        detected: List[Tuple[str, str, str]] = []
        for name, ptype in active:
            instructions = get_plugin_upgrade_instructions(name)
            if instructions is not None:
                detected.append((name, ptype, instructions))

        if not detected:
            logging.info(
                'Plugin precheck: no unsupported plugins detected.'
            )
            return

        lines = [
            'Detected MariaDB plugins that install_es cannot upgrade '
            'automatically. Upgrade each of them manually, then re-run '
            'install_es:'
        ]
        for name, ptype, instructions in detected:
            lines.append(f'  - {name} ({ptype}): {instructions}')
        message = '\n'.join(lines)
        logging.error(message)
        raise CMAPIBasicError(message)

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
