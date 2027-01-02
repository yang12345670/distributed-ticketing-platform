#!/usr/bin/env bash
# Runs after all servers accept SQL. Only a fresh, empty group can bootstrap
# automatically. Restarting an existing, fully stopped group requires a
# deliberate choice of the most advanced member.
set -euo pipefail
members=(mysql-1 mysql-2 mysql-3)
sql() {
  mysql --connect-timeout=4 --protocol=TCP -u root -h "$1" -NBr -e "$2"
}
state() {
  sql "$1" "SELECT MEMBER_STATE FROM performance_schema.replication_group_members WHERE MEMBER_ID=@@server_uuid OR MEMBER_ID=''"
}
wait_online() {
  local member=$1
  for _ in {1..100}; do
    if [[ $(state "$member") == ONLINE ]]; then return; fi
    sleep 1
  done
  echo "Timed out waiting for $member to join the MySQL group" >&2
  exit 1
}
online=0
fresh=1
for member in "${members[@]}"; do
  status=$(state "$member")
  case "$status" in
    ONLINE) online=$((online+1)) ;;
    OFFLINE) ;;
    *) echo "$member is $status. Wait for MySQL recovery before starting the group." >&2; exit 1 ;;
  esac
  gtid=$(sql "$member" 'SELECT @@GLOBAL.gtid_executed')
  if [[ -n "$gtid" ]]; then fresh=0; fi
done

if [[ $online == 0 ]]; then
  if [[ $fresh == 1 ]]; then
    seed=mysql-1
    for member in "${members[@]}"; do
      sql "$member" "SET SESSION sql_log_bin=0;
        SET GLOBAL super_read_only=OFF;
        CREATE USER IF NOT EXISTS 'recovery'@'%' IDENTIFIED BY 'local-group-recovery';
        GRANT REPLICATION SLAVE,CONNECTION_ADMIN ON *.* TO 'recovery'@'%';
        CHANGE REPLICATION SOURCE TO SOURCE_USER='recovery', SOURCE_PASSWORD='local-group-recovery'
          FOR CHANNEL 'group_replication_recovery';
        SET PERSIST group_replication_recovery_get_public_key=ON;
        SET GLOBAL super_read_only=ON"
    done
  else
    seed=${MYSQL_BOOTSTRAP_MEMBER:-}
    case "$seed" in
      mysql-1|mysql-2|mysql-3) ;;
      *) echo "All existing members are offline. Follow the complete outage procedure in deploy/ha/README.md." >&2; exit 1 ;;
    esac
    # Include transactions already certified but waiting to be applied.
    history="CONCAT_WS(',',NULLIF(@@GLOBAL.gtid_executed,''),(SELECT NULLIF(received_transaction_set,'')
      FROM performance_schema.replication_connection_status WHERE channel_name='group_replication_applier'))"
    candidate=$(sql "$seed" "SELECT $history")
    for member in "${members[@]}"; do
      gtid=$(sql "$member" "SELECT $history")
      if [[ $(sql "$seed" "SELECT GTID_SUBSET('$gtid','$candidate')") != 1 ]]; then
        echo "$seed is missing transactions from $member" >&2
        exit 1
      fi
    done
  fi
  echo "Bootstrapping MySQL group on $seed"
  trap 'sql "$seed" "SET GLOBAL group_replication_bootstrap_group=OFF"' EXIT
  sql "$seed" 'SET GLOBAL group_replication_bootstrap_group=ON; START GROUP_REPLICATION; SET GLOBAL group_replication_bootstrap_group=OFF'
  trap - EXIT
  wait_online "$seed"
fi

for member in "${members[@]}"; do
  if [[ $(state "$member") == OFFLINE ]]; then
    sql "$member" 'START GROUP_REPLICATION'
  fi
  wait_online "$member"
  sql "$member" 'SET PERSIST_ONLY group_replication_start_on_boot=ON'
done
primary=$(sql mysql-1 "SELECT MEMBER_HOST FROM performance_schema.replication_group_members WHERE MEMBER_STATE='ONLINE' AND MEMBER_ROLE='PRIMARY'")
if [[ $fresh == 1 ]]; then
  sql "$primary" "CREATE DATABASE IF NOT EXISTS ticket;
    CREATE USER IF NOT EXISTS 'ticket'@'%' IDENTIFIED BY 'ticket';
    GRANT ALL ON ticket.* TO 'ticket'@'%';
    GRANT SELECT ON performance_schema.replication_group_members TO 'ticket'@'%'"
fi
echo "MySQL group online with primary $primary"
