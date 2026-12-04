Feature: Config reloading works
  @pure_pg
  Scenario: Backend auth works
    Given cluster environment is
    """
    ROUTER_CONFIG=/spqr/test/feature/conf/router_with_incorrect_password.yaml
    """
    Given cluster is up and running
    When I execute SQL on host "shard1"
    """
    CREATE ROLE regress2 LOGIN PASSWORD '12345678';
    """
    And I run SQL on host "shard1"
    """
    SHOW hba_file;
    """
    Then we save response row "0" column "hba_file"
    When I write file {{.hba_file}} on host "shard1"
    """
    local all all trust
    host all regress2 all password
    host all all all trust
    host replication all all trust
    """
    And I reload configuration on host "shard1"

    When I run command on host "router"
    """
    psql -h localhost -p 6432 -U regress2 -d regress -c 'SELECT 1' 2>&1
    """
    Then command return code should be "2"
    And command output should match regexp
    """
    password authentication failed for user "regress2"
    """
    When I replace "(?m)^([ \t]+password: )12345679$" in router configuration on host "router"
    """
    ${1}12345678
    """
    And I reload configuration on host "router"
    When I run SQL on host "router" as user "regress2"
    """
    SELECT 1
    """
    Then command return code should be "0"
    And SQL result should match regexp
    """
    1
    """

  @pure_pg
  Scenario: Show notice messages reload works
    Given cluster environment is
    """
    ROUTER_CONFIG=/spqr/test/feature/conf/router_with_incorrect_password.yaml
    """
    Given cluster is up and running
    When I run command on host "router"
    """
    psql -h localhost -p 6432 -U regress -d regress -c "SELECT 1 /* __spqr__execute_on: sh1 */" 2>&1
    """
    Then command return code should be "0"
    And command output should match regexp
    """
    NOTICE:.*send query to shard\(s\) : sh1
    """
    When I replace "(?m)^show_notice_messages: true$" in router configuration on host "router"
    """
    show_notice_messages: false
    """
    And I reload configuration on host "router"
    When I run command on host "router"
    """
    psql -h localhost -p 6432 -U regress -d regress -c "SELECT 1 /* __spqr__execute_on: sh1 */" 2>&1
    """
    Then command return code should be "0"
    And command output should not match regexp
    """
    NOTICE:.*send query to shard\(s\) : sh1
    """

  @pure_pg
  Scenario: Backend auth works with overwritten user in auth rules
    Given cluster environment is
    """
    ROUTER_CONFIG=/spqr/test/feature/conf/router_with_auth_rules.yaml
    """
    Given cluster is up and running
    When I execute SQL on host "shard1"
    """
    CREATE ROLE regress2 LOGIN PASSWORD '12345678';
    """
    And I run SQL on host "shard1"
    """
    SHOW hba_file;
    """
    Then we save response row "0" column "hba_file"
    When I write file {{.hba_file}} on host "shard1"
    """
    local all all trust
    host all regress2 all password
    host all all all trust
    host replication all all trust
    """
    And I reload configuration on host "shard1"

    When I run SQL on host "router" as user "regress3"
    """
    SELECT 1 /* __spqr__execute_on: sh1 */
    """
    Then command return code should be "0"
    And SQL result should match regexp
    """
    1
    """

  @pure_pg
  Scenario: Maintain params persists across reload
    Given cluster environment is
    """
    ROUTER_CONFIG=/spqr/test/feature/conf/router_with_autoconf.yaml
    """
    Given cluster is up and running
    When I run SQL on host "router"
    """
    SHOW __spqr__maintain_params;
    """
    Then SQL result should match json_exactly
    """
    [{"maintain params": "false"}]
    """
    When I execute SQL on host "router-admin"
    """
    ALTER SYSTEM SET __spqr__maintain_params = 'on';
    """
    And I reload configuration on host "router"
    And I run command on host "router"
    """
    timeout 5s sh -c 'until grep -Fq "executed autoconf" "$ROUTER_LOG"; do sleep 0.1; done'
    """
    Then command return code should be "0"
    When I run SQL on host "router"
    """
    SHOW __spqr__maintain_params;
    """
    Then SQL result should match json_exactly
    """
    [{"maintain params": "true"}]
    """

  @pure_pg
  Scenario: Default target session attrs reload works
    Given cluster is up and running
    When I run command on host "router"
    """
    psql -XAt -h localhost -p 6432 -U regress -d regress -c 'SHOW __spqr__target_session_attrs'
    """
    Then command return code should be "0"
    And command output should match regexp
    """
    (?m)^smart-read-write$
    """
    When I replace "(?m)^query_routing:$" in router configuration on host "router"
    """
    query_routing:
      default_target_session_attrs: read-only
    """
    And I reload configuration on host "router"
    And I run command on host "router"
    """
    psql -XAt -h localhost -p 6432 -U regress -d regress -c 'SHOW __spqr__target_session_attrs'
    """
    Then command return code should be "0"
    And command output should match regexp
    """
    (?m)^read-only$
    """

  @pure_pg
  Scenario: Frontend rules reload works
    Given cluster environment is
    """
    ROUTER_CONFIG=/spqr/test/feature/conf/router_with_incorrect_password.yaml
    """
    Given cluster is up and running
    When I run SQL on host "shard1"
    """
    CREATE ROLE regress2 LOGIN PASSWORD '12345679';
    """
    Then command return code should be "0"
    When I run command on host "router"
    """
    psql -X -h localhost -p 6432 -U regress2 -d regress -c 'SELECT 1' 2>&1
    """
    Then command return code should be "0"
    When I replace "(?m)^(    usr: regress2\n    pool_default: false\n    pool_mode: TRANSACTION\n    auth_rule:\n      auth_method: )ok$" in router configuration on host "router"
    """
    ${1}notok
    """
    And I reload configuration on host "router"
    And I run command on host "router"
    """
    psql -X -h localhost -p 6432 -U regress2 -d regress -c 'SELECT 1' 2>&1
    """
    Then command return code should be "2"
    And command output should match regexp
    """
    user regress2 regress blocked
    """
    When I replace "(?m)^([ \t]+auth_method: )notok$" in router configuration on host "router"
    """
    ${1}ok
    """
    And I reload configuration on host "router"
    And I run command on host "router"
    """
    psql -X -h localhost -p 6432 -U regress2 -d regress -c 'SELECT 1' 2>&1
    """
    Then command return code should be "0"

  @pure_pg
  Scenario: Log filename reload works
    Given cluster is up and running
    When I replace "(?m)^log_level: debug$" in router configuration on host "router"
    """
    log_level: debug
    log_filename: /tmp/spqr-reloaded.log
    """
    And I reload configuration on host "router"
    And I run SQL on host "router"
    """
    SELECT 1 AS reload_log_marker;
    """
    Then command return code should be "0"
    When I run command on host "router"
    """
    timeout 5s sh -c 'until grep -Fq "SELECT 1 AS reload_log_marker" /tmp/spqr-reloaded.log; do sleep 0.1; done'
    """
    Then command return code should be "0"
