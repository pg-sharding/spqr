Feature: Reference relation test
  Background:
    #
    # Make host "coordinator" take control
    #
    Given cluster environment is
    """
    COORDINATOR_CONFIG=/spqr/test/feature/conf/coordinator_three_shards.yaml
    ROUTER_CONFIG=/spqr/test/feature/conf/router_cluster_three_shards.yaml
    """
    Given cluster is up and running
    And host "coordinator2" is stopped
    And host "coordinator2" is started

    When I run SQL on host "coordinator"
    """
    REGISTER ROUTER r1 ADDRESS "[regress_router]:7000";
    """
    Then command return code should be "0"

  Scenario: Basic ref relation DML
    When I run SQL on host "coordinator"
    """
    CREATE REFERENCE TABLE t ON sh1, sh2;
    """
    Then command return code should be "0"

    When I execute SQL on host "router"
    """
    CREATE TABLE t(id int, name text);
    INSERT INTO t (id, name) VALUES(1, 'test1') /* __spqr__engine_v2: true */;
    INSERT INTO t (id, name) VALUES(2, 'test2') /* __spqr__engine_v2: true */;
    INSERT INTO t (id, name) VALUES(3, 'test3') /* __spqr__engine_v2: true */;
    """
    Then command return code should be "0"
    
    When I run SQL on host "router"
    """
    set __spqr__execute_on to sh1; 
    SELECT id, name FROM t ORDER BY id ;
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    [
        {
            "id": 1,
            "name": "test1"
        },
        {
            "id": 2,
            "name": "test2"
        },
        {
            "id": 3,
            "name": "test3"
        }
    ]
    """
    When I execute SQL on host "router"
    """
    UPDATE t SET id = id+1;
    """
    Then command return code should be "0"
    
    When I run SQL on host "router"
    """
    set __spqr__execute_on to sh1; 
    SELECT id, name FROM t ORDER BY id;
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    [
        {
            "id": 2,
            "name": "test1"
        },
        {
            "id": 3,
            "name": "test2"
        },
        {
            "id": 4,
            "name": "test3"
        }
    ]
    """

  Scenario: 2pc transaction happy path
    When I run SQL on host "coordinator"
    """
    CREATE REFERENCE TABLE test_table ON sh1, sh2;
    """
    Then command return code should be "0"

    When I execute SQL on host "router"
    """
    SET __spqr__engine_v2 TO on;
    create table test_table (id int primary key, dat varchar);
    """
    Then command return code should be "0"
    
    When I run SQL on host "router"
    """
    SET __spqr__commit_strategy TO '2pc';
    begin;
    insert into test_table (id, dat) values (1, 'd1');
    commit;
    """
    Then command return code should be "0"

    When I run SQL on host "router"
    """
    set __spqr__execute_on to sh2; 
    select id from test_table;
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    [ 
        {
            "id": 1
        }
    ]
    """

    When I run SQL on host "router"
    """
    set __spqr__execute_on to sh1; 
    select id from test_table;
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    [ 
        {
            "id": 1
        }
    ]
    """
 
  Scenario: 2pc transaction fails
    When I run SQL on host "coordinator"
    """
    CREATE REFERENCE TABLE test_table ON sh1, sh2;
    """
    Then command return code should be "0"

    When I execute SQL on host "router"
    """
    SET __spqr__engine_v2 TO on;
    create table test_table (id int primary key, dat varchar);
    """
    Then command return code should be "0"
    
    When I run SQL on host "router"
    """
    set __spqr__execute_on to sh1; 
    insert into test_table (id, dat) values (1, 'd1');
    """
    Then command return code should be "0"

    When I run SQL on host "router"
    """
    SET __spqr__commit_strategy TO '2pc';
    begin;
    insert into test_table (id, dat) values (1, 'd1') ;
    commit;
    """
    Then command return code should be "1"
    And SQL error on host "router" should match regexp
    """
    duplicate key value violates unique
    """

    When I run SQL on host "router"
    """
    set __spqr__execute_on to sh2; 
    select id from test_table;
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    [ ]
    """

    When I run SQL on host "router"
    """
    set __spqr__execute_on to sh1; 
    delete from test_table;
    """
    Then command return code should be "0"


  Scenario: create reference relation on create table
    When I execute SQL on host "router"
    """
    set __spqr__auto_distribution=REPLICATED;
    """
    Then command return code should be "0"

    When I execute SQL on host "router"
    """
    CREATE TABLE test (id int, name text);
    """
    Then command return code should be "0"

    When I run SQL on host "coordinator"
    """
    SHOW relations;
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    [
      {
        "relation_name": "test",
        "distribution_id": "REPLICATED",
        "distribution_key":"",
        "schema_name": "public"
      }
    ]
    """
  
  Scenario: Ref relation sync works
    When I run SQL on host "coordinator"
    """
    CREATE REFERENCE TABLE t ON sh1;
    """
    Then command return code should be "0"

    When I execute SQL on host "router"
    """
    CREATE TABLE t(id int, name text[]);
    """
    Then command return code should be "0"

    When I run SQL on host "shard1"
    """
    INSERT INTO t (id, name) VALUES(1, ARRAY[]::text[]);
    INSERT INTO t (id, name) VALUES(2, ARRAY[null]);
    INSERT INTO t (id, name) VALUES(3, ARRAY['one_value']);
    INSERT INTO t (id, name) VALUES(4, ARRAY['two', 'values']);
    """
    Then command return code should be "0"
    
    When I run SQL on host "coordinator"
    """
    SYNC REFERENCE TABLE t ON sh2;
    """
    Then command return code should be "0"

    When I run SQL on host "shard2"
    """
    SELECT * FROM t
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    [
        {
            "id": 1,
            "name": "{}"
        },
        {
            "id": 2,
            "name": "{NULL}"
        },
        {
            "id": 3,
            "name": "{one_value}"
        },
        {
            "id": 4,
            "name": "{two,values}"
        }
    ]
    """
  
    When I run SQL on host "shard1"
    """
    CREATE SCHEMA nsp1;
    CREATE TABLE nsp1.rr(id int);
    INSERT INTO nsp1.rr VALUES (42);
    """
    Then command return code should be "0"

    When I run SQL on host "shard2"
    """
    CREATE SCHEMA nsp1;
    CREATE TABLE nsp1.rr(id int);
    """
    Then command return code should be "0"

    When I run SQL on host "coordinator"
    """
    CREATE REFERENCE TABLE nsp1.rr ON sh1;
    SYNC REFERENCE TABLE nsp1.rr ON sh2;
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    [{"relation": "nsp1.rr", "shard": "sh2"}]
    """

    When I run SQL on host "shard2"
    """
    SELECT id FROM nsp1.rr;
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    [{"id": 42}]
    """

    When I run SQL on host "coordinator"
    """
    ALTER REFERENCE TABLE t STORAGE TO (sh1, sh2, sh3);
    """
    Then command return code should be "0"

    When I run SQL on host "shard3"
    """
    SELECT * FROM t
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    [
        {
            "id": 1,
            "name": "{}"
        },
        {
            "id": 2,
            "name": "{NULL}"
        },
        {
            "id": 3,
            "name": "{one_value}"
        },
        {
            "id": 4,
            "name": "{two,values}"
        }
    ]
    """
  
    When I run SQL on host "shard1"
    """
    SELECT name, enabled FROM spqr_metadata.spqr_global_settings WHERE name = 70
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    []
    """
    When I run SQL on host "shard1"
    """
    SELECT reloid FROM spqr_metadata.spqr_transferred_reference_relations
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    []
    """
    When I run SQL on host "shard2"
    """
    SELECT name, enabled FROM spqr_metadata.spqr_global_settings WHERE name = 70
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    []
    """
    When I run SQL on host "shard2"
    """
    SELECT reloid FROM spqr_metadata.spqr_transferred_reference_relations
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    []
    """

Scenario: Ref relation sync fails when reference relations are locked in spqrguard
    When I run SQL on host "coordinator"
    """
    CREATE REFERENCE TABLE t ON sh1;
    """
    Then command return code should be "0"

    When I execute SQL on host "router"
    """
    CREATE TABLE t(id int, name text[]);
    """
    Then command return code should be "0"

    When I run SQL on host "shard1"
    """
    INSERT INTO t (id, name) VALUES(1, ARRAY[]::text[]);
    INSERT INTO t (id, name) VALUES(2, ARRAY[null]);
    INSERT INTO t (id, name) VALUES(3, ARRAY['one_value']);
    INSERT INTO t (id, name) VALUES(4, ARRAY['two', 'values']);
    INSERT INTO spqr_metadata.spqr_global_settings (name, enabled) VALUES (70, true);
    """
    Then command return code should be "0"
    
    When I run SQL on host "coordinator"
    """
    SYNC REFERENCE TABLE t ON sh2;
    """
    Then command return code should be "1"
    And SQL error on host "coordinator" should match regexp
    """
    reference relations already locked
    """

Scenario: Dropping shard from reference relation metadata works
    When I run SQL on host "coordinator"
    """
    CREATE REFERENCE TABLE t ON sh1, sh2;
    """
    Then command return code should be "0"

    When I execute SQL on host "router"
    """
    CREATE TABLE t(id int);
    INSERT INTO t (id) VALUES(1);
    """
    
    When I run SQL on host "coordinator"
    """
    ALTER REFERENCE TABLE t STORAGE TO (sh1);
    """
    Then command return code should be "0"

    When I run SQL on host "coordinator"
    """
    SHOW reference_relations;
    """
    Then command return code should be "0"
    And SQL result should match json
    """
    [{
        "table_name": "t",
        "schema_name": "public",
        "schema_version": "1",
        "shards": "[sh1]"
    }]
    """

    When I execute SQL on host "router"
    """
    INSERT INTO t (id) VALUES (2);
    """
    Then command return code should be "0"
    When I run SQL on host "shard1"
    """
    SELECT * FROM t
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    [
        {
            "id": 1
        },
        {
            "id": 2
        }
    ]
    """
    When I run SQL on host "shard2"
    """
    SELECT * FROM t
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    [
        {
            "id": 1
        }
    ]
    """

    Scenario: Ref relations are locked on sync
    When I run SQL on host "coordinator"
    """
    CREATE REFERENCE TABLE t ON sh1;
    ATTACH CONTROL POINT copy_reference_relation_data_cp PANIC;
    """
    Then command return code should be "0"

    When I execute SQL on host "router"
    """
    CREATE TABLE t(id int, name text[]);
    """
    Then command return code should be "0"

    When I run SQL on host "shard1"
    """
    INSERT INTO t (id, name) VALUES(1, ARRAY[]::text[]);
    INSERT INTO t (id, name) VALUES(2, ARRAY[null]);
    INSERT INTO t (id, name) VALUES(3, ARRAY['one_value']);
    INSERT INTO t (id, name) VALUES(4, ARRAY['two', 'values']);
    """
    Then command return code should be "0"
    
    When I run SQL on host "coordinator"
    """
    SYNC REFERENCE TABLE t ON sh2;
    """
    Then command return code should be "1"
  
    When I run SQL on host "shard1"
    """
    SELECT name, enabled FROM spqr_metadata.spqr_global_settings WHERE name = 70
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    [{
        "name": 70,
        "enabled": true
    }]
    """
    When I run SQL on host "shard1"
    """
    SELECT (SELECT reloid FROM spqr_metadata.spqr_transferred_reference_relations) = 't'::regclass::oid as check;
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    [{
        "check": true
    }]
    """
    When I run SQL on host "shard2"
    """
    SELECT name, enabled FROM spqr_metadata.spqr_global_settings WHERE name = 70
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    []
    """
    When I run SQL on host "shard2"
    """
    SELECT reloid FROM spqr_metadata.spqr_transferred_reference_relations
    """
    Then command return code should be "0"
    And SQL result should match json_exactly
    """
    []
    """
    When I run SQL on host "router"
    """
    INSERT INTO t (id, name) VALUES(1, ARRAY['should fail']);
    """
    Then command return code should be "1"
    And SQL error on host "router" should match regexp
    """
    unable to modify SPQR reference relation within read-only transaction
    """

Scenario: Ref relation sync fails when table does not exist on destination shard
    When I run SQL on host "coordinator"
    """
    CREATE REFERENCE TABLE t ON sh1;
    """
    Then command return code should be "0"

    When I execute SQL on host "shard1"
    """
    CREATE TABLE t(id int, name text[]);
    """
    Then command return code should be "0"

    When I run SQL on host "shard1"
    """
    INSERT INTO t (id, name) VALUES(1, ARRAY[]::text[]);
    INSERT INTO t (id, name) VALUES(2, ARRAY[null]);
    INSERT INTO t (id, name) VALUES(3, ARRAY['one_value']);
    INSERT INTO t (id, name) VALUES(4, ARRAY['two', 'values']);
    """
    Then command return code should be "0"
    
    When I run SQL on host "coordinator"
    """
    SYNC REFERENCE TABLE t ON sh2;
    """
    Then command return code should be "1"
    And SQL error on host "coordinator" should match json_exactly
    """
    "ERROR: relation t does not exist on the destination shard (SQLSTATE SPQRT)"
    """

Scenario: Ref relation sync fails when table has constraints on not-yet-synced table
    When I run SQL on host "coordinator"
    """
    CREATE REFERENCE TABLE t ON sh1;
    CREATE REFERENCE TABLE t2 ON sh1;
    """
    Then command return code should be "0"

    When I execute SQL on host "router"
    """
    CREATE TABLE t(id int, data text);
    CREATE TABLE t2(id int PRIMARY KEY, data text);
    """
    Then command return code should be "0"

    When I run SQL on host "shard1"
    """
    ALTER TABLE t ADD CONSTRAINT asd FOREIGN KEY (id) REFERENCES t2 (id);
    INSERT INTO t2 (id, data) VALUES(1, 'a');
    INSERT INTO t2 (id, data) VALUES(2, 'a');
    INSERT INTO t2 (id, data) VALUES(3, 'a');
    INSERT INTO t (id, data) VALUES(1, 'a');
    """
    Then command return code should be "0"

    When I run SQL on host "shard2"
    """
    ALTER TABLE t ADD CONSTRAINT asd FOREIGN KEY (id) REFERENCES t2 (id);
    """
    Then command return code should be "0"
    
    When I run SQL on host "coordinator"
    """
    SYNC REFERENCE TABLE t ON sh2;
    """
    Then command return code should be "1"
    And SQL error on host "coordinator" should match regexp
    """
    found non.deferrable constraint or constraint referencing replicated relation not on shard: ..asd..
    """

Scenario: Ref relation sync fails when table has constraints on not-yet-synced table
    When I run SQL on host "coordinator"
    """
    CREATE REFERENCE TABLE t ON sh1;
    CREATE REFERENCE TABLE t2 ON sh1;
    """
    Then command return code should be "0"

    When I execute SQL on host "router"
    """
    CREATE TABLE t(id int, data text);
    CREATE TABLE t2(id int PRIMARY KEY, data text);
    """
    Then command return code should be "0"

    When I run SQL on host "shard1"
    """
    ALTER TABLE t ADD CONSTRAINT asd FOREIGN KEY (id) REFERENCES t2 (id);
    INSERT INTO t2 (id, data) VALUES(1, 'a');
    INSERT INTO t2 (id, data) VALUES(2, 'a');
    INSERT INTO t2 (id, data) VALUES(3, 'a');
    INSERT INTO t (id, data) VALUES(1, 'a');
    """
    Then command return code should be "0"

    When I run SQL on host "shard2"
    """
    ALTER TABLE t ADD CONSTRAINT asd FOREIGN KEY (id) REFERENCES t2 (id);
    """
    Then command return code should be "0"
    
    When I run SQL on host "coordinator"
    """
    SYNC REFERENCE TABLE t2 ON sh2;
    """
    Then command return code should be "0"
    When I run SQL on host "coordinator"
    """
    SYNC REFERENCE TABLE t ON sh2;
    """
    Then command return code should be "0"
