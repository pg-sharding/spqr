Feature: spqr-dump test
  Background:
    #
    # Make host "coordinator" take control
    #
    Given cluster is up and running
    And host "coordinator2" is stopped
    And host "coordinator2" is started

    When I run SQL on host "coordinator"
    """
    REGISTER ROUTER r1 ADDRESS "[regress_router]:7000";
    """
    Then command return code should be "0"

  Scenario: dump via GRPC works
    When I run SQL on host "coordinator"
    """
    CREATE DISTRIBUTION ds1 COLUMN TYPES integer;
    CREATE KEY RANGE krid2 FROM 11 ROUTE TO sh2 FOR DISTRIBUTION ds1;
    CREATE KEY RANGE krid1 FROM 0 ROUTE TO sh1 FOR DISTRIBUTION ds1;
    ALTER DISTRIBUTION ds1 ATTACH RELATION test DISTRIBUTION KEY id;
    """
    Then command return code should be "0"
    
    When I run command on host "router"
    """
    /spqr/spqr-dump dump -e regress_router:7000
    """
    Then command return code should be "0"
    And command output should match regexp
    """
    CREATE DISTRIBUTION ds1 COLUMN TYPES integer;
    ALTER DISTRIBUTION ds1 ATTACH RELATION test DISTRIBUTION KEY id;
    CREATE KEY RANGE krid2 FROM 11 ROUTE TO sh2 FOR DISTRIBUTION ds1;
    CREATE KEY RANGE krid1 FROM 0 ROUTE TO sh1 FOR DISTRIBUTION ds1;
    """

  Scenario: dump via GRPC works with multidimensional distribution key
    When I run SQL on host "coordinator"
    """
    CREATE DISTRIBUTION ds1 COLUMN TYPES integer, varchar;
    CREATE KEY RANGE krid2 FROM 11,'b' ROUTE TO sh2 FOR DISTRIBUTION ds1;
    CREATE KEY RANGE krid1 FROM 0,'a' ROUTE TO sh1 FOR DISTRIBUTION ds1;
    ALTER DISTRIBUTION ds1 ATTACH RELATION test DISTRIBUTION KEY id, id_2;
    """
    Then command return code should be "0"

    When I run command on host "router"
    """
    /spqr/spqr-dump dump -e regress_router:7000
    """
    Then command return code should be "0"
    And command output should match regexp
    """
    CREATE DISTRIBUTION ds1 COLUMN TYPES integer, varchar;
    ALTER DISTRIBUTION ds1 ATTACH RELATION test DISTRIBUTION KEY id, id_2;
    CREATE KEY RANGE krid2 FROM 11,'b' ROUTE TO sh2 FOR DISTRIBUTION ds1;
    CREATE KEY RANGE krid1 FROM 0,'a' ROUTE TO sh1 FOR DISTRIBUTION ds1;
    """

  Scenario: dump via GRPC works with hashed distribution key
    When I run SQL on host "coordinator"
    """
    CREATE DISTRIBUTION ds1 COLUMN TYPES integer hash;
    CREATE DISTRIBUTION ds2 COLUMN TYPES uuid hash;
    CREATE DISTRIBUTION ds3 COLUMN TYPES integer hash;
    CREATE KEY RANGE krid2 FROM 11 ROUTE TO sh2 FOR DISTRIBUTION ds1;
    CREATE KEY RANGE krid1 FROM 0 ROUTE TO sh1 FOR DISTRIBUTION ds1;
    ALTER DISTRIBUTION ds1 ATTACH RELATION test DISTRIBUTION KEY id HASH FUNCTION murmur;
    CREATE RELATION test_uuid (id HASH MURMUR) FOR DISTRIBUTION ds2;
    ALTER DISTRIBUTION ds3 ATTACH RELATION test_int_hash DISTRIBUTION KEY id HASH FUNCTION murmur;
    """
    Then command return code should be "0"

    When I run command on host "router"
    """
    /spqr/spqr-dump dump -e regress_router:7000
    """
    Then command return code should be "0"
    And command output should match regexp
    """
    CREATE DISTRIBUTION ds1 COLUMN TYPES uinteger;
    ALTER DISTRIBUTION ds1 ATTACH RELATION test DISTRIBUTION KEY id HASH FUNCTION murmur;
    CREATE DISTRIBUTION ds2 COLUMN TYPES uuid hash;
    ALTER DISTRIBUTION ds2 ATTACH RELATION test_uuid DISTRIBUTION KEY id HASH FUNCTION murmur;
    CREATE DISTRIBUTION ds3 COLUMN TYPES integer hash;
    ALTER DISTRIBUTION ds3 ATTACH RELATION test_int_hash DISTRIBUTION KEY id HASH FUNCTION murmur;
    CREATE KEY RANGE krid2 FROM 11 ROUTE TO sh2 FOR DISTRIBUTION ds1;
    CREATE KEY RANGE krid1 FROM 0 ROUTE TO sh1 FOR DISTRIBUTION ds1;
    """

  Scenario: dump via GRPC works with multiple distributions
    When I run SQL on host "coordinator"
    """
    CREATE DISTRIBUTION ds1 COLUMN TYPES integer;
    CREATE DISTRIBUTION ds2 COLUMN TYPES integer;
    CREATE KEY RANGE kr3 FROM 100 ROUTE TO sh2 FOR DISTRIBUTION ds1;
    CREATE KEY RANGE kr2 FROM 50 ROUTE TO sh2 FOR DISTRIBUTION ds1;
    CREATE KEY RANGE kr1 FROM 0 ROUTE TO sh1 FOR DISTRIBUTION ds1;
    CREATE KEY RANGE kr6 FROM 150 ROUTE TO sh2 FOR DISTRIBUTION ds2;
    CREATE KEY RANGE kr5 FROM 75 ROUTE TO sh2 FOR DISTRIBUTION ds2;
    CREATE KEY RANGE kr4 FROM 10 ROUTE TO sh1 FOR DISTRIBUTION ds2;
    ALTER DISTRIBUTION ds1 ATTACH RELATION test DISTRIBUTION KEY id;
    ALTER DISTRIBUTION ds2 ATTACH RELATION test2 DISTRIBUTION KEY id2;
    """
    Then command return code should be "0"

    When I run command on host "router"
    """
    /spqr/spqr-dump dump -e regress_router:7000
    """
    Then command return code should be "0"
    And command output should match regexp
    """
    CREATE DISTRIBUTION .* COLUMN TYPES integer;
    ALTER DISTRIBUTION .* ATTACH RELATION .* DISTRIBUTION KEY .*;
    CREATE DISTRIBUTION .* COLUMN TYPES integer;
    ALTER DISTRIBUTION .* ATTACH RELATION .* DISTRIBUTION KEY .*;
    CREATE KEY RANGE .* FROM .* ROUTE TO .* FOR DISTRIBUTION .*;
    CREATE KEY RANGE .* FROM .* ROUTE TO .* FOR DISTRIBUTION .*;
    CREATE KEY RANGE .* FROM .* ROUTE TO .* FOR DISTRIBUTION .*;
    CREATE KEY RANGE .* FROM .* ROUTE TO .* FOR DISTRIBUTION .*;
    CREATE KEY RANGE .* FROM .* ROUTE TO .* FOR DISTRIBUTION .*;
    """
    And command output should match regexp
    """
    CREATE DISTRIBUTION ds1 COLUMN TYPES integer;
    ALTER DISTRIBUTION ds1 ATTACH RELATION test DISTRIBUTION KEY id;
    """
    And command output should match regexp
    """
    CREATE DISTRIBUTION ds2 COLUMN TYPES integer;
    ALTER DISTRIBUTION ds2 ATTACH RELATION test2 DISTRIBUTION KEY id2;
    """
    And command output should match regexp
    """
    CREATE KEY RANGE kr3 FROM 100 ROUTE TO sh2 FOR DISTRIBUTION ds1;
    CREATE KEY RANGE kr2 FROM 50 ROUTE TO sh2 FOR DISTRIBUTION ds1;
    CREATE KEY RANGE kr1 FROM 0 ROUTE TO sh1 FOR DISTRIBUTION ds1;
    """
    And command output should match regexp
    """
    CREATE KEY RANGE kr6 FROM 150 ROUTE TO sh2 FOR DISTRIBUTION ds2;
    CREATE KEY RANGE kr5 FROM 75 ROUTE TO sh2 FOR DISTRIBUTION ds2;
    CREATE KEY RANGE kr4 FROM 10 ROUTE TO sh1 FOR DISTRIBUTION ds2;
    """

  Scenario: dump via GRPC works with reference tables
    When I run SQL on host "coordinator"
    """
    CREATE REFERENCE TABLE "ref_t" AUTO INCREMENT "id" START 10 ON sh1, sh2 ;
    CREATE REFERENCE TABLE "schema"."ref_schema" ON sh1;
    CREATE REFERENCE TABLE ref_multi_increment AUTO INCREMENT id, id2;
    """
    Then command return code should be "0"
    
    When I run command on host "router"
    """
    /spqr/spqr-dump dump -e regress_router:7000
    """
    Then command return code should be "0"
    And command output should match regexp
    """
    CREATE REFERENCE RELATION "ref_multi_increment" AUTO INCREMENT ("id2", "id"|"id", "id2") ON SHARDS sh1, sh2;
    """
    And command output should match regexp
    """
    CREATE REFERENCE RELATION "schema"\."ref_schema"  ON SHARDS sh1;
    """
    And command output should match regexp
    """
    CREATE REFERENCE RELATION "ref_t" AUTO INCREMENT "id" ON SHARDS sh1, sh2;
    """
