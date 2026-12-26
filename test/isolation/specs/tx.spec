setup
{
    CREATE DISTRIBUTION d1 COLUMN TYPES integer;
}

setup
{
    CREATE KEY RANGE krid1 FROM 0 ROUTE TO sh1;
}

teardown
{
    drop distribution all cascade;
}

session s1
step s1_begin    { BEGIN; }
step s1_read     { SHOW key_ranges; }
step s1_write    { RENAME KEY RANGE krid1 TO krid1_s1; }
step s1_commit   { COMMIT; }

session s2
step s2_begin    { BEGIN; }
step s2_read     { SHOW key_ranges; }
step s2_write    { RENAME KEY RANGE krid1 TO krid1_s2; }
step s2_commit   { COMMIT; }

permutation s1_begin s2_begin s1_read s2_read s1_write s2_write s1_read s2_read s1_commit s2_read s2_commit s1_read s2_read
permutation s1_read s2_read s1_begin s1_write s1_commit s1_read s2_read
