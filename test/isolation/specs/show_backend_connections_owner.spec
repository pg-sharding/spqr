session s1
step s1_report      { SET __spqr__reply_notice TO on; }
step s1_begin       { BEGIN; }
step s1_pin         { SET LOCAL __spqr__session_connections_pin TO on; }
step s1_execute     { SELECT 1 /* __spqr__execute_on: sh1 */; }
step s1_commit      { COMMIT; }

session s2
step s2_show_owned  { SELECT * FROM __spqr__console_execute('SHOW backend_connections WHERE owner != '''' GROUP BY user') /* __spqr__preferred_engine: v2 */; }
step s2_show_idle   { SELECT * FROM __spqr__console_execute('SHOW backend_connections WHERE owner = '''' AND shard_key_name = ''sh1'' AND hostname = ''spqr_shard_1:6432'' GROUP BY user') /* __spqr__preferred_engine: v2 */; }

permutation s1_report s1_begin s1_pin s1_execute s2_show_owned s1_commit s2_show_idle
