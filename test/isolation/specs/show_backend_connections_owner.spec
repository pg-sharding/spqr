session s1
step s1_begin       { BEGIN; }
step s1_pin         { SET LOCAL __spqr__session_connections_pin TO on; }
step s1_scatter     { SELECT 1 /* __spqr__scatter_query: true */; }
step s1_commit      { COMMIT; }

session s2
step s2_show_owned  { SELECT * FROM __spqr__console_execute('SHOW backend_connections WHERE owner IS NOT NULL GROUP BY user') /* __spqr__preferred_engine: v2 */; }
step s2_show_idle   { SELECT * FROM __spqr__console_execute('SHOW backend_connections WHERE owner IS NULL GROUP BY user') /* __spqr__preferred_engine: v2 */; }

permutation s1_begin s1_pin s1_scatter s2_show_owned s1_commit s2_show_idle
