SHOW clients (client_id, user, dbname, server_id, router_address, is_alive, wait_event_type, wait_event);
SHOW clients (client_id, user, dbname, server_id, router_address, is_alive, wait_event_type, wait_event) WHERE server_id = spqr_shard_1:6432;
SHOW clients (client_id, user, dbname, server_id, router_address, is_alive, wait_event_type, wait_event) WHERE server_id = nonexistent:6432 OR dbname = regress;
