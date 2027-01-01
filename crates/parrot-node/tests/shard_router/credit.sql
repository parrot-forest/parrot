-- SPDX-License-Identifier: AGPL-3.0-only
BEGIN;
CREATE ROLE shard_host LOGIN;
CREATE ROLE shard_business_user LOGIN;
CREATE ROLE shard_logic;
GRANT USAGE ON SCHEMA parrot_shard TO shard_host,shard_logic;
GRANT EXECUTE ON FUNCTION parrot_shard.install(text,text,numeric,text,uuid) TO shard_host;
GRANT EXECUTE ON FUNCTION parrot_shard.activate_member(text,text,numeric,text,text,uuid),
    parrot_shard.retire_member(text,text,text,uuid) TO shard_host;
GRANT USAGE ON SCHEMA parrot_shard TO shard_business_user;
GRANT EXECUTE ON FUNCTION parrot_shard.require_member(text,text,text,uuid) TO shard_business_user;
GRANT EXECUTE ON FUNCTION parrot_shard.create_member_route(parrot_shard.route_proof,bytea) TO shard_host;
GRANT EXECUTE ON FUNCTION
    parrot_shard.accept_operation(parrot_shard.route_proof,bytea,text,text,bytea,timestamptz,bigint,bigint),
    parrot_shard.claim_operation(parrot_shard.route_proof,bytea,integer),
    parrot_shard.complete_operation(parrot_shard.route_proof,bytea,bigint,bigint,bigint,bytea,bytea)
    TO shard_business_user;
GRANT EXECUTE ON FUNCTION parrot_shard.heartbeat(text,text,text), parrot_shard.host_pulse(text,text,text) TO shard_host;
GRANT EXECUTE ON FUNCTION parrot_shard.require_current(text,text,uuid) TO shard_logic;
CREATE SCHEMA shard_business AUTHORIZATION shard_logic;
SET LOCAL ROLE shard_logic;
CREATE TABLE shard_business.account (resource text COLLATE "C" PRIMARY KEY, balance bigint NOT NULL);
CREATE TABLE shard_business.member_total (entity text COLLATE "C" PRIMARY KEY, total bigint NOT NULL);
GRANT SELECT, INSERT, UPDATE ON shard_business.member_total TO shard_business_user;
CREATE FUNCTION shard_business.credit(g text,r text,t uuid,delta bigint) RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE total bigint;
BEGIN
    IF g IS DISTINCT FROM 'router-process' THEN RAISE EXCEPTION 'wrong authority'; END IF;
    PERFORM parrot_shard.require_current(g,r,t);
    INSERT INTO shard_business.account AS a VALUES(r,delta)
        ON CONFLICT(resource) DO UPDATE SET balance=a.balance+delta RETURNING balance INTO total;
    RETURN total;
END;
$$;
REVOKE ALL ON FUNCTION shard_business.credit(text,text,uuid,bigint) FROM PUBLIC;
GRANT USAGE ON SCHEMA shard_business TO shard_business_user;
GRANT EXECUTE ON FUNCTION shard_business.credit(text,text,uuid,bigint) TO shard_business_user;
COMMIT;
