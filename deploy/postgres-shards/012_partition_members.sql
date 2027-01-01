-- SPDX-License-Identifier: AGPL-3.0-only
BEGIN;
-- A partition can outlive many activations of the same key. Never give the
-- partition's write ticket to a member. Lock the parent before any member row.
CREATE TABLE parrot_shard.partition_member (
    directory_group text COLLATE "C" NOT NULL,
    resource text COLLATE "C" NOT NULL,
    entity_key text COLLATE "C" NOT NULL CHECK (octet_length(entity_key) BETWEEN 1 AND 512),
    parent_ticket uuid NOT NULL,
    member_ticket uuid NOT NULL,
    PRIMARY KEY (directory_group, resource, entity_key),
    FOREIGN KEY (directory_group, resource)
        REFERENCES parrot_shard.authority(directory_group, resource)
);

CREATE FUNCTION parrot_shard.clear_partition_members()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    DELETE FROM parrot_shard.partition_member
        WHERE directory_group = OLD.directory_group AND resource = OLD.resource;
    RETURN NEW;
END;
$$;
CREATE TRIGGER clear_partition_members AFTER UPDATE OF ticket ON parrot_shard.authority
    FOR EACH ROW WHEN (OLD.ticket IS DISTINCT FROM NEW.ticket)
    EXECUTE FUNCTION parrot_shard.clear_partition_members();

CREATE FUNCTION parrot_shard.activate_member(g text, r text, epoch numeric, node text,
    k text, proposed uuid)
RETURNS uuid LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE parent uuid;
BEGIN
    IF current_setting('synchronous_commit') <> 'on' OR current_setting('fsync') <> 'on'
        OR proposed IS NULL THEN
        RAISE EXCEPTION 'invalid member activation' USING ERRCODE = '55000';
    END IF;
    SELECT ticket INTO parent FROM parrot_shard.authority
        WHERE directory_group = g AND resource = r AND generation = epoch AND holder = node
        FOR SHARE;
    IF parent IS NULL THEN
        parent := parrot_shard.install(g, r, epoch, node, gen_random_uuid());
    END IF;
    INSERT INTO parrot_shard.partition_member VALUES (g, r, k, parent, proposed)
    ON CONFLICT (directory_group, resource, entity_key) DO UPDATE
        SET parent_ticket = excluded.parent_ticket, member_ticket = excluded.member_ticket;
    RETURN proposed;
END;
$$;

CREATE FUNCTION parrot_shard.retire_member(g text, r text, k text, presented uuid)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    IF current_setting('synchronous_commit') <> 'on' OR current_setting('fsync') <> 'on'
        OR presented IS NULL THEN
        RAISE EXCEPTION 'invalid member retirement' USING ERRCODE = '55000';
    END IF;
    PERFORM 1 FROM parrot_shard.authority
        WHERE directory_group = g AND resource = r FOR SHARE;
    DELETE FROM parrot_shard.partition_member WHERE directory_group = g AND resource = r
        AND entity_key = k AND member_ticket = presented;
END;
$$;

-- The business transaction retains both locks through its commit. Retiring a
-- sibling can proceed while this member is writing.
CREATE FUNCTION parrot_shard.require_member(g text, r text, k text, presented uuid)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE parent uuid;
BEGIN
    SELECT ticket INTO parent FROM parrot_shard.authority
        WHERE directory_group = g AND resource = r FOR SHARE;
    PERFORM 1 FROM parrot_shard.partition_member WHERE directory_group = g AND resource = r
        AND entity_key = k AND parent_ticket = parent AND member_ticket = presented FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'stale partition member' USING ERRCODE = '55000';
    END IF;
END;
$$;

REVOKE ALL ON parrot_shard.partition_member FROM PUBLIC;
REVOKE ALL ON FUNCTION parrot_shard.clear_partition_members(),
    parrot_shard.activate_member(text,text,numeric,text,text,uuid),
    parrot_shard.retire_member(text,text,text,uuid),
    parrot_shard.require_member(text,text,text,uuid) FROM PUBLIC;
COMMIT;
