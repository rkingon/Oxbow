-- SQL insert, cancel and retry: the client's InsertAsync, CancelAsync and RetryAsync for one job, in the caller's
-- transaction, wake-ups included. They run with the caller's privileges, row-level security and triggers, so EXECUTE
-- lets no role do anything it couldn't already do to the job table. Tests hold each to the client's statements.

-- The client's defaults as if the args type declared none, except max_attempts, whose default is the client's
-- OxbowOptions.MaxAttempts. No unique key, sequence, batch or encryption: those are built in .NET.
CREATE FUNCTION {{schema}}.{{prefix}}job_insert(
    kind text,
    args jsonb,
    max_attempts integer,
    queue text DEFAULT 'default',
    priority integer DEFAULT 1,
    scheduled_at timestamptz DEFAULT NULL,
    tags text[] DEFAULT '{}',
    metadata jsonb DEFAULT '{}',
    partition_key text DEFAULT NULL)
RETURNS bigint
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_variable
DECLARE
    tag text;
    new_id bigint;
    new_state text;
    new_queue text;
BEGIN
    IF kind IS NULL OR kind ~ '^[[:space:]]*$' OR char_length(kind) >= 128 THEN
        RAISE EXCEPTION 'Job kind ''%'' must be 1 to 127 characters and not blank.', kind USING ERRCODE = 'invalid_parameter_value';
    END IF;
    -- An encrypted envelope is a JSON string, and SQL can't encrypt.
    IF jsonb_typeof(args) IS DISTINCT FROM 'object' THEN
        RAISE EXCEPTION 'Args must be a JSON object.' USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF max_attempts IS NULL OR max_attempts NOT BETWEEN 1 AND 32767 THEN
        RAISE EXCEPTION 'MaxAttempts must be between 1 and 32767.' USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF queue IS NULL OR queue ~ '^[[:space:]]*$' OR char_length(queue) >= 128 OR queue = '*' THEN
        RAISE EXCEPTION 'Queue name ''%'' must be 1 to 127 characters and not blank.', queue USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF priority IS NULL OR priority NOT BETWEEN 1 AND 4 THEN
        RAISE EXCEPTION 'Priority must be between 1 and 4.' USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF tags IS NULL OR array_ndims(tags) > 1 THEN
        RAISE EXCEPTION 'Tags must be a one-dimensional array.' USING ERRCODE = 'invalid_parameter_value';
    END IF;
    FOREACH tag IN ARRAY tags LOOP
        IF tag IS NULL OR char_length(tag) > 255 OR tag !~ E'^\\w[\\w\\-]+\\w$' THEN
            RAISE EXCEPTION E'Tag \'%\' must match ^\\w[\\w\\-]+\\w$ and be at most 255 characters.', tag USING ERRCODE = 'invalid_parameter_value';
        END IF;
    END LOOP;
    IF jsonb_typeof(metadata) IS DISTINCT FROM 'object' THEN
        RAISE EXCEPTION 'Metadata must be a JSON object.' USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF char_length(partition_key) NOT BETWEEN 1 AND 255 THEN
        RAISE EXCEPTION 'PartitionKey must be 1 to 255 characters; got %.', char_length(partition_key) USING ERRCODE = 'invalid_parameter_value';
    END IF;

    -- Classified by the clock at the call, as the client classifies by its clock when it prepares the insert.
    INSERT INTO {{schema}}.{{prefix}}job AS j (args, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags, partition_key)
    VALUES (
        args, kind, max_attempts, metadata, priority, queue, coalesce(scheduled_at, now()),
        CASE WHEN scheduled_at > clock_timestamp() THEN 'scheduled' ELSE 'available' END::{{schema}}.{{prefix}}job_state,
        tags::varchar(255)[], partition_key)
    RETURNING j.id, j.state::text, j.queue INTO new_id, new_state, new_queue;

    -- What was stored, which a trigger may have changed, or skipped (no row, no id).
    IF new_state = 'available' THEN
        PERFORM pg_notify('{{schema}}.{{prefix}}insert', json_build_object('queue', new_queue)::text);
    END IF;
    RETURN new_id;
END
$$;

-- What the job was: 'waiting' (now cancelled), 'running' (its producer cancels the attempt), 'finished' (left as it
-- was), or NULL for no such job, or one whose change a trigger skipped.
CREATE FUNCTION {{schema}}.{{prefix}}job_cancel(job_id bigint)
RETURNS text
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    found_job record;
    cancelled_queue text;
BEGIN
    SELECT j.state::text AS state, j.finalized_at, j.queue, j.sequence_key INTO found_job
    FROM {{schema}}.{{prefix}}job AS j
    WHERE j.id = job_id
    FOR NO KEY UPDATE;
    IF NOT FOUND THEN
        RETURN NULL;
    END IF;
    IF found_job.state IN ('cancelled', 'completed', 'discarded') OR found_job.finalized_at IS NOT NULL THEN
        RETURN 'finished';
    END IF;

    UPDATE {{schema}}.{{prefix}}job AS j
    SET state = CASE WHEN j.state = 'running' THEN j.state ELSE 'cancelled' END,
        finalized_at = CASE WHEN j.state = 'running' THEN j.finalized_at ELSE now() END,
        metadata = jsonb_set(j.metadata, '{cancel_attempted_at}', to_jsonb(now()), true)
    WHERE j.id = job_id
    RETURNING j.queue INTO cancelled_queue;
    -- A trigger skipped the change.
    IF cancelled_queue IS NULL THEN
        RETURN NULL;
    END IF;

    PERFORM pg_notify('{{schema}}.{{prefix}}control',
        json_build_object('action', 'cancel', 'job_id', job_id, 'queue', cancelled_queue)::text);
    IF found_job.state = 'running' THEN
        RETURN 'running';
    END IF;

    -- The client promotes the sequence's next job itself; from the caller's transaction, the leader does once it commits.
    IF found_job.sequence_key IS NOT NULL THEN
        PERFORM pg_notify('{{schema}}.{{prefix}}sequence', found_job.sequence_key);
    END IF;
    RETURN 'waiting';
END
$$;

-- 'retried', or why not: 'running', 'waiting' (available and due already), 'duplicate' (another live job holds its
-- unique key, where the client throws), 'spent' (at the smallint ceiling of attempts), or NULL for no such job, or one
-- whose change a trigger skipped.
CREATE FUNCTION {{schema}}.{{prefix}}job_retry(job_id bigint)
RETURNS text
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    found_job record;
    retried_state text;
    retried_queue text;
    conflict text;
BEGIN
    SELECT j.state::text AS state, j.scheduled_at, j.attempt, j.queue, j.sequence_key INTO found_job
    FROM {{schema}}.{{prefix}}job AS j
    WHERE j.id = job_id
    FOR NO KEY UPDATE;
    IF NOT FOUND THEN
        RETURN NULL;
    END IF;
    IF found_job.state = 'running' THEN
        RETURN 'running';
    END IF;
    -- An available job left as it is stays locked until the caller commits, and a fetch meanwhile skips it.
    IF found_job.state = 'available' AND (found_job.scheduled_at < now() OR found_job.attempt >= 32767) THEN
        PERFORM pg_notify('{{schema}}.{{prefix}}insert', json_build_object('queue', found_job.queue)::text);
    END IF;
    IF found_job.state = 'available' AND found_job.scheduled_at < now() THEN
        RETURN 'waiting';
    END IF;
    -- Its next fetch would overflow attempt.
    IF found_job.attempt >= 32767 THEN
        RETURN 'spent';
    END IF;

    BEGIN
        UPDATE {{schema}}.{{prefix}}job AS j
        SET state = CASE
                WHEN j.sequence_key IS NOT NULL AND j.state IN ('cancelled', 'completed', 'discarded', 'pending')
                THEN 'pending'::{{schema}}.{{prefix}}job_state
                ELSE 'available'::{{schema}}.{{prefix}}job_state
            END,
            max_attempts = greatest(j.max_attempts, j.attempt + 1),
            finalized_at = NULL,
            metadata = j.metadata - 'cancel_attempted_at',
            scheduled_at = now()
        WHERE j.id = job_id
        RETURNING j.state::text, j.queue INTO retried_state, retried_queue;
    EXCEPTION WHEN unique_violation THEN
        GET STACKED DIAGNOSTICS conflict = CONSTRAINT_NAME;
        -- Postgres truncates identifiers to 63 bytes; prefixes are ASCII.
        IF conflict = left('{{prefix}}job_unique_idx', 63) THEN
            RETURN 'duplicate';
        END IF;
        RAISE;
    END;

    -- What was stored, which a trigger may have changed, or skipped.
    IF retried_state IS NULL THEN
        RETURN NULL;
    END IF;
    IF retried_state = 'available' THEN
        PERFORM pg_notify('{{schema}}.{{prefix}}insert', json_build_object('queue', retried_queue)::text);
    ELSIF retried_state = 'pending' THEN
        PERFORM pg_notify('{{schema}}.{{prefix}}sequence', found_job.sequence_key);
    END IF;
    RETURN 'retried';
END
$$;

-- Postgres grants EXECUTE on a new function to PUBLIC.
REVOKE ALL ON FUNCTION {{schema}}.{{prefix}}job_insert(text, jsonb, integer, text, integer, timestamptz, text[], jsonb, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION {{schema}}.{{prefix}}job_cancel(bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION {{schema}}.{{prefix}}job_retry(bigint) FROM PUBLIC;

INSERT INTO {{schema}}.{{prefix}}migration (version) VALUES (4);
