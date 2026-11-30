-- Keep the last value for each selected key as raw JSON. As in
-- queue_match_clauses, validate and tokenize without decoding unrelated values.
CREATE FUNCTION queue_session_json_fields(doc text, fields text[]) RETURNS text[]
LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE AS $$
DECLARE
    token text;
    depth integer := 0;
    expecting_field boolean := false;
    field_index integer;
    raw_parts text[] := '{}';
    raw_fields text[] := array_fill(NULL::text, ARRAY[cardinality(fields)]);
BEGIN
    IF json_typeof(doc::json) <> 'object' THEN
        RETURN raw_fields;
    END IF;

    FOR token IN
        SELECT part[1] FROM regexp_matches(
            doc, $tokens$"(?:[^"\\]|\\.)*"|[{}\[\],:]|[^[:space:]{}\[\],:"]+$tokens$, 'g'
        ) AS part
    LOOP
        IF depth = 1 AND token IN (',', '}') THEN
            IF field_index IS NOT NULL THEN
                raw_fields[field_index] := array_to_string(raw_parts, '');
            END IF;
            field_index := NULL;
            raw_parts := '{}';
            expecting_field := token = ',';
        ELSIF depth = 1 AND expecting_field THEN
            BEGIN
                field_index := array_position(fields, token::jsonb #>> '{}');
            EXCEPTION WHEN untranslatable_character OR invalid_text_representation THEN
                -- An undecodable key cannot match any selected key.
                field_index := NULL;
            END;
            expecting_field := false;
        ELSIF depth = 1 AND token = ':' THEN
            CONTINUE;
        ELSIF field_index IS NOT NULL THEN
            raw_parts := array_append(raw_parts, token);
        END IF;

        IF token IN ('{', '[') THEN
            depth := depth + 1;
            IF depth = 1 THEN
                expecting_field := true;
            END IF;
        ELSIF token IN ('}', ']') THEN
            depth := depth - 1;
        END IF;
    END LOOP;
    RETURN raw_fields;
END;
$$;

-- The hard limit of a session job, from its body. The limit is the integer
-- number of seconds in `spec.max_duration` of a body whose `spec.benchmark`
-- is `session`. Every other body gives NULL: a benchmark body, a session
-- body whose duration is absent, fractional or not positive, and a body that
-- is not a JSON object. Unrelated values may be unrepresentable as jsonb.
CREATE FUNCTION queue_session_max_duration(doc text) RETURNS interval
LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE AS $$
DECLARE
    spec jsonb;
    raw_fields text[];
    benchmark jsonb;
    duration jsonb;
    secs numeric;
BEGIN
    BEGIN
        spec := doc::jsonb -> 'spec';
        benchmark := spec -> 'benchmark';
        duration := spec -> 'max_duration';
    EXCEPTION WHEN invalid_text_representation OR untranslatable_character
        OR numeric_value_out_of_range THEN
        raw_fields := queue_session_json_fields(doc, ARRAY['spec']);
        raw_fields := queue_session_json_fields(raw_fields[1], ARRAY['benchmark', 'max_duration']);
        benchmark := raw_fields[1]::jsonb;
        duration := raw_fields[2]::jsonb;
    END;
    IF benchmark IS DISTINCT FROM '"session"'::jsonb
        OR jsonb_typeof(duration) IS DISTINCT FROM 'number' THEN
        RETURN NULL;
    END IF;
    secs := duration::numeric;
    IF secs <= 0 OR secs <> trunc(secs) THEN
        RETURN NULL;
    END IF;
    -- PostgreSQL stores the time part of an interval as integer microseconds.
    RETURN ((secs * 1000000)::bigint::text || ' microseconds')::interval;
EXCEPTION WHEN invalid_text_representation OR untranslatable_character
    OR numeric_value_out_of_range OR datetime_field_overflow
    OR interval_field_overflow THEN
    -- The job stays in the queue as a benchmark job.
    RETURN NULL;
END;
$$;

-- `leased_at` is the start of the current lease. A grant sets it, and a
-- renewal keeps it. A recycle sets it to NULL with the lease. A row that an
-- older build leased has NULL here, so no constraint ties it to `leased_by`.
-- `session_max_duration` marks a session job: it is NULL for every other job.
ALTER TABLE queue_jobs
    ADD COLUMN leased_at timestamptz,
    ADD COLUMN session_max_duration interval
        GENERATED ALWAYS AS (queue_session_max_duration(body)) STORED;

-- Older writers clear the holder without writing leased_at.
CREATE FUNCTION queue_clear_lease_start() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.leased_at := NULL;
    RETURN NEW;
END;
$$;

CREATE TRIGGER queue_clear_lease_start
    BEFORE UPDATE OF leased_by ON queue_jobs
    FOR EACH ROW
    WHEN (NEW.leased_by IS NULL AND NEW.leased_at IS NOT NULL)
    EXECUTE FUNCTION queue_clear_lease_start();
