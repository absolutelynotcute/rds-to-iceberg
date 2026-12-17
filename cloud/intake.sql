-- Fresh direct generations only. Execute in one transaction per ordered chunk.
CREATE TABLE IF NOT EXISTS ice1_progress (
    generation text PRIMARY KEY REFERENCES ice1_generations,
    published bigint NOT NULL DEFAULT 0,
    heartbeat timestamptz
);

CREATE OR REPLACE FUNCTION ice1_ingest_v1(g text, writer text, connector text,
                                          server_id text, events jsonb)
RETURNS integer LANGUAGE plpgsql AS $$
DECLARE
    cfg jsonb;
    frontier bigint;
    e jsonb;
    prior jsonb;
    stable jsonb;
    ident text;
    tbl text;
    pk jsonb;
    added integer := 0;
    ignored text[] := ARRAY['ts_ms','ts_us','ts_ns'];
BEGIN
    IF jsonb_array_length(events) NOT BETWEEN 1 AND 500 THEN
        RAISE EXCEPTION 'invalid intake batch';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtext(g));
    SELECT config::jsonb,published INTO STRICT cfg,frontier
      FROM ice1_generations JOIN ice1_progress USING(generation)
      WHERE generation=g AND owner=writer FOR SHARE;
    IF cfg->>1 IS DISTINCT FROM connector OR cfg->>2 IS DISTINCT FROM server_id
       OR cfg->>3 IS DISTINCT FROM 'jdbc' THEN
        RAISE EXCEPTION 'wrong source binding';
    END IF;
    FOR e IN SELECT value FROM jsonb_array_elements(events) LOOP
        IF jsonb_typeof(e) <> 'object' OR e ? '_ice1_digest' THEN
            RAISE EXCEPTION 'invalid event';
        END IF;
        IF e->>'status' IN ('BEGIN','END') AND e->>'id' IS NOT NULL THEN
            ident := jsonb_build_array(e->'status',e->'id')::text;
        ELSE
            tbl := e->'source'->>'table';
            IF e->'source'->>'connector' IS DISTINCT FROM connector
               OR cfg->4->tbl IS NULL THEN
                RAISE EXCEPTION 'unknown source';
            END IF;
            IF e->>'op' = 'r' THEN
                SELECT jsonb_agg(e->'after'->k ORDER BY n) INTO pk
                    FROM jsonb_array_elements_text(cfg->4->tbl) WITH ORDINALITY AS keys(k,n);
                IF pk IS NULL OR pk @> '[null]'::jsonb THEN
                    RAISE EXCEPTION 'missing snapshot key';
                END IF;
                ident := jsonb_build_array('snapshot',tbl,pk)::text;
            ELSIF e->>'op' IN ('c','u','d') AND e->'transaction'->>'id' IS NOT NULL
                  AND e->'transaction'->>'total_order' IS NOT NULL THEN
                ident := jsonb_build_array('change',e->'transaction'->'id',
                                            e->'transaction'->'total_order')::text;
            ELSE
                RAISE EXCEPTION 'invalid transaction';
            END IF;
        END IF;
        SELECT body INTO prior FROM ice1_fragments WHERE generation=g AND identity=ident;
        IF FOUND THEN
            stable := e - ignored;
            IF prior ? '_ice1_digest' THEN
                IF prior->>'_ice1_digest' = encode(sha256(convert_to(stable::text,'UTF8')),'hex') THEN
                    CONTINUE;
                END IF;
            ELSIF (prior - ignored)::text = stable::text THEN
                CONTINUE;
            END IF;
            IF connector='mysql' AND e->>'status'='END' AND left(e->>'id',5)='file='
               AND (e->>'event_count')::bigint=0 AND (prior->>'event_count')::bigint>0 THEN
                CONTINUE;
            END IF;
            RAISE EXCEPTION 'conflicting source event';
        END IF;
        INSERT INTO ice1_fragments(generation,identity,body) VALUES(g,ident,e);
        added := added+1;
    END LOOP;
    -- Probe the tail of (generation,seq). A generic EXISTS plan can otherwise
    -- scan the entire published history to prove the inbox is below capacity.
    IF added>0 AND (SELECT max(seq) FROM ice1_fragments WHERE generation=g)>frontier+20000 THEN
        -- Sequence gaps and other generations make the span only an upper bound.
        IF EXISTS (SELECT FROM ice1_fragments WHERE generation=g AND seq>frontier ORDER BY seq OFFSET 20000) THEN
            RAISE EXCEPTION 'inbox full' USING ERRCODE='P5001';
        END IF;
    END IF;
    IF added>0 THEN
        PERFORM pg_notify('ice1_ingest', g);
    END IF;
    RETURN added;
END;
$$;
