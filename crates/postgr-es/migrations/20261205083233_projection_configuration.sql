-- Record new replay inputs under a new revision, never by changing an existing revision.
CREATE TABLE public.projection_configuration (
    revision TEXT PRIMARY KEY CHECK (revision <> ''),
    inputs JSONB NOT NULL
);

-- Trigger function that aborts any attempt to modify or remove saved projection configurations.
CREATE FUNCTION public.reject_projection_configuration_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'projection configuration revisions are immutable'
        USING ERRCODE = '23514';
END;
$$;

-- Enforces immutability of recorded projection configuration revisions across all mutations.
CREATE TRIGGER projection_configuration_immutable
BEFORE UPDATE OR DELETE OR TRUNCATE ON public.projection_configuration
FOR EACH STATEMENT EXECUTE FUNCTION public.reject_projection_configuration_mutation();
