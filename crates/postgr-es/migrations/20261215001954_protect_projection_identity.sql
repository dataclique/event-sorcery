-- Runtime readers need a column UPDATE grant to lock the registration FOR SHARE.
CREATE FUNCTION public.reject_projection_rename()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'projection identity is immutable' USING ERRCODE = '23514';
END;
$$;

-- Blocks changing projection_id on an existing registration while still allowing FOR SHARE locks.
CREATE TRIGGER projection_identity_immutable
BEFORE UPDATE OF projection_id ON public.projection_registry
FOR EACH ROW WHEN (OLD.projection_id IS DISTINCT FROM NEW.projection_id)
EXECUTE FUNCTION public.reject_projection_rename();
