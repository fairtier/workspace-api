-- deletion_held marks a rendered workflow file that vanished in a mass
-- deletion (two or more files gone in one adopt pass). The adopt pass keeps
-- the workflow while the flag is set, even once fewer files are missing, so a
-- held set does not decay into deletions one file at a time while it is being
-- repaired — nor across a restart. A new render (the file written or adopted
-- again) clears it, as does the file reappearing at its path; deleting the
-- workflow drops the row.
ALTER TABLE workflow_definition_renders
    ADD COLUMN deletion_held BOOLEAN NOT NULL DEFAULT false;
