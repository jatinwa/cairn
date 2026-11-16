-- Make closed runs deletable.
--
-- The retention sweep deletes runs by `closed_at`, and `step` and `task` follow
-- through ON DELETE CASCADE. `predecessor_id` did not: it referenced run(id)
-- with the default NO ACTION, so deleting a retired predecessor while its
-- successor still pointed at it failed on a foreign key violation. Every
-- continue-as-new chain would have been undeletable until its whole chain had
-- closed and aged out together.
--
-- The link is informational, so losing it is the right trade.

ALTER TABLE cairn.run
  DROP CONSTRAINT run_predecessor_id_fkey,
  ADD CONSTRAINT run_predecessor_id_fkey
    FOREIGN KEY (predecessor_id) REFERENCES cairn.run (id) ON DELETE SET NULL;

-- ON DELETE SET NULL has to find the referencing rows, which without this is a
-- sequential scan of `run` for every row the sweep deletes.
CREATE INDEX run_predecessor_id
  ON cairn.run (predecessor_id)
  WHERE predecessor_id IS NOT NULL;
