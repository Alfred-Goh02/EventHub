-- A vote references its question by the tenant and the id together.
--
-- Postgres runs a foreign-key check without row security, so the key on
-- "questionId" alone was satisfied by another tenant's question. The vote went in
-- and was rolled back only because the count's UPDATE then found nothing under
-- RLS, answering no_such_question; an id that exists nowhere failed this key and
-- answered internal. Those two answers told a client which ids another tenant has.
-- On the pair, both fail the key, and the handler answers no_such_question for both.
--
-- FORCE IS LIFTED AROUND THE NEW KEY, ON BOTH TABLES. Adding a foreign key checks
-- every existing row with a query, and that query runs as the migration's role, the
-- owner, which FORCE binds to the tenant policy with no app.tenant_id set: it sees
-- no rows, so it finds no violations. Measured as the owner, in rolled-back
-- transactions, with one vote planted whose tenant differs from its question's:
--
--   under FORCE on both tables          the key was added over the planted row
--   FORCE lifted on QuestionVote only   refused 23503 on the real votes too, because
--                                       their questions were hidden
--   FORCE lifted on both, as below      refused 23503, the planted row
--   lifted on both, nothing planted     added
--
-- Inside BEGIN/COMMIT because Prisma sends a file's statements one at a time, and a
-- failure between the lift and the restore must not leave either table without FORCE.
--
-- `prisma migrate diff` also offers SET DEFAULT CURRENT_TIMESTAMP for both
-- createdAt columns. Those change nothing; see the note at the top of schema.prisma.

BEGIN;

ALTER TABLE "QuestionVote" DROP CONSTRAINT "QuestionVote_questionId_fkey";

CREATE UNIQUE INDEX "Question_tenantId_id_key" ON "Question"("tenantId", "id");

ALTER TABLE "QuestionVote" NO FORCE ROW LEVEL SECURITY;
ALTER TABLE "Question" NO FORCE ROW LEVEL SECURITY;

ALTER TABLE "QuestionVote" ADD CONSTRAINT "QuestionVote_tenantId_questionId_fkey" FOREIGN KEY ("tenantId", "questionId") REFERENCES "Question"("tenantId", "id") ON DELETE CASCADE ON UPDATE CASCADE;

ALTER TABLE "Question" FORCE ROW LEVEL SECURITY;
ALTER TABLE "QuestionVote" FORCE ROW LEVEL SECURITY;

COMMIT;
