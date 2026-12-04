-- Run AFTER a load test (load-test/run.sh does it for you). Every check states what "good" looks like.

\echo '--- 1. Payments by status (after the run settles: PENDING and PROCESSING should be 0)'
SELECT status, count(*) FROM payments GROUP BY status ORDER BY status;

\echo '--- 2. Duplicate idempotency keys (must return NO rows)'
SELECT idempotency_key, count(*) FROM payments GROUP BY idempotency_key HAVING count(*) > 1;

\echo '--- 3. Payments stuck PENDING/PROCESSING for more than 2 minutes (must be 0)'
SELECT count(*) AS stuck FROM payments
WHERE status IN ('PENDING', 'PROCESSING') AND created_at < now() - interval '2 minutes';

\echo '--- 4. Outbox events not yet published (should be 0 once Kafka has caught up)'
SELECT count(*) AS unpublished FROM outbox_events WHERE published_at IS NULL;

\echo '--- 5. Payments that never got an outbox row (must be 0; rows older than the 24h retention are purged)'
SELECT count(*) AS orphaned FROM payments p
WHERE NOT EXISTS (SELECT 1 FROM outbox_events o WHERE o.payment_id = p.id)
  AND p.created_at > now() - interval '24 hours';

\echo '--- 6. Completed/failed payments missing a processed_at timestamp (must be 0)'
SELECT count(*) AS inconsistent FROM payments
WHERE status IN ('COMPLETED', 'FAILED') AND processed_at IS NULL;
