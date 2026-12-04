package com.event.payment.Repository;

import com.event.payment.OutboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;

@Repository
public interface OutboxRepository extends JpaRepository<OutboxEvent, Long> {

    // FOR UPDATE SKIP LOCKED: if several app instances run a relay, each one grabs a DIFFERENT batch.
    // Rows locked by another instance are skipped instead of waited on, so relays never block or double-send.
    // Must be called inside a transaction (the locks live until it commits).
    @Query(value = "SELECT * FROM outbox_events WHERE published_at IS NULL "
            + "ORDER BY id LIMIT :batchSize FOR UPDATE SKIP LOCKED", nativeQuery = true)
    List<OutboxEvent> lockNextBatch(@Param("batchSize") int batchSize);

    @Query("select count(o) from OutboxEvent o where o.publishedAt is null")
    long countUnpublished();

    @Modifying
    @Transactional
    @Query("delete from OutboxEvent o where o.publishedAt is not null and o.publishedAt < :cutoff")
    int deletePublishedBefore(@Param("cutoff") LocalDateTime cutoff);
}
