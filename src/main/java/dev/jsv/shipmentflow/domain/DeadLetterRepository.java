package dev.jsv.shipmentflow.domain;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface DeadLetterRepository extends JpaRepository<DeadLetterRecord, UUID> {
    List<DeadLetterRecord> findAllByOrderByFailedAtDesc();
}
