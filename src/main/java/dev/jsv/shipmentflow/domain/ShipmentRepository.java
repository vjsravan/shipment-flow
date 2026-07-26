package dev.jsv.shipmentflow.domain;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ShipmentRepository extends JpaRepository<Shipment, UUID> {

    Optional<Shipment> findByAwb(String awb);

    boolean existsByAwb(String awb);

    List<Shipment> findByStatusOrderByCreatedAtDesc(ShipmentStatus status);
}
