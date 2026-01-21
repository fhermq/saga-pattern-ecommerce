package com.saga.repository;

import com.saga.domain.SagaEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface SagaEventRepository extends JpaRepository<SagaEvent, Long> {
    List<SagaEvent> findBySagaId(String sagaId);
    List<SagaEvent> findByOrderId(String orderId);
}
