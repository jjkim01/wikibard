package com.tony.wikibard.adapter.outbound.jpa;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

interface BurstTaskOutboxJpaRepository extends JpaRepository<BurstTaskOutboxEntity, Long> {

	List<BurstTaskOutboxEntity> findAllByOrderByIdAsc(Pageable pageable);

}
