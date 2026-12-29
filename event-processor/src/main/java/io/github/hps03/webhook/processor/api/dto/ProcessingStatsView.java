package io.github.hps03.webhook.processor.api.dto;

import java.util.Map;

/** Aggregate counts, used to check a simulation's expectedFinalStates against reality. */
public record ProcessingStatsView(Map<String, Long> ordersByStatus, long totalOrders,
                                  long processedEvents, long parkedEvents) {
}
