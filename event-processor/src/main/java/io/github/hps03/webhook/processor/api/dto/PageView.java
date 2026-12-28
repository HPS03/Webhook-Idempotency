package io.github.hps03.webhook.processor.api.dto;

import java.util.List;

/** Stable pagination shape (Spring's Page JSON is not a stable API contract). */
public record PageView<T>(List<T> items, int page, int size, long totalItems) {
}
