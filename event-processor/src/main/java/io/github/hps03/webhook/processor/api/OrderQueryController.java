package io.github.hps03.webhook.processor.api;

import io.github.hps03.webhook.processor.api.dto.OrderView;
import io.github.hps03.webhook.processor.api.dto.ProcessingStatsView;
import io.github.hps03.webhook.processor.service.OrderQueryService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Read-only views for demos, debugging and load-test verification. */
@RestController
@RequestMapping("/orders")
public class OrderQueryController {

    private final OrderQueryService queryService;

    public OrderQueryController(OrderQueryService queryService) {
        this.queryService = queryService;
    }

    @GetMapping("/by-payment/{paymentId}")
    public OrderView byPayment(@PathVariable String paymentId) {
        return queryService.byPaymentId(paymentId);
    }

    @GetMapping("/stats")
    public ProcessingStatsView stats() {
        return queryService.stats();
    }
}
