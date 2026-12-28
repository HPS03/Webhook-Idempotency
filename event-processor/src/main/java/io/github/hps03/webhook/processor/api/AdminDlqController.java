package io.github.hps03.webhook.processor.api;

import io.github.hps03.webhook.processor.api.dto.DeadLetterView;
import io.github.hps03.webhook.processor.api.dto.PageView;
import io.github.hps03.webhook.processor.deadletter.DeadLetterService;
import io.github.hps03.webhook.processor.deadletter.DeadLetterService.ReplayResult;
import io.github.hps03.webhook.processor.entity.DeadLetterEvent;
import org.springframework.data.domain.Page;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Operator endpoints for the dead-letter queue. Protected by X-Admin-Token (AdminAuthInterceptor). */
@RestController
@RequestMapping("/admin/dlq")
public class AdminDlqController {

    private final DeadLetterService deadLetterService;

    public AdminDlqController(DeadLetterService deadLetterService) {
        this.deadLetterService = deadLetterService;
    }

    @GetMapping
    public PageView<DeadLetterView> list(@RequestParam(defaultValue = "PENDING") DeadLetterEvent.Status status,
                                         @RequestParam(defaultValue = "0") int page,
                                         @RequestParam(defaultValue = "20") int size) {
        Page<DeadLetterEvent> result = deadLetterService.list(status, page, size);
        return new PageView<>(result.map(DeadLetterView::from).getContent(), result.getNumber(), result.getSize(),
                result.getTotalElements());
    }

    @GetMapping("/{id}")
    public DeadLetterView get(@PathVariable long id) {
        return DeadLetterView.from(deadLetterService.get(id));
    }

    /**
     * 200 + outcome (APPLIED / DUPLICATE / STALE / PARKED) when the event was handled;
     * 422 when it failed again (stays PENDING); 409 when not PENDING or not replayable.
     */
    @PostMapping("/{id}/replay")
    public ReplayResult replay(@PathVariable long id) {
        return deadLetterService.replay(id);
    }

    /** For dead letters that must never be applied (e.g. poison payloads). */
    @PostMapping("/{id}/discard")
    public ResponseEntity<Void> discard(@PathVariable long id) {
        deadLetterService.discard(id);
        return ResponseEntity.noContent().build();
    }
}
