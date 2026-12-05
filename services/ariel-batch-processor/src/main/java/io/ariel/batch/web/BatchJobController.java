package io.ariel.batch.web;

import io.ariel.batch.service.BatchJobOrchestrationService;
import io.ariel.common.domain.BatchJobExecutionDto;
import io.ariel.common.domain.BatchJobLaunchRequest;
import io.ariel.common.domain.TenantSettlementSummaryDto;
import jakarta.validation.Valid;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/batch")
public class BatchJobController {

    private final BatchJobOrchestrationService orchestrationService;

    public BatchJobController(BatchJobOrchestrationService orchestrationService) {
        this.orchestrationService = orchestrationService;
    }

    @PostMapping("/jobs/launch")
    public ResponseEntity<BatchJobExecutionDto> launchJob(@Valid @RequestBody BatchJobLaunchRequest request) {
        BatchJobExecutionDto execution = orchestrationService.launchJob(request);
        HttpStatus status = "COMPLETED".equals(execution.status()) ? HttpStatus.OK : HttpStatus.ACCEPTED;
        return ResponseEntity.status(status).body(execution);
    }

    @GetMapping("/executions/{executionId}")
    public BatchJobExecutionDto getExecution(@PathVariable long executionId) {
        return orchestrationService.getExecution(executionId);
    }

    @GetMapping("/settlements/{settlementDate}")
    public List<TenantSettlementSummaryDto> getSettlementReports(@PathVariable String settlementDate) {
        return orchestrationService.getSettlementReports(settlementDate);
    }
}
