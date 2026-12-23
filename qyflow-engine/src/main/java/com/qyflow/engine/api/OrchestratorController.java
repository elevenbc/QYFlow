package com.qyflow.engine.api;

import com.qyflow.engine.graph.WorkflowSpec;
import com.qyflow.engine.orchestrator.WorkflowOrchestrator;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/orchestrator")
public class OrchestratorController {
    private final WorkflowOrchestrator orchestrator;
    public OrchestratorController(WorkflowOrchestrator orchestrator) { this.orchestrator = orchestrator; }
    @PostMapping("/draft")
    public WorkflowOrchestrator.Draft draft(@RequestBody WorkflowOrchestrator.DraftRequest request) throws Exception {
        return orchestrator.draft(request);
    }
    @PostMapping("/validate")
    public WorkflowOrchestrator.Validation validate(@RequestBody WorkflowSpec spec) {
        return orchestrator.validate(spec);
    }
}

