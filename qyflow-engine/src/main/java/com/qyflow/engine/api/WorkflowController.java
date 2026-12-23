package com.qyflow.engine.api;

import com.qyflow.engine.graph.WorkflowSpec;
import com.qyflow.engine.storage.WorkflowRepository;
import org.springframework.web.bind.annotation.*;
import org.springframework.http.HttpStatus;
import java.util.List;

@RestController
@RequestMapping("/api/v1/workflows")
public class WorkflowController {
    private final WorkflowRepository workflows;
    public WorkflowController(WorkflowRepository workflows) { this.workflows = workflows; }
    @GetMapping public List<WorkflowRepository.Metadata> list() { return workflows.list(); }
    @GetMapping("/{id}") public WorkflowRepository.WorkflowDetails get(@PathVariable String id) { return workflows.get(id); }
    @PostMapping public WorkflowRepository.WorkflowDetails save(@RequestBody WorkflowSpec spec) { return workflows.save(spec); }
    @DeleteMapping("/{id}") @ResponseStatus(HttpStatus.NO_CONTENT)
    public void delete(@PathVariable String id) { workflows.delete(id); }
    @PostMapping("/{id}/publish") public WorkflowRepository.Revision publish(@PathVariable String id) { return workflows.publish(id); }
}

