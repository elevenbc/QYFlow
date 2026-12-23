package com.qyflow.engine.storage;

import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;
import org.springframework.dao.DuplicateKeyException;

@Component
public class DemoWorkflowSeeder implements ApplicationRunner {
    private final WorkflowRepository workflows;
    public DemoWorkflowSeeder(WorkflowRepository workflows) { this.workflows = workflows; }
    @Override public void run(ApplicationArguments args) {
        try {
            var existing = workflows.list();
            if (existing.isEmpty()) workflows.seedPublished(DemoWorkflows.all());
            else if (existing.stream().noneMatch(workflow -> workflow.id().equals("demo-ai-podcast-studio"))) {
                workflows.seedPublished(java.util.List.of(DemoWorkflows.aiPodcast()));
            }
        } catch (DuplicateKeyException ignored) {
            // Another instance committed the initial seed set.
        }
    }
}

