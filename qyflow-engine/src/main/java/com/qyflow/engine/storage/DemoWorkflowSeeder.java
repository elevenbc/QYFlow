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
        if (!workflows.list().isEmpty()) return;
        try {
            workflows.seedPublished(DemoWorkflows.all());
        } catch (DuplicateKeyException ignored) {
            // Another instance committed the initial seed set.
        }
    }
}

