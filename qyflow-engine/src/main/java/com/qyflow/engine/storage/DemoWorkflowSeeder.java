package com.qyflow.engine.storage;

import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class DemoWorkflowSeeder implements ApplicationRunner {
    private final WorkflowRepository workflows;
    public DemoWorkflowSeeder(WorkflowRepository workflows) { this.workflows = workflows; }
    @Override @Transactional public void run(ApplicationArguments args) {
        if (!workflows.list().isEmpty()) return;
        for (var workflow : DemoWorkflows.all()) {
            workflows.save(workflow);
            workflows.publish(workflow.id());
        }
    }
}

