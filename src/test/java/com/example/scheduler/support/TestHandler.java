package com.example.scheduler.support;

import com.example.scheduler.handler.JobContext;
import com.example.scheduler.handler.JobHandler;

/** Lambda-friendly handler for tests. */
public record TestHandler(String jobType, Body body) implements JobHandler {

    @FunctionalInterface
    public interface Body {
        void run(JobContext context) throws Exception;
    }

    @Override
    public void handle(JobContext context) throws Exception {
        body.run(context);
    }
}
