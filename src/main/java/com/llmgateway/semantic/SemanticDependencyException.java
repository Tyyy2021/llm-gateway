package com.llmgateway.semantic;

import java.util.Locale;

public class SemanticDependencyException extends RuntimeException {

    private final SemanticDependency dependency;
    private final SemanticDependencyFailure failure;

    public SemanticDependencyException(
            SemanticDependency dependency,
            SemanticDependencyFailure failure,
            Throwable cause) {
        super(dependency.metricTag() + " " + failure.name().toLowerCase(Locale.ROOT), cause);
        this.dependency = dependency;
        this.failure = failure;
    }

    public SemanticDependency dependency() {
        return dependency;
    }

    public SemanticDependencyFailure failure() {
        return failure;
    }
}
