package com.example.flinklike;

/**
 * 运行时上下文：提供任务名称、并行度等运行时信息。
 */
public class RuntimeContext {
    private final String taskName;
    private final int parallelism;

    public RuntimeContext(String taskName, int parallelism) {
        this.taskName = taskName;
        this.parallelism = parallelism;
    }

    public String getTaskName() {
        return taskName;
    }

    public int getNumberOfParallelSubtasks() {
        return parallelism;
    }
}
