package com.example.flinklike;

/**
 * Rich 版本的 map 函数：除了 map 之外，还多了 open/close 生命周期钩子。
 */
public abstract class RichMapFunction<IN, OUT> implements MapFunction<IN, OUT> {
    private RuntimeContext runtimeContext;

    /** 框架在 open() 之前调用，注入运行时上下文 */
    public void setRuntimeContext(RuntimeContext runtimeContext) {
        this.runtimeContext = runtimeContext;
    }

    public RuntimeContext getRuntimeContext() {
        return runtimeContext;
    }

    public void open() throws Exception {
        // 默认空实现，用户按需重写。
    }

    public void close() throws Exception {
        // 默认空实现，用户按需重写。
    }
}
