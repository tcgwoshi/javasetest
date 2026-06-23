package com.example.flinklike;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

/**
 * 单文件版本：把 flinklike 示例需要的类都放在这里，方便阅读和做笔记。
 */
public class FlinkLikeOneFileDemo {

    public static void main(String[] args) throws Exception {
        List<Event> clicks = Arrays.asList(
                new Event("Mary", "./home", 1000L),
                new Event("Bob", "./cart", 2000L),
                new Event("Alice", "./prod?id=1", 5000L),
                new Event("Cary", "./home", 60000L)
        );

        new DataStream<Event>(clicks)
                .map(new RichMapFunction<Event, Long>() {
                    @Override
                    public void open() {
                        RuntimeContext ctx = getRuntimeContext();
                        System.out.println("open: 任务 [" + ctx.getTaskName() + "] 开始，并行度=" + ctx.getNumberOfParallelSubtasks());
                    }

                    @Override
                    public Long map(Event value) {
                        System.out.println("map : 处理一条数据 " + value);
                        return value.getTimestamp();
                    }

                    @Override
                    public void close() {
                        System.out.println("close: 任务结束，释放资源");
                    }
                })
                .print();
    }

    /**
     * 类似 Flink 的 DataStream：对数据集的封装，支持链式算子调用。
     */
    static class DataStream<T> {
        private final List<T> data;

        DataStream(Collection<T> data) {
            this.data = new ArrayList<T>(data);
        }

        <R> DataStream<R> map(RichMapFunction<T, R> function) throws Exception {
            List<R> result = new ArrayList<R>();

            // 框架在 open 之前注入 RuntimeContext
            function.setRuntimeContext(new RuntimeContext("map-task", 1));
            function.open();
            try {
                for (T value : data) {
                    result.add(function.map(value));
                }
            } finally {
                function.close();
            }

            return new DataStream<R>(result);
        }

        void print() {
            for (T value : data) {
                System.out.println(value);
            }
        }

        List<T> toList() {
            return new ArrayList<T>(data);
        }
    }

    /**
     * 普通 map 函数：只关心一条输入如何变成一条输出。
     */
    interface MapFunction<IN, OUT> {
        OUT map(IN value) throws Exception;
    }

    /**
     * Rich 版本的 map 函数：除了 map 之外，还多了 open/close 生命周期钩子。
     */
    abstract static class RichMapFunction<IN, OUT> implements MapFunction<IN, OUT> {
        private RuntimeContext runtimeContext;

        /** 框架在 open() 之前调用，注入运行时上下文 */
        void setRuntimeContext(RuntimeContext runtimeContext) {
            this.runtimeContext = runtimeContext;
        }

        RuntimeContext getRuntimeContext() {
            return runtimeContext;
        }

        public void open() throws Exception {
            // 默认空实现，用户按需重写。
        }

        public void close() throws Exception {
            // 默认空实现，用户按需重写。
        }
    }

    /**
     * 运行时上下文：提供任务名称、并行度等运行时信息。
     */
    static class RuntimeContext {
        private final String taskName;
        private final int parallelism;

        RuntimeContext(String taskName, int parallelism) {
            this.taskName = taskName;
            this.parallelism = parallelism;
        }

        String getTaskName() {
            return taskName;
        }

        int getNumberOfParallelSubtasks() {
            return parallelism;
        }
    }

    static class Event {
        private final String user;
        private final String url;
        private final long timestamp;

        Event(String user, String url, long timestamp) {
            this.user = user;
            this.url = url;
            this.timestamp = timestamp;
        }

        String getUser() {
            return user;
        }

        String getUrl() {
            return url;
        }

        long getTimestamp() {
            return timestamp;
        }

        @Override
        public String toString() {
            return "Event{"
                    + "user='" + user + '\''
                    + ", url='" + url + '\''
                    + ", timestamp=" + timestamp
                    + '}';
        }
    }
}
