package com.example.flinklike;

import java.util.Arrays;
import java.util.List;

public class RichFunctionLifecycleDemo {
    public static void main(String[] args) throws Exception {
        List<Event> clicks = Arrays.asList(
                new Event("Mary", "./home", 1000L),
                new Event("Bob", "./cart", 2000L),
                new Event("Alice", "./prod?id=1", 5000L),
                new Event("Cary", "./home", 60000L)
        );

        new DataStream<>(clicks)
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
}
