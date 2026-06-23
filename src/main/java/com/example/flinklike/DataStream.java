package com.example.flinklike;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * 类似 Flink 的 DataStream：对数据集的封装，支持链式算子调用。
 */
public class DataStream<T> {

    private final List<T> data;

    public DataStream(Collection<T> data) {
        this.data = new ArrayList<>(data);
    }

    public <R> DataStream<R> map(RichMapFunction<T, R> function) throws Exception {
        List<R> result = new ArrayList<>();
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
        return new DataStream<>(result);
    }

    public void print() {
        for (T value : data) {
            System.out.println(value);
        }
    }

    public List<T> toList() {
        return new ArrayList<>(data);
    }
}
