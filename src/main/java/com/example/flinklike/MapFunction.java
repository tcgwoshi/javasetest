package com.example.flinklike;

/**
 * 普通 map 函数：只关心一条输入如何变成一条输出。
 */
public interface MapFunction<IN, OUT> {
    OUT map(IN value) throws Exception;
}
