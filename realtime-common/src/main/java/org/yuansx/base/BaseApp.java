package org.yuansx.base;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.yuansx.util.FlinkSourceUtil;

/**
 * @author Ysx
 * @create 2025-11-28 上午10:42
 *  流操作基类: 配置环境, 读取kafka数据, 再启动流
 */
public abstract class BaseApp {
    // 抽象方法, 用于子类重写各自业务处理逻辑
    public abstract void handle(StreamExecutionEnvironment env, DataStreamSource<String> stream);

    // 基础操作
    public void start(int port, int parallelism, String ckAndGroupId, String topic, String jobName){

        Configuration conf = new Configuration();
        conf.setInteger("rest.port", 8999); //
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
        // 1. 并行度
        env.setParallelism(1);

        // 2. 配置 CheckPoint 相关配置
        env.setStateBackend(new HashMapStateBackend()); // 状态后端
        CheckpointConfig ckConfig = env.getCheckpointConfig();
        ckConfig.setCheckpointStorage("hdfs://hadoop102:8020/gmall2023/stream/" + ckAndGroupId); // CheckPoint目的地
        ckConfig.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        ckConfig.setCheckpointInterval(1000 * 5);

        ckConfig.setMaxConcurrentCheckpoints(1);
        ckConfig.setMinPauseBetweenCheckpoints(5000);
        ckConfig.setCheckpointTimeout(10000);
        ckConfig.setExternalizedCheckpointCleanup(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        // 3. 读kafka数据
        KafkaSource<String> kafkaSource = FlinkSourceUtil.getKafkaSource(ckAndGroupId, topic);
        DataStreamSource<String> sourceStream = env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "kafkaSource");

        // 4. 业务逻辑
        handle(env,sourceStream);


        try {
            env.execute(jobName);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
