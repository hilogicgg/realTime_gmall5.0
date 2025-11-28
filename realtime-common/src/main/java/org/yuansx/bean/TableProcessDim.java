package org.yuansx.bean;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * @author Ysx
 * @create 2025-11-28 下午1:49
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class TableProcessDim {
    // 来源表名
    String sourceTable;
    // 目标表名
    String sinkTable;

    // sink到 hbase 的时候的主键字段
    String sinkRowKey;
    // 数据到 hbase 的列族
    String sinkFamily;
    // 输出字段
    String sinkColumns;

    // 配置表操作类型
    String op;
}
