package com.datamodel.config;

import com.baomidou.mybatisplus.core.handlers.MetaObjectHandler;
import org.apache.ibatis.reflection.MetaObject;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;

/**
 * 达梦元数据库没有 ON UPDATE CURRENT_TIMESTAMP，create_time / update_time 全部由应用显式写入。
 * 更新一律强制覆盖 update_time，实体即使带着旧值也会被重置为当前时间。
 */
@Component
public class MetaTimeFillHandler implements MetaObjectHandler {

    @Override
    public void insertFill(MetaObject metaObject) {
        LocalDateTime now = LocalDateTime.now();
        if (metaObject.hasSetter("createTime") && metaObject.getValue("createTime") == null) {
            metaObject.setValue("createTime", now);
        }
        if (metaObject.hasSetter("updateTime")) {
            metaObject.setValue("updateTime", now);
        }
    }

    @Override
    public void updateFill(MetaObject metaObject) {
        if (metaObject.hasSetter("updateTime")) {
            metaObject.setValue("updateTime", LocalDateTime.now());
        }
    }
}
