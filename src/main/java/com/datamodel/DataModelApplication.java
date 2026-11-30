package com.datamodel;

import com.datamodel.config.AppProperties;
import com.datamodel.config.DorisProperties;
import com.datamodel.config.ExportProperties;
import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableConfigurationProperties({AppProperties.class, DorisProperties.class, ExportProperties.class})
@EnableScheduling
@MapperScan("com.datamodel.mapper")
public class DataModelApplication {

    public static void main(String[] args) {
        SpringApplication.run(DataModelApplication.class, args);
    }
}
