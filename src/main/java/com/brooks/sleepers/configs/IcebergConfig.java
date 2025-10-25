package com.brooks.sleepers.configs;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.springframework.context.annotation.Bean;

@org.springframework.context.annotation.Configuration
public class IcebergConfig {

    @Bean
    public HadoopCatalog icebergCatalog() {
        Configuration hadoopConf = new Configuration();

        String warehousePath = "/tmp/iceberg-warehouse/";

        return new HadoopCatalog(hadoopConf, warehousePath);
    }
}