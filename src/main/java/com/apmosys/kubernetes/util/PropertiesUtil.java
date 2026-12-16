package com.apmosys.kubernetes.util;

import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class PropertiesUtil {
    @Value("${elasticsearch.metricsindex}")
    private String MetricsIndex;

    public static String METRIC_INDEX;

    @PostConstruct
    public void init() {
        METRIC_INDEX = MetricsIndex;
    }
}
