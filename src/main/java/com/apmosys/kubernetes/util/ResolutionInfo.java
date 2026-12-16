package com.apmosys.kubernetes.util;

public class ResolutionInfo {
    private final String elasticInterval;
    private final long bucketStep;
    private final ResolutionType type;

    public ResolutionInfo(String elasticInterval, long bucketStep, ResolutionType type) {
        this.elasticInterval = elasticInterval;
        this.bucketStep = bucketStep;
        this.type = type;
    }

    public String getElasticInterval() {
        return elasticInterval;
    }

    public String getInterval() {
        return elasticInterval;
    }

    public long getBucketStep() {
        return bucketStep;
    }

    public ResolutionType getType() {
        return type;
    }

    /** Interval passed to the Elasticsearch date_histogram fixed_interval, e.g. "5m", "1h", "1d". */
    public String getFixedInterval() {
        String unit;
        switch (type) {
            case DAY:
                unit = "d";
                break;
            case HOUR:
                unit = "h";
                break;
            case MINUTE:
            default:
                unit = "m";
                break;
        }
        return bucketStep + unit;
    }

    /** Length of one output bucket in milliseconds. */
    public long getStepMillis() {
        switch (type) {
            case DAY:
                return bucketStep * 24 * 60 * 60 * 1000L;
            case HOUR:
                return bucketStep * 60 * 60 * 1000L;
            case MINUTE:
            default:
                return bucketStep * 60 * 1000L;
        }
    }
}