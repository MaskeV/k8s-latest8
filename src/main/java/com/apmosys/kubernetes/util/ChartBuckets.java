package com.apmosys.kubernetes.util;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

/**
 * Which time buckets a chart shows, shared by all charts.
 * <ul>
 * <li>Data is read only up to a whole minute that is "delay" seconds old, so half-arrived samples cause no dips.</li>
 * <li>Completed buckets are always shown.</li>
 * <li>A running hour or day is shown (marked partial); a running minute bucket is not.</li>
 * </ul>
 *
 * @param start    requested start
 * @param queryEnd upper limit for the Elasticsearch queries
 * @param dataEnd  time up to which the last bucket is covered (used for "partial" and per-second values)
 * @param liveEnd  newest time whose data is considered complete
 */
public record ChartBuckets(Instant start, Instant queryEnd, Instant dataEnd, Instant liveEnd, long stepSeconds) {

    private static final long MIN_RUNNING_SECONDS = 60;

    public static ChartBuckets of(Instant start, Instant end, long stepSeconds, long delaySeconds, Instant now) {
        Instant liveEnd = now.minusSeconds(delaySeconds).truncatedTo(ChronoUnit.MINUTES);
        Instant queryEnd = end.isBefore(liveEnd) ? end : liveEnd.minusMillis(1);
        if (queryEnd.isBefore(start)) queryEnd = start;   // Elasticsearch rejects bounds with max < min
        // "et" has minute precision: 23:59 covers the whole of that minute
        Instant requestedEnd = end.plusSeconds(60);
        Instant dataEnd = requestedEnd.isBefore(liveEnd) ? requestedEnd : liveEnd;
        return new ChartBuckets(start, queryEnd, dataEnd, liveEnd, stepSeconds);
    }

    public boolean isShown(Instant bucket) {
        if (!bucket.isBefore(queryEnd)) return false;
        boolean running = bucket.plusSeconds(stepSeconds).isAfter(liveEnd);
        if (!running) return true;
        return stepSeconds >= 3600 && liveEnd.getEpochSecond() - bucket.getEpochSecond() >= MIN_RUNNING_SECONDS;
    }

    /** The bucket is not fully covered: it is still running, or the requested range cuts it. */
    public boolean isPartial(Instant bucket) {
        return bucket.isBefore(start) || bucket.plusSeconds(stepSeconds).isAfter(dataEnd);
    }

    /** Seconds of the bucket that have data; the divisor for per-second values. */
    public double coveredSeconds(Instant bucket) {
        Instant bucketEnd = bucket.plusSeconds(stepSeconds);
        Instant covered = bucketEnd.isBefore(dataEnd) ? bucketEnd : dataEnd;
        return Math.max(1, covered.getEpochSecond() - bucket.getEpochSecond());
    }
}