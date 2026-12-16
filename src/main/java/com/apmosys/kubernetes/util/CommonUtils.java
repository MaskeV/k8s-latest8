package com.apmosys.kubernetes.util;


import com.apmosys.kubernetes.dto.Index;

import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.Map;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.stream.Collectors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.Arrays;
import java.util.Comparator;
@Component
public class CommonUtils {

    public static final String TIME_ZONE = "Asia/Kolkata";

    public static DateTimeFormatter dateTimeFormatter = DateTimeFormatter.ofPattern("yyyyMMddHHmm")
            .withZone(ZoneId.of(TIME_ZONE));

    public static List<String> getIndices(Index index, String st, String et){
        List<String> indices=new ArrayList<>();
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyyMMdd");
        String indexPattern="";
        switch (index){
            case METRIC -> indexPattern=PropertiesUtil.METRIC_INDEX;
        }
        if(st==null && et==null){
            indices.add(indexPattern);
            return indices;
        }
        indexPattern = indexPattern.replace("*", "");
        LocalDate startDate=LocalDate.parse(st.substring(0,8),formatter);
        LocalDate endDate=LocalDate.parse(et.substring(0,8),formatter);
        while (!startDate.isAfter(endDate)) {
            indices.add(indexPattern + startDate.format(formatter));
            startDate=startDate.plusDays(1);
        }
        return indices;
    }

    public static String[] calculateTimeBucket(String st,String et){
        long interval=DateUtil.getIntervalInMinutes(st,et);
        if(interval <= DateUtil.HOUR){
            return new String[]{st,et,Long.toString(interval)};
        }else if(interval <= DateUtil.DAY){
            return new String[]{st.substring(0,10),et.substring(0,10),Long.toString(interval)};
        }else{
            return new String[]{st.substring(0,8),et.substring(0,8),Long.toString(interval)};
        }
    }
    public static List<String> getResponseBuckets(String st,String et,long interval){
        List<String> buckets=new ArrayList<>();
        DateTimeFormatter formatter=DateTimeFormatter.ofPattern("yyyyMMddHHmm");
        LocalDateTime startDate=LocalDateTime.parse(st,formatter);
        if(interval>DateUtil.DAY){
            startDate=startDate.withHour(0).withMinute(0);
        } else if (interval>DateUtil.HOUR) {
            startDate=startDate.withMinute(0);
        }
        LocalDateTime endDate=LocalDateTime.parse(et,formatter);
        while (!startDate.isAfter(endDate)) {
            String timeBucket = startDate.format(formatter);
            buckets.add(timeBucket);
            if (interval <= DateUtil.HOUR) {
                startDate = startDate.plusMinutes(1);
            } else if (interval <= DateUtil.DAY) {
                startDate = startDate.plusHours(1);
            } else {
                startDate = startDate.plusDays(1);
            }
        }
        return buckets;
    }


    public static <T> List<T> paginate(List<T> fullList, int page, int pageSize) {
        if(page<=0 || pageSize<=0){
            return fullList;
        }
        int fromIndex = (page - 1) * pageSize;
        int toIndex = Math.min(fromIndex + pageSize, fullList.size());

        if (fromIndex >= fullList.size() || fromIndex < 0) {
            return Collections.emptyList();
        }
        return fullList.subList(fromIndex, toIndex);
    }

    public static String base64Encode(String value){
        try{
            return Base64.getEncoder().encodeToString(value.getBytes())+".1";
        }catch (Exception e){
            throw new CustomException(CustomException.FAILED_TO_ENCODE);
        }
    }
    public static String base64Decode(String value){
        try{
            byte[] decodedValue=Base64.getDecoder().decode(value.getBytes());
            return new String(decodedValue);
        }catch (Exception e){
            throw new CustomException(CustomException.FAILED_TO_DECODE);
        }
    }

    public static String base64DecodeUTF16LE(String value){
        try{
            byte[] decodedBytes=Base64.getDecoder().decode(value.getBytes());
            return new String(new String(decodedBytes, StandardCharsets.UTF_16LE));
        }catch (Exception e){
            throw new CustomException(CustomException.FAILED_TO_DECODE);
        }
    }

    public static String formatTime(String time, String interval) {
        switch (interval) {
            case "1d":
                return time.substring(0, 8); // yyyyMMdd
            case "1h":
                return time.substring(0, 10); // yyyyMMddHH
            default:
                return time; // yyyyMMddHHmm
        }
    }

    public static Set<String> calculateExpectedBuckets(Instant startTime, Instant endTime, String interval) {
        Set<String> expectedBuckets = new HashSet<>();
        // same step and alignment as the Elasticsearch histogram, also for 5m, 15m, 6h ...
        long step = Long.parseLong(interval.substring(0, interval.length() - 1));
        ResolutionType type = interval.endsWith("d") ? ResolutionType.DAY
                : interval.endsWith("h") ? ResolutionType.HOUR : ResolutionType.MINUTE;
        ResolutionInfo info = new ResolutionInfo(interval, step, type);
        ZonedDateTime current = alignToResolution(ZonedDateTime.ofInstant(startTime, ZoneId.of(TIME_ZONE)), info);

        while (!current.toInstant().isAfter(endTime)) {
            expectedBuckets.add(formatTime(dateTimeFormatter.format(current), interval));
            current = current.plus(info.getStepMillis(), java.time.temporal.ChronoUnit.MILLIS);
        }

        return expectedBuckets;
    }

    public static ZonedDateTime alignToIntervalStart(ZonedDateTime time, long intervalMinutes) {
        if (intervalMinutes >= 60) {
            time = time.withMinute(0);
        }
        if (intervalMinutes >= 24 * 60) {
            time = time.withHour(0);
        }
        return time;
    }

    public static long parseIntervalToMinutes(String interval) {
        switch (interval) {
            case "1d":
                return 24 * 60;
            case "1h":
                return 60;
            case "1m":
                return 1;
            default:
                throw new IllegalArgumentException("Unknown interval: " + interval);
        }
    }

    public static String getInterval(Duration duration) {
        String interval;
        if (duration.toMinutes() > 1440) {
            interval = "1d";
        } else if (duration.toMinutes() > 60) {
            interval = "1h";
        } else {
            interval = "1m";
        }
        return interval;
    }

    public static byte[] decode(String encodedData) {
        return Base64.getDecoder().decode(encodedData);
    }

    public static Instant parseInstant(String time) {
        try {
            return Instant.from(dateTimeFormatter.parse(time));
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("Invalid date format. Expected format: 'yyyyMMddHHmm'");
        }
    }

    public static boolean validateStAndEt(String st, String et) {
        return st != null && et != null && (st.matches("\\d{12}") && et.matches("\\d{12}") ||
                st.matches("\\d{14}") && et.matches("\\d{14}"));
    }

    public static String getStartTime(String et) {

        LocalDateTime endTime = LocalDateTime.parse(et, dateTimeFormatter);
        LocalDateTime startTime = endTime.minusMinutes(5);
        return startTime.format(dateTimeFormatter);

    }

    public static String decodeBase64(String encodedString) {
        byte[] decodedBytes = Base64.getDecoder().decode(encodedString.getBytes(StandardCharsets.UTF_8));
        return new String(decodedBytes, StandardCharsets.UTF_8);
    }

    public static String getCurrentDate() {
        return dateTimeFormatter.format(Instant.now());
    }


    public static String formatCreatedDate(String created) {
        DateTimeFormatter inputFormatter = DateTimeFormatter.ISO_ZONED_DATE_TIME;
        DateTimeFormatter outputFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm");

        ZonedDateTime zonedDateTime = ZonedDateTime.parse(created, inputFormatter);
        return zonedDateTime.format(outputFormatter);
    }
    public static List<String> encodedServiceIds(List<String> serviceIds) {
        List<String> encodedServiceIds = new ArrayList<>();
        for (String serviceId : serviceIds) {
            String encodedServiceId = Base64.getEncoder().encodeToString(serviceId.getBytes(StandardCharsets.UTF_8));
            encodedServiceIds.add(encodedServiceId+".1");
        }
        return encodedServiceIds;
    }

    public static long formatResponseTimeBucket(long aggregationKey, String interval) {
        switch (interval) {
            case "1d":
                return aggregationKey * 10000;
            case "1h":
                return aggregationKey * 100;
            default:
                return aggregationKey;
        }
    }
    public static long getAggregationKey(long timeBucket, String interval) {
        String timeBucketStr = Long.toString(timeBucket);
        switch (interval) {
            case "1d":
                return Long.parseLong(timeBucketStr.substring(0, 8));
            case "1h":
                return Long.parseLong(timeBucketStr.substring(0, 10));
            default:
                return timeBucket;
        }
    }

    // Resolutions accepted by the API. Only values that divide the hour / day evenly are allowed so the
    // Elasticsearch bucket boundaries always match the buckets calculated in Java (alignToResolution).
    private static final Pattern RESOLUTION_PATTERN = Pattern.compile("^(\\d{1,3})([mhd])$");
    private static final Set<Long> ALLOWED_MINUTE_STEPS = Set.of(1L, 2L, 3L, 4L, 5L, 6L, 10L, 12L, 15L, 20L, 30L);
    private static final Set<Long> ALLOWED_HOUR_STEPS = Set.of(1L, 2L, 3L, 4L, 6L, 8L, 12L);
    private static final Set<Long> ALLOWED_DAY_STEPS = Set.of(1L);
    private static final long MAX_POINTS = 2000;

    public static ResolutionInfo getInterval(Duration duration, String resolution) {
        if (resolution == null || resolution.trim().isEmpty()) {
            String interval = getInterval(duration);
            ResolutionType type;
            if (interval.equals("1d")) {
                type = ResolutionType.DAY;
            } else if (interval.equals("1h")) {
                type = ResolutionType.HOUR;
            } else {
                type = ResolutionType.MINUTE;
            }
            return new ResolutionInfo(interval, 1, type);
        }

        Matcher matcher = RESOLUTION_PATTERN.matcher(resolution.trim().toLowerCase());
        if (!matcher.matches()) {
            throw new IllegalArgumentException(
                    "Invalid resolution: " + resolution + ". Use a number followed by m, h or d (for example 1m, 5m, 15m, 1h, 1d)");
        }

        long step = Long.parseLong(matcher.group(1));
        ResolutionInfo info;
        switch (matcher.group(2)) {
            case "m":
                requireAllowed(step, ALLOWED_MINUTE_STEPS, resolution, "minutes");
                info = new ResolutionInfo("1m", step, ResolutionType.MINUTE);
                break;
            case "h":
                requireAllowed(step, ALLOWED_HOUR_STEPS, resolution, "hours");
                info = new ResolutionInfo("1h", step, ResolutionType.HOUR);
                break;
            default:
                requireAllowed(step, ALLOWED_DAY_STEPS, resolution, "days");
                info = new ResolutionInfo("1d", step, ResolutionType.DAY);
                break;
        }

        long points = duration.toMillis() / info.getStepMillis();
        if (points > MAX_POINTS) {
            throw new IllegalArgumentException("Resolution " + resolution + " would return about " + points
                    + " points for this time range (max " + MAX_POINTS + "). Use a larger resolution.");
        }
        return info;
    }

    private static void requireAllowed(long step, Set<Long> allowed, String resolution, String unitName) {
        if (!allowed.contains(step)) {
            throw new IllegalArgumentException(
                    "Unsupported resolution: " + resolution + ". Allowed values in " + unitName + ": " + new java.util.TreeSet<>(allowed));
        }
    }

    public static ZonedDateTime alignToResolution(ZonedDateTime time, ResolutionInfo info) {
        long step = info.getBucketStep();
        if (step < 1) {
            return time;
        }
        switch (info.getType()) {
            case MINUTE:
                int minute = (time.getMinute() / (int) step) * (int) step;
                return time.withMinute(minute).withSecond(0).withNano(0);
            case HOUR:
                int hour = (time.getHour() / (int) step) * (int) step;
                return time.withHour(hour).withMinute(0).withSecond(0).withNano(0);
            case DAY:
                int day = ((time.getDayOfMonth() - 1) / (int) step) * (int) step + 1;
                return time.withDayOfMonth(day).withHour(0).withMinute(0).withSecond(0).withNano(0);
            default:
                return time;
        }
    }

    public static Set<String> calculateExpectedBuckets(Instant startTime, Instant endTime, ResolutionInfo info) {
        Set<String> expectedBuckets = new HashSet<>();
        ZonedDateTime currentTime = ZonedDateTime.ofInstant(startTime, ZoneId.of(TIME_ZONE));

        ZonedDateTime current = alignToResolution(currentTime, info);
        long step = info.getBucketStep();

        while (!current.toInstant().isAfter(endTime)) {
            expectedBuckets.add(dateTimeFormatter.format(current));

            switch (info.getType()) {
                case DAY:
                    current = current.plusDays(step);
                    break;
                case HOUR:
                    current = current.plusHours(step);
                    break;
                case MINUTE:
                default:
                    current = current.plusMinutes(step);
                    break;
            }
        }
        return expectedBuckets;
    }

    public static List<Map<String, Object>> aggregateTimeSeries(
            List<Map<String, Object>> series,
            ResolutionInfo info,
            List<String> valueKeys) {

        if (info.getBucketStep() <= 1 || series == null || series.isEmpty()) {
            return series;
        }

        Map<String, List<Map<String, Object>>> grouped = new LinkedHashMap<>();
        for (Map<String, Object> entry : series) {
            String time_bucket = (String) entry.get("time_bucket");
            if (time_bucket == null) continue;
            try {
                ZonedDateTime time = ZonedDateTime.ofInstant(parseInstant(time_bucket), ZoneId.of(TIME_ZONE));
                ZonedDateTime aligned = alignToResolution(time, info);
                String alignedBucket = dateTimeFormatter.format(aligned);
                grouped.computeIfAbsent(alignedBucket, k -> new ArrayList<>()).add(entry);
            } catch (Exception e) {
                // Ignore parsing errors
            }
        }

        List<Map<String, Object>> aggregatedResult = new ArrayList<>();
        for (Map.Entry<String, List<Map<String, Object>>> group : grouped.entrySet()) {
            String alignedBucket = group.getKey();
            List<Map<String, Object>> groupEntries = group.getValue();

            Map<String, Object> aggregatedEntry = new HashMap<>();
            aggregatedEntry.put("time_bucket", alignedBucket);

            for (String key : valueKeys) {
                double sum = 0.0;
                int count = 0;
                for (Map<String, Object> entry : groupEntries) {
                    Object val = entry.get(key);
                    if (val != null) {
                        sum += ((Number) val).doubleValue();
                        count++;
                    }
                }
                if (count > 0) {
                    double avgVal = sum / count;
                    avgVal = BigDecimal.valueOf(avgVal).setScale(2, RoundingMode.HALF_UP).doubleValue();
                    aggregatedEntry.put(key, avgVal);
                }
            }
            aggregatedResult.add(aggregatedEntry);
        }
        return aggregatedResult;
    }

    public static Double calculateOverallAverage(List<Map<String, Object>> series, String valueKey) {
        if (series == null || series.isEmpty()) {
            return null;
        }
        double sum = 0.0;
        int count = 0;
        for (Map<String, Object> entry : series) {
            Object val = entry.get(valueKey);
            if (val != null) {
                sum += ((Number) val).doubleValue();
                count++;
            }
        }
        if (count > 0) {
            return Math.round((sum / count) * 100.0) / 100.0;
        }
        return null;
    }

    public static List<String> getValueKeys(List<Map<String, Object>> series) {
        if (series == null || series.isEmpty()) {
            return new ArrayList<>();
        }
        Set<String> keys = new HashSet<>();
        for (Map<String, Object> entry : series) {
            if (entry != null) {
                for (String key : entry.keySet()) {
                    if (!key.equals("time_bucket") && !key.equals("status")) {
                        keys.add(key);
                    }
                }
            }
        }
        return new ArrayList<>(keys);
    }


    public static List<Map<String, Object>> fillMissingBuckets(List<Map<String, Object>> result, Instant st, Instant et,
                                                               String interval) {
        Set<String> expectedBuckets = CommonUtils.calculateExpectedBuckets(st, et, interval);
        Set<String> existingTimeBuckets = result.stream()
                .map(hit -> (String) hit.get("time_bucket"))
                .collect(Collectors.toSet());

        for (String expectedBucket : expectedBuckets) {
            if (!existingTimeBuckets.contains(expectedBucket)) {
                Map<String, Object> missingEntry = new HashMap<>();
                missingEntry.put("time_bucket", expectedBucket);
                result.add(missingEntry);
            }
        }
        result.sort(Comparator.comparing(hit -> (String) hit.get("time_bucket")));
        return result;
    }

    public static List<Map<String, Object>> fillMissingBuckets(List<Map<String, Object>> result, Instant st, Instant et,
                                                               ResolutionInfo info) {
        Set<String> expectedBuckets = CommonUtils.calculateExpectedBuckets(st, et, info);
        Set<String> existingTimeBuckets = result.stream()
                .map(hit -> (String) hit.get("time_bucket"))
                .collect(Collectors.toSet());

        for (String expectedBucket : expectedBuckets) {
            if (!existingTimeBuckets.contains(expectedBucket)) {
                Map<String, Object> missingEntry = new HashMap<>();
                missingEntry.put("time_bucket", expectedBucket);
                result.add(missingEntry);
            }
        }
        result.sort(Comparator.comparing(hit -> (String) hit.get("time_bucket")));
        return result;
    }


    public static String bucketKey(long epochMillis, String interval){
        return formatTime(dateTimeFormatter.format(ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(TIME_ZONE))),interval);
    }
}