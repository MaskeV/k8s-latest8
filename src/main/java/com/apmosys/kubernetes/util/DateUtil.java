package com.apmosys.kubernetes.util;

import java.time.Duration;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.List;

public class DateUtil {

    public static long HOUR=60;
    public static long DAY=60 * 24;
    public static final DateTimeFormatter dateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSSS");

    public static long getIntervalInMinutes(String startTime, String endTime) {
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyyMMddHHmm");
        LocalDateTime start = LocalDateTime.parse(startTime, formatter);
        LocalDateTime end = LocalDateTime.parse(endTime, formatter);
        return Duration.between(start, end).toMinutes();
    }
    public static LocalDateTime getDateTimeFromBucket(String timeBucket){
        DateTimeFormatter formatter=DateTimeFormatter.ofPattern("yyyyMMddHHmm");
        return LocalDateTime.parse(timeBucket,formatter);
    }

    public static String getFormattedDatetimeFromBucket(String timeBucket){
        if (timeBucket == null || timeBucket.length() != 12) {
            throw new CustomException(CustomException.INVALID_DATETIME_FORMAT);
        }
        return timeBucket.substring(0, 4) + "-" +
                timeBucket.substring(4, 6) + "-" +
                timeBucket.substring(6, 8) + " " +
                timeBucket.substring(8, 10) + ":" +
                timeBucket.substring(10, 12);
    }
}