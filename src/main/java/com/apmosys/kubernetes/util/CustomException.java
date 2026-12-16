package com.apmosys.kubernetes.util;

public class CustomException extends RuntimeException{

    public static String INVALID_DATETIME_FORMAT = "Invalid date format for startTime or endTime !!";
    public static String RANGE_CHECK_EXCEPTION= "startTime must be before endTime !!";
    public static String FAILED_TO_ENCODE= "Failed to encode the given String !!";
    public static String FAILED_TO_DECODE= "Failed to decode the given String !!";
    public CustomException(String message){
        super(message);
    }
}
